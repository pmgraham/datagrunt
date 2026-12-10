"""Bounded linear-time Thompson NFA regex engine for untrusted JSON Schema patterns (AGENT-H1).

Evaluates standard regular expressions in strict O(|states| * |text|) time with
bitmask state sets, position-independent transition caching, and hard caps on
pattern length, parse depth, NFA state count, repetition bounds, and simulation
steps. Non-regular or unsupported constructs (backreferences, lookarounds) and
malformed patterns fail closed by raising :class:`UnsafeRegexError`.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from dataclasses import dataclass

__all__ = [
    "UnsafeRegexError",
    "compile_safe_regex",
    "safe_regex_search",
]

_MAX_PATTERN_LEN = 1024
_MAX_PARSE_DEPTH = 64
_MAX_NFA_STATES = 2048
_MAX_REPEAT_BOUND = 256
_MAX_CACHE_ENTRIES = 4096
_MAX_STEP_BUDGET = 250_000


class UnsafeRegexError(ValueError):
    """Raised when a regex pattern is malformed, unsupported, or exceeds safety budgets."""


# ---------------------------------------------------------------------------
# AST nodes
# ---------------------------------------------------------------------------


class _Node:
    __slots__ = ()


@dataclass(frozen=True, slots=True)
class _Empty(_Node):
    pass


@dataclass(frozen=True, slots=True)
class _Char(_Node):
    predicate: Callable[[str], bool]


@dataclass(frozen=True, slots=True)
class _Assert(_Node):
    kind: str  # "start" | "end" | "wb" | "nwb"


@dataclass(frozen=True, slots=True)
class _Concat(_Node):
    parts: tuple[_Node, ...]


@dataclass(frozen=True, slots=True)
class _Alt(_Node):
    branches: tuple[_Node, ...]


@dataclass(frozen=True, slots=True)
class _Repeat(_Node):
    child: _Node
    min_count: int
    max_count: int | None  # None means unbounded


# ---------------------------------------------------------------------------
# Character predicates
# ---------------------------------------------------------------------------


def _is_word_char(ch: str) -> bool:
    return ch == "_" or ch.isalnum()


def _pred_dot(ch: str) -> bool:
    return ch != "\n"


def _pred_digit(ch: str) -> bool:
    return ch.isdecimal()


def _pred_not_digit(ch: str) -> bool:
    return not ch.isdecimal()


def _pred_word(ch: str) -> bool:
    return ch == "_" or ch.isalnum()


def _pred_not_word(ch: str) -> bool:
    return not (ch == "_" or ch.isalnum())


def _pred_space(ch: str) -> bool:
    return ch.isspace()


def _pred_not_space(ch: str) -> bool:
    return not ch.isspace()


_SHORTHAND_PREDS: dict[str, Callable[[str], bool]] = {
    "d": _pred_digit,
    "D": _pred_not_digit,
    "w": _pred_word,
    "W": _pred_not_word,
    "s": _pred_space,
    "S": _pred_not_space,
}

_SIMPLE_ESCAPES: dict[str, str] = {
    "n": "\n",
    "r": "\r",
    "t": "\t",
    "f": "\f",
    "v": "\v",
    "0": "\x00",
}


def _make_literal_pred(ch: str, ignore_case: bool) -> Callable[[str], bool]:
    if not ignore_case:
        return lambda c, target=ch: c == target  # type: ignore[misc]
    folded = ch.casefold()
    return lambda c, target=folded: c.casefold() == target  # type: ignore[misc]


def _make_class_pred(
    *,
    negated: bool,
    chars: frozenset[str],
    ranges: tuple[tuple[int, int], ...],
    shorthands: tuple[Callable[[str], bool], ...],
    ignore_case: bool,
) -> Callable[[str], bool]:
    if ignore_case:
        folded_chars = frozenset(c.casefold() for c in chars)
        folded_ranges = tuple(
            (min(ord(chr(lo).lower()), ord(chr(lo).upper())), max(ord(chr(hi).lower()), ord(chr(hi).upper())))
            for lo, hi in ranges
        )

        def _match_ic(c: str) -> bool:
            cf = c.casefold()
            matched = cf in folded_chars
            if not matched and ranges:
                c_lo = ord(c.lower())
                c_hi = ord(c.upper())
                for lo, hi in ranges:
                    if lo <= c_lo <= hi or lo <= c_hi <= hi:
                        matched = True
                        break
                if not matched and folded_ranges:
                    code = ord(c)
                    for lo, hi in ranges:
                        if lo <= code <= hi:
                            matched = True
                            break
            if not matched and shorthands:
                matched = any(fn(c) for fn in shorthands)
            return (not matched) if negated else matched

        return _match_ic

    def _match(c: str) -> bool:
        matched = c in chars
        if not matched and ranges:
            code = ord(c)
            for lo, hi in ranges:
                if lo <= code <= hi:
                    matched = True
                    break
        if not matched and shorthands:
            matched = any(fn(c) for fn in shorthands)
        return (not matched) if negated else matched

    return _match


# ---------------------------------------------------------------------------
# Recursive-descent parser
# ---------------------------------------------------------------------------


class _Parser:
    __slots__ = ("_depth", "_n", "_pos", "_src")

    def __init__(self, pattern: str) -> None:
        self._src = pattern
        self._n = len(pattern)
        self._pos = 0
        self._depth = 0

    def parse(self) -> _Node:
        ignore_case = False
        while self._src[self._pos : self._pos + 4] == "(?i)":
            self._pos += 4
            ignore_case = True
        node = self._parse_alt(ignore_case=ignore_case)
        if self._pos != self._n:
            raise UnsafeRegexError(f"Unexpected character {self._src[self._pos]!r} at index {self._pos}")
        return node

    def _parse_alt(self, *, ignore_case: bool) -> _Node:
        self._depth += 1
        if self._depth > _MAX_PARSE_DEPTH:
            raise UnsafeRegexError(f"Regex nesting exceeds maximum depth {_MAX_PARSE_DEPTH}")
        try:
            branches: list[_Node] = [self._parse_concat(ignore_case=ignore_case)]
            while self._pos < self._n and self._src[self._pos] == "|":
                self._pos += 1
                branches.append(self._parse_concat(ignore_case=ignore_case))
            if len(branches) == 1:
                return branches[0]
            return _Alt(tuple(branches))
        finally:
            self._depth -= 1

    def _parse_concat(self, *, ignore_case: bool) -> _Node:
        parts: list[_Node] = []
        active_ic = ignore_case
        while self._pos < self._n:
            ch = self._src[self._pos]
            if ch in (")", "|"):
                break
            # Support inline global flag (?i) within current sequence
            if ch == "(" and self._src[self._pos : self._pos + 4] == "(?i)":
                self._pos += 4
                active_ic = True
                continue
            atom = self._parse_atom(ignore_case=active_ic)
            quantified = self._maybe_parse_quantifier(atom)
            parts.append(quantified)
        if not parts:
            return _Empty()
        if len(parts) == 1:
            return parts[0]
        return _Concat(tuple(parts))

    def _maybe_parse_quantifier(self, atom: _Node) -> _Node:
        if self._pos >= self._n:
            return atom
        ch = self._src[self._pos]
        min_c: int
        max_c: int | None
        if ch == "*":
            self._pos += 1
            min_c, max_c = 0, None
        elif ch == "+":
            self._pos += 1
            min_c, max_c = 1, None
        elif ch == "?":
            self._pos += 1
            min_c, max_c = 0, 1
        elif ch == "{":
            parsed = self._try_parse_braced_quantifier()
            if parsed is None:
                return atom
            min_c, max_c = parsed
        else:
            return atom

        if isinstance(atom, _Assert):
            raise UnsafeRegexError("Cannot apply quantifier to zero-width assertion")

        # Non-greedy modifier '?' does not affect match existence in search().
        if self._pos < self._n and self._src[self._pos] == "?":
            self._pos += 1

        # Reject double or possessive quantifiers (e.g. a**, a*+, a++).
        if self._pos < self._n and self._src[self._pos] in ("*", "+", "?"):
            raise UnsafeRegexError(f"Unsupported or nested quantifier at index {self._pos}")

        return _Repeat(atom, min_c, max_c)

    def _try_parse_braced_quantifier(self) -> tuple[int, int | None] | None:
        start = self._pos
        i = start + 1
        while i < self._n and self._src[i].isdigit():
            i += 1
        if i == start + 1 or i >= self._n:
            return None
        first_str = self._src[start + 1 : i]
        if self._src[i] == "}":
            count = self._checked_repeat_int(first_str)
            self._pos = i + 1
            return (count, count)
        if self._src[i] != ",":
            return None
        i += 1
        min_c = self._checked_repeat_int(first_str)
        j = i
        while j < self._n and self._src[j].isdigit():
            j += 1
        if j >= self._n or self._src[j] != "}":
            return None
        if j == i:
            self._pos = j + 1
            return (min_c, None)
        max_c = self._checked_repeat_int(self._src[i:j])
        if max_c < min_c:
            raise UnsafeRegexError(f"Invalid repetition range {{{min_c},{max_c}}}")
        self._pos = j + 1
        return (min_c, max_c)

    @staticmethod
    def _checked_repeat_int(digits: str) -> int:
        if len(digits) > 4:
            raise UnsafeRegexError(f"Repetition bound exceeds maximum {_MAX_REPEAT_BOUND}")
        value = int(digits)
        if value > _MAX_REPEAT_BOUND:
            raise UnsafeRegexError(f"Repetition bound {value} exceeds maximum {_MAX_REPEAT_BOUND}")
        return value

    def _parse_atom(self, *, ignore_case: bool) -> _Node:
        ch = self._src[self._pos]
        if ch in ("*", "+", "?"):
            raise UnsafeRegexError(f"Nothing to repeat at index {self._pos}")
        if ch == "^":
            self._pos += 1
            return _Assert("start")
        if ch == "$":
            self._pos += 1
            return _Assert("end")
        if ch == ".":
            self._pos += 1
            return _Char(_pred_dot)
        if ch == "[":
            return self._parse_char_class(ignore_case=ignore_case)
        if ch == "(":
            return self._parse_group(ignore_case=ignore_case)
        if ch == "\\":
            return self._parse_escape(ignore_case=ignore_case)
        self._pos += 1
        return _Char(_make_literal_pred(ch, ignore_case))

    def _parse_group(self, *, ignore_case: bool) -> _Node:
        self._pos += 1  # consume '('
        group_ic = ignore_case
        if self._pos < self._n and self._src[self._pos] == "?":
            if self._src[self._pos : self._pos + 2] == "?:":
                self._pos += 2
            elif self._src[self._pos : self._pos + 3] == "?i:":
                self._pos += 3
                group_ic = True
            else:
                raise UnsafeRegexError(f"Unsupported regex group extension at index {self._pos}")
        inner = self._parse_alt(ignore_case=group_ic)
        if self._pos >= self._n or self._src[self._pos] != ")":
            raise UnsafeRegexError("Unclosed group '(' in regex pattern")
        self._pos += 1
        return inner

    def _parse_hex(self, count: int) -> str:
        end = self._pos + count
        if end > self._n:
            raise UnsafeRegexError("Truncated hex/unicode escape in regex pattern")
        chunk = self._src[self._pos : end]
        try:
            code = int(chunk, 16)
        except ValueError as exc:
            raise UnsafeRegexError(f"Invalid hex escape {chunk!r}") from exc
        self._pos = end
        return chr(code)

    def _parse_escape(self, *, ignore_case: bool) -> _Node:
        self._pos += 1  # consume '\\'
        if self._pos >= self._n:
            raise UnsafeRegexError("Trailing backslash in regex pattern")
        ch = self._src[self._pos]
        self._pos += 1

        if ch == "A":
            return _Assert("start")
        if ch == "Z":
            return _Assert("end")
        if ch == "b":
            return _Assert("wb")
        if ch == "B":
            return _Assert("nwb")
        if ch in _SHORTHAND_PREDS:
            return _Char(_SHORTHAND_PREDS[ch])
        if ch in _SIMPLE_ESCAPES:
            return _Char(_make_literal_pred(_SIMPLE_ESCAPES[ch], ignore_case))
        if ch == "x":
            return _Char(_make_literal_pred(self._parse_hex(2), ignore_case))
        if ch == "u":
            return _Char(_make_literal_pred(self._parse_hex(4), ignore_case))
        if "1" <= ch <= "9":
            raise UnsafeRegexError("Backreferences are not supported in safe regex validation")
        if ch.isalpha():
            raise UnsafeRegexError(f"Unsupported escape sequence '\\{ch}'")
        return _Char(_make_literal_pred(ch, ignore_case))

    def _parse_class_item(self) -> tuple[str | None, Callable[[str], bool] | None]:
        ch = self._src[self._pos]
        self._pos += 1
        if ch != "\\":
            return (ch, None)
        if self._pos >= self._n:
            raise UnsafeRegexError("Trailing backslash in character class")
        esc = self._src[self._pos]
        self._pos += 1
        if esc in _SHORTHAND_PREDS:
            return (None, _SHORTHAND_PREDS[esc])
        if esc in _SIMPLE_ESCAPES:
            return (_SIMPLE_ESCAPES[esc], None)
        if esc == "x":
            return (self._parse_hex(2), None)
        if esc == "u":
            return (self._parse_hex(4), None)
        if esc == "b":
            return ("\b", None)
        if esc.isalnum():
            raise UnsafeRegexError(f"Unsupported escape '\\{esc}' in character class")
        return (esc, None)

    def _parse_char_class(self, *, ignore_case: bool) -> _Node:
        self._pos += 1  # consume '['
        negated = False
        if self._pos < self._n and self._src[self._pos] == "^":
            negated = True
            self._pos += 1

        chars: set[str] = set()
        ranges: list[tuple[int, int]] = []
        shorthands: list[Callable[[str], bool]] = []
        first = True

        while self._pos < self._n:
            if not first and self._src[self._pos] == "]":
                self._pos += 1
                return _Char(
                    _make_class_pred(
                        negated=negated,
                        chars=frozenset(chars),
                        ranges=tuple(ranges),
                        shorthands=tuple(shorthands),
                        ignore_case=ignore_case,
                    )
                )
            first = False
            lit, pred = self._parse_class_item()
            if pred is not None:
                shorthands.append(pred)
                continue
            assert lit is not None
            # Check for range a-z (provided '-' is not immediately followed by ']')
            if self._pos + 1 < self._n and self._src[self._pos] == "-" and self._src[self._pos + 1] != "]":
                self._pos += 1  # consume '-'
                end_lit, end_pred = self._parse_class_item()
                if end_pred is not None or end_lit is None:
                    raise UnsafeRegexError("Invalid character class range involving shorthand class")
                lo, hi = ord(lit), ord(end_lit)
                if lo > hi:
                    raise UnsafeRegexError(f"Out-of-order character range '{lit}-{end_lit}'")
                ranges.append((lo, hi))
            else:
                chars.add(lit)

        raise UnsafeRegexError("Unclosed character class '[' in regex pattern")


# ---------------------------------------------------------------------------
# Thompson NFA compiler & linear-time simulator
# ---------------------------------------------------------------------------

_OP_EPS = 0
_OP_CHAR = 1
_OP_ASSERT = 2
_OP_MATCH = 3


class _CompiledNFA:
    __slots__ = (
        "_accept_bit",
        "_assert_kinds",
        "_assert_mask",
        "_char_mask",
        "_eps_closure",
        "_has_word_boundary",
        "_ops",
        "_out1",
        "_out2",
        "_preds",
        "_start_bit",
    )

    def __init__(
        self,
        *,
        ops: tuple[int, ...],
        out1: tuple[int, ...],
        out2: tuple[int, ...],
        preds: tuple[Callable[[str], bool] | None, ...],
        assert_kinds: tuple[str, ...],
        start: int,
        accept: int,
    ) -> None:
        self._ops = ops
        self._out1 = out1
        self._out2 = out2
        self._preds = preds
        self._assert_kinds = assert_kinds
        self._start_bit = 1 << start
        self._accept_bit = 1 << accept

        n = len(ops)
        char_mask = 0
        assert_mask = 0
        has_wb = False
        for i in range(n):
            op = ops[i]
            if op == _OP_CHAR:
                char_mask |= 1 << i
            elif op == _OP_ASSERT:
                assert_mask |= 1 << i
                if assert_kinds[i] in ("wb", "nwb"):
                    has_wb = True
        self._char_mask = char_mask
        self._assert_mask = assert_mask
        self._has_word_boundary = has_wb

        # Precompute pure-epsilon closure bitmask for every state.
        closures: list[int] = [0] * n
        for s in range(n):
            visited = 1 << s
            stack = [s]
            while stack:
                cur = stack.pop()
                if ops[cur] == _OP_EPS:
                    for nxt in (out1[cur], out2[cur]):
                        if nxt >= 0:
                            bit = 1 << nxt
                            if not (visited & bit):
                                visited |= bit
                                stack.append(nxt)
            closures[s] = visited
        self._eps_closure = tuple(closures)

    def _assert_holds(self, state: int, text: str, pos: int, n: int) -> bool:
        kind = self._assert_kinds[state]
        if kind == "start":
            return pos == 0
        if kind == "end":
            return pos == n
        left_word = pos > 0 and _is_word_char(text[pos - 1])
        right_word = pos < n and _is_word_char(text[pos])
        is_boundary = left_word != right_word
        return is_boundary if kind == "wb" else not is_boundary

    def _close(self, mask: int, text: str, pos: int, n: int, steps: list[int]) -> int:
        closed = 0
        frontier = mask
        eps_closure = self._eps_closure
        assert_mask = self._assert_mask
        out1 = self._out1

        while frontier:
            bit = frontier & -frontier
            frontier ^= bit
            s = bit.bit_length() - 1
            reached = eps_closure[s] & ~closed
            if not reached:
                continue
            closed |= reached
            steps[0] += 1
            asserts = reached & assert_mask
            while asserts:
                abit = asserts & -asserts
                asserts ^= abit
                a_state = abit.bit_length() - 1
                if self._assert_holds(a_state, text, pos, n):
                    nxt_bit = 1 << out1[a_state]
                    if not (closed & nxt_bit):
                        frontier |= nxt_bit
        return closed

    def search(self, text: str) -> bool:
        """Return True if this compiled NFA matches anywhere in ``text``."""
        n = len(text)
        start_bit = self._start_bit
        accept_bit = self._accept_bit
        char_mask = self._char_mask
        preds = self._preds
        out1 = self._out1
        can_cache_interior_close = not self._has_word_boundary

        step_cache: dict[tuple[int, str], int] = {}
        close_cache: dict[int, int] = {}
        steps = [0]

        active = 0
        for pos in range(n + 1):
            raw = active | start_bit
            if can_cache_interior_close and 0 < pos < n:
                cached_closed = close_cache.get(raw)
                if cached_closed is None:
                    cached_closed = self._close(raw, text, pos, n, steps)
                    if len(close_cache) < _MAX_CACHE_ENTRIES:
                        close_cache[raw] = cached_closed
                active = cached_closed
            else:
                active = self._close(raw, text, pos, n, steps)

            if active & accept_bit:
                return True
            if pos == n:
                return False

            ch = text[pos]
            active_chars = active & char_mask
            if not active_chars:
                active = 0
                continue

            key = (active_chars, ch)
            nxt = step_cache.get(key)
            if nxt is None:
                nxt = 0
                rem = active_chars
                while rem:
                    bit = rem & -rem
                    rem ^= bit
                    s = bit.bit_length() - 1
                    pred = preds[s]
                    if pred is not None and pred(ch):
                        nxt |= 1 << out1[s]
                    steps[0] += 1
                if len(step_cache) < _MAX_CACHE_ENTRIES:
                    step_cache[key] = nxt
            else:
                steps[0] += 1

            if steps[0] > _MAX_STEP_BUDGET:
                raise UnsafeRegexError("Regex evaluation exceeded step safety budget")
            active = nxt

        return False  # pragma: no cover


class _NFABuilder:
    __slots__ = ("_assert_kinds", "_ops", "_out1", "_out2", "_preds")

    def __init__(self) -> None:
        self._ops: list[int] = []
        self._out1: list[int] = []
        self._out2: list[int] = []
        self._preds: list[Callable[[str], bool] | None] = []
        self._assert_kinds: list[str] = []

    def _add(
        self,
        op: int,
        out1: int = -1,
        out2: int = -1,
        pred: Callable[[str], bool] | None = None,
        assert_kind: str = "",
    ) -> int:
        if len(self._ops) >= _MAX_NFA_STATES:
            raise UnsafeRegexError(f"Regex exceeds maximum NFA state budget ({_MAX_NFA_STATES})")
        idx = len(self._ops)
        self._ops.append(op)
        self._out1.append(out1)
        self._out2.append(out2)
        self._preds.append(pred)
        self._assert_kinds.append(assert_kind)
        return idx

    def _emit(self, node: _Node) -> tuple[int, int]:
        """Compile ``node`` into a ``(start_state, end_state)`` NFA fragment."""
        if isinstance(node, _Empty):
            s = self._add(_OP_EPS)
            return (s, s)
        if isinstance(node, _Char):
            end = self._add(_OP_EPS)
            s = self._add(_OP_CHAR, out1=end, pred=node.predicate)
            return (s, end)
        if isinstance(node, _Assert):
            end = self._add(_OP_EPS)
            s = self._add(_OP_ASSERT, out1=end, assert_kind=node.kind)
            return (s, end)
        if isinstance(node, _Concat):
            start, end = self._emit(node.parts[0])
            for part in node.parts[1:]:
                p_start, p_end = self._emit(part)
                self._out1[end] = p_start
                end = p_end
            return (start, end)
        if isinstance(node, _Alt):
            end = self._add(_OP_EPS)
            cur_start, cur_end = self._emit(node.branches[-1])
            self._out1[cur_end] = end
            for branch in reversed(node.branches[:-1]):
                b_start, b_end = self._emit(branch)
                self._out1[b_end] = end
                cur_start = self._add(_OP_EPS, out1=b_start, out2=cur_start)
            return (cur_start, end)
        if isinstance(node, _Repeat):
            return self._emit_repeat(node)
        raise UnsafeRegexError(f"Unsupported regex AST node: {type(node).__name__}")  # pragma: no cover

    def _emit_repeat(self, node: _Repeat) -> tuple[int, int]:
        frags: list[tuple[int, int]] = []
        # Required min_count copies
        for _ in range(node.min_count):
            frags.append(self._emit(node.child))
        if node.max_count is None:
            # Unbounded tail: child*
            c_start, c_end = self._emit(node.child)
            tail_end = self._add(_OP_EPS)
            split = self._add(_OP_EPS, out1=c_start, out2=tail_end)
            self._out1[c_end] = split
            frags.append((split, tail_end))
        else:
            # Optional (max_count - min_count) copies: child?
            for _ in range(node.max_count - node.min_count):
                c_start, c_end = self._emit(node.child)
                opt_end = self._add(_OP_EPS)
                split = self._add(_OP_EPS, out1=c_start, out2=opt_end)
                self._out1[c_end] = opt_end
                frags.append((split, opt_end))
        if not frags:
            s = self._add(_OP_EPS)
            return (s, s)
        start, end = frags[0]
        for f_start, f_end in frags[1:]:
            self._out1[end] = f_start
            end = f_end
        return (start, end)

    def build(self, ast: _Node) -> _CompiledNFA:
        start, end = self._emit(ast)
        accept = self._add(_OP_MATCH)
        self._out1[end] = accept
        return _CompiledNFA(
            ops=tuple(self._ops),
            out1=tuple(self._out1),
            out2=tuple(self._out2),
            preds=tuple(self._preds),
            assert_kinds=tuple(self._assert_kinds),
            start=start,
            accept=accept,
        )


@functools.lru_cache(maxsize=256)
def compile_safe_regex(pattern: str) -> _CompiledNFA:
    """Parse and compile ``pattern`` into a bounded linear-time Thompson NFA."""
    if not isinstance(pattern, str):
        raise UnsafeRegexError("Regex pattern must be a string")
    if len(pattern) > _MAX_PATTERN_LEN:
        raise UnsafeRegexError(f"Regex pattern length {len(pattern)} exceeds maximum {_MAX_PATTERN_LEN}")
    ast = _Parser(pattern).parse()
    return _NFABuilder().build(ast)


def safe_regex_search(pattern: str, text: str) -> bool:
    """Return True if ``pattern`` matches anywhere in ``text`` in guaranteed linear time."""
    return compile_safe_regex(pattern).search(text)
