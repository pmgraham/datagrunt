import time

from datagrunt import _native as datagrunt_rs
from datagrunt.core.csv_io import _compute_python as py

CASES = [
    ["name", "age", "city"],
    ["First Name", "LAST-NAME", "e-mail  address"],
    ["col_a", "col_a", "col_a_1"],  # uniquify must not collide
    ["dup", "dup", "dup", "dup_1", "dup_2"],
    ["a", "a_1", "a_2", "a", "a", "a_1", "a_1", "a_3", "a"],  # interleaved pre-existing suffixes
    ["%", "()", "!!!"],  # all-special -> "column" placeholder
    ["123abc", "9lives", "_x_"],  # leading digits / underscores
    ["näme", "ÄGE", "城市"],  # non-ASCII -> underscores
    ["", " ", "a"],  # empty-ish headers
    ["a__b___c", "__d__"],
    ["UPPER", "upper", "Upper"],  # case-fold collisions
]


def test_normalize_columns_parity():
    for columns in CASES:
        assert datagrunt_rs.normalize_columns(columns) == py.normalize_columns(columns), columns


def test_normalize_columns_linear_on_heavy_duplicates():
    """RUST-H1: duplicate-header suffixing must scale linearly in both backends."""
    names = ["col"] * 20_000
    expected = ["col", *(f"col_{i}" for i in range(1, 20_000))]

    t0 = time.perf_counter()
    py_out = py.normalize_columns(names)
    py_elapsed = time.perf_counter() - t0

    t1 = time.perf_counter()
    rs_out = datagrunt_rs.normalize_columns(names)
    rs_elapsed = time.perf_counter() - t1

    assert py_out == expected
    assert rs_out == expected
    assert py_elapsed < 1.0, f"Python normalize_columns took {py_elapsed:.2f}s (quadratic regression)"
    assert rs_elapsed < 1.0, f"Rust normalize_columns took {rs_elapsed:.2f}s (quadratic regression)"
