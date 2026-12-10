//! Port of CSVDelimiter.infer_csv_file_delimiter.

use crate::{io, rows};
use std::collections::HashMap;
use std::path::Path;

const SAFE_DELIMITERS: [char; 4] = [',', ';', '|', '\t'];
const SPACE_DELIMITER: char = ' ';
const DEFAULT_DELIMITER: &str = ",";
const DEFAULT_TAB_DELIMITER: &str = "\t";
const MIN_CONSISTENT_FIELDS: usize = 3;
/// Minimum occurrences of a non-space delimiter in a row to yield >= 3 fields.
const MIN_CONSISTENT_OCCURRENCES: usize = MIN_CONSISTENT_FIELDS - 1;

/// Python DELIMITER_REGEX_PATTERN [^0-9a-zA-Z_ "-]: candidate = any char that
/// is not ASCII-alphanumeric, '_', ' ', '"' or '-'. Unicode letters DO count
/// as candidates, exactly like the Python regex.
fn is_candidate_char(c: char) -> bool {
    !(c.is_ascii_alphanumeric() || matches!(c, '_' | ' ' | '"' | '-'))
}

/// Counter(...).most_common(): `(char, count)` ordered by count desc, ties in
/// first-seen order.
///
/// Python calls `first_row.replace(" ", "")` before running the regex, but the
/// regex pattern `[^0-9a-zA-Z_ "-]` already excludes spaces, so removing them
/// first has no effect: the set of matching characters is identical, and their
/// relative positions (first-seen order) are unchanged because inserting or
/// removing non-candidate characters cannot reorder the candidates that remain.
/// Skipping the replace() is therefore a pure no-op and preserves exact parity.
fn candidates_with_counts_most_common_first(first_row: &str) -> Vec<(char, usize)> {
    // Map char -> (count, first_seen_index) in O(N) instead of O(U^2) Vec::find.
    let mut counts: HashMap<char, (usize, usize)> = HashMap::new();
    let mut next_order = 0usize;
    for c in first_row.chars().filter(|c| is_candidate_char(*c)) {
        counts
            .entry(c)
            .and_modify(|(n, _)| *n += 1)
            .or_insert_with(|| {
                let order = next_order;
                next_order += 1;
                (1, order)
            });
    }
    let mut ordered: Vec<(char, usize, usize)> = counts
        .into_iter()
        .map(|(c, (n, order))| (c, n, order))
        .collect();
    ordered.sort_unstable_by_key(|&(_, n, order)| (std::cmp::Reverse(n), order));
    ordered.into_iter().map(|(c, n, _)| (c, n)).collect()
}

#[cfg(test)]
fn candidates_most_common_first(first_row: &str) -> Vec<char> {
    candidates_with_counts_most_common_first(first_row)
        .into_iter()
        .map(|(c, _)| c)
        .collect()
}

/// Python _split_row: ' ' uses str.split() (whitespace runs), else split(char).
/// `py_split_whitespace` matches Python's whitespace set (incl. C0 separators),
/// unlike Rust's `str::split_whitespace` (issue #176).
fn field_count(row: &str, c: char) -> usize {
    if c == SPACE_DELIMITER {
        io::py_split_whitespace(row).count()
    } else {
        row.split(c).count()
    }
}

/// _splits_rows_consistently: >=2 rows, all the same field count, count >= 3.
fn splits_rows_consistently(sample: &[String], c: char) -> bool {
    if sample.len() < 2 {
        return false;
    }
    let first = field_count(&sample[0], c);
    first >= MIN_CONSISTENT_FIELDS && sample.iter().all(|r| field_count(r, c) == first)
}

/// Find the first candidate in `candidates` (already ordered most-common-first,
/// ties by first-seen) that splits every row in `sample` into the exact same
/// number of fields (`>= MIN_CONSISTENT_FIELDS`), in O(sum(row_len)) time.
///
/// Because `sample[0]` IS `first_row` and every candidate is non-space,
/// `field_count(row, c) == occurrences(row, c) + 1`. Candidates with
/// `count < MIN_CONSISTENT_OCCURRENCES` (2) cannot reach 3 fields, so we stop
/// immediately at the first `count < 2` and tally all remaining `sample[1..]`
/// rows in a single pass over their chars.
fn first_consistent_candidate(sample: &[String], candidates: &[(char, usize)]) -> Option<char> {
    if sample.len() < 2 {
        return None;
    }
    let mut active: HashMap<char, usize> = HashMap::new();
    for &(c, count) in candidates {
        if count < MIN_CONSISTENT_OCCURRENCES {
            break;
        }
        active.insert(c, count);
    }
    if active.is_empty() {
        return None;
    }
    let mut row_counts: HashMap<char, usize> = HashMap::new();
    for row in &sample[1..] {
        row_counts.clear();
        for ch in row.chars() {
            if active.contains_key(&ch) {
                *row_counts.entry(ch).or_insert(0) += 1;
            }
        }
        active.retain(|ch, expected| row_counts.get(ch).copied().unwrap_or(0) == *expected);
        if active.is_empty() {
            return None;
        }
    }
    for &(c, count) in candidates {
        if count < MIN_CONSISTENT_OCCURRENCES {
            break;
        }
        if active.contains_key(&c) {
            return Some(c);
        }
    }
    None
}

/// CSVDelimiter.infer_csv_file_delimiter parity. Precedence: `.tsv`
/// extension wins tab; empty/blank files default to comma; an unambiguous
/// safe delimiter (`, ; | \t`) in the header wins most-frequent-first; then a
/// punctuation candidate that splits the sampled rows consistently; then
/// space if consistent; else comma. Returns a 1-char String (str in Python).
/// Errs only on file IO (e.g. missing file), like the Python original.
///
/// Uses a single `probe_csv_header` call (1 file open) instead of the
/// previous separate `is_empty` / `is_blank` / `first_row` / `leading_rows`
/// calls (3 opens), matching the Python refactor in `_compute_python`.
pub fn infer_delimiter(path: &Path) -> std::io::Result<String> {
    // .tsv extension wins immediately — no file content needed.
    if io::is_tsv(path) {
        return Ok(DEFAULT_TAB_DELIMITER.to_string());
    }
    let probe = rows::probe_csv_header(path)?;
    if probe.empty || probe.blank {
        return Ok(DEFAULT_DELIMITER.to_string());
    }
    let candidates = candidates_with_counts_most_common_first(&probe.first_row);
    for &(c, _) in &candidates {
        if SAFE_DELIMITERS.contains(&c) {
            return Ok(c.to_string());
        }
    }
    if let Some(c) = first_consistent_candidate(&probe.sample_rows, &candidates) {
        return Ok(c.to_string());
    }
    if splits_rows_consistently(&probe.sample_rows, SPACE_DELIMITER) {
        return Ok(SPACE_DELIMITER.to_string());
    }
    Ok(DEFAULT_DELIMITER.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn candidate_ordering_is_count_desc_then_first_seen() {
        // '.' seen first, ';' same count -> '.' first; ':' more frequent -> first overall
        assert_eq!(
            candidates_most_common_first("a.b;c.d;e:f:g:h"),
            vec![':', '.', ';']
        );
    }

    #[test]
    fn consistency_requires_three_fields_and_two_rows() {
        let rows2 = vec!["a.b".to_string(), "c.d".to_string()];
        assert!(!splits_rows_consistently(&rows2, '.')); // only 2 fields
        let rows3 = vec!["a.b.c".to_string(), "d.e.f".to_string()];
        assert!(splits_rows_consistently(&rows3, '.'));
        assert!(!splits_rows_consistently(&rows3[..1], '.')); // 1 row
    }

    #[test]
    fn tab_is_candidate_char() {
        assert!(is_candidate_char('\t'));
    }

    #[test]
    fn dash_is_not_candidate_char() {
        assert!(!is_candidate_char('-'));
    }

    #[test]
    fn space_is_not_candidate_char() {
        assert!(!is_candidate_char(' '));
    }

    #[test]
    fn adversarial_many_distinct_unicode_candidates_scale_linearly() {
        // 20,000 distinct non-ASCII candidates appearing twice each in row 1
        // and row 2, except the last one ('§') also matches in row 3.
        // Pre-fix O(U^2) Vec::find + O(U*L) splits_rows_consistently took minutes.
        let mut row1 = String::new();
        let mut row2 = String::new();
        let mut row3 = String::new();
        for cp in 0x4E00u32..(0x4E00u32 + 20_000) {
            if let Some(ch) = char::from_u32(cp) {
                row1.push(ch);
                row1.push(ch);
                row2.push(ch);
                row2.push(ch);
            }
        }
        row1.push_str("a§b§c");
        row2.push_str("d§e§f");
        row3.push_str("g§h§i");

        let mut f = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
        writeln!(f, "{row1}").unwrap();
        writeln!(f, "{row2}").unwrap();
        writeln!(f, "{row3}").unwrap();

        let start = std::time::Instant::now();
        let delim = infer_delimiter(f.path()).unwrap();
        assert_eq!(delim, "§");
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "infer_delimiter took {:?} on 20k distinct Unicode candidates",
            start.elapsed()
        );
    }
}
