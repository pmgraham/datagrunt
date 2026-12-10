//! Ports of CSVRows probes and the leading-line counters.

use crate::io::{
    decode_ignore, open_regular_file, open_regular_file_with_metadata, py_strip, take_chars,
    universal_lines, DecodedReader, MAX_LINE_CHARS, MAX_LINE_READ_BYTES,
};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

// ---- probe_csv_header constants ----
/// Python CANDIDATE_SAMPLE_ROWS = 5.
const CANDIDATE_SAMPLE_ROWS: usize = 5;
/// Python CSV_SNIFF_SAMPLE_ROWS = 5.
const SNIFF_SAMPLE_ROWS: usize = 5;

/// Per-record byte cap for streaming CSV scans (`row_count_with_header`, `check_ragged`).
///
/// 16 MiB (2x `MAX_LINE_READ_BYTES`): accommodates wide multi-column rows
/// (including the 9 MB multi-field parity fixtures) while preventing unbounded
/// heap growth on crafted unclosed-quote or newline-free inputs (DG-05).
pub const MAX_RECORD_READ_BYTES: usize = 16 * 1024 * 1024;

/// Internal buffer size configured on `csv::ReaderBuilder`, added as read slack
/// in `RecordBudgetReader` so normal multi-record refills never trip the bound.
const CSV_READER_BUF_CAPACITY: usize = 8 * 1024;

/// Result of a single-pass header probe: the five values both delimiter
/// and dialect inference need.
pub struct HeaderProbe {
    pub empty: bool,
    pub blank: bool,
    pub first_row: String,
    pub sample_rows: Vec<String>,
    pub sample_lines: Vec<String>,
}

/// Single-pass header probe — mirrors `_compute_python.probe_csv_header` exactly.
///
/// `sample_rows` = stripped non-blank non-comment rows, capped at
/// `CANDIDATE_SAMPLE_ROWS` (== Python `leading_rows(CANDIDATE_SAMPLE_ROWS)`).
///
/// `sample_lines` = raw non-comment lines with their original line terminator
/// preserved (blanks kept), capped at `SNIFF_SAMPLE_ROWS`.  Uses
/// `BufReader::read_until(b'\n')` over a `DecodedReader` (universal-newline
/// translation on, matching Python text mode) so the trailing `\n` is included
/// when present and omitted on the final line of a file with no trailing
/// newline — exactly mirroring Python's `for line in f:`.
///
/// `first_row` = `sample_rows[0]` or `""`.
/// `blank`     = no non-whitespace byte seen (single-pass `saw_nonblank`).
/// `empty`     = `io::is_empty` fast-path; returns `blank: false` to match Python.
pub fn probe_csv_header(path: &Path) -> std::io::Result<HeaderProbe> {
    let (file, meta) = open_regular_file_with_metadata(path)?;
    if meta.len() == 0 {
        return Ok(HeaderProbe {
            empty: true,
            blank: false,
            first_row: String::new(),
            sample_rows: Vec::new(),
            sample_lines: Vec::new(),
        });
    }
    // Universal-newline translation on (translate=true) matches Python text mode.
    let mut reader = BufReader::new(DecodedReader::from_file(file, true));
    let mut sample_lines: Vec<String> = Vec::new();
    let mut sample_rows: Vec<String> = Vec::new();
    let mut saw_nonblank = false;
    let mut segment: Vec<u8> = Vec::new();
    loop {
        // Bounded read: accumulate bytes up to MAX_LINE_READ_BYTES or until
        // we find a '\n' (whichever comes first). If we hit the byte cap
        // before finding '\n', stream-skip the rest of the physical line so
        // a malformed newline-free file cannot grow `segment` without bound.
        segment.clear();
        let mut total_read = 0usize;
        let mut found_newline = false;
        loop {
            let available = reader.fill_buf()?;
            if available.is_empty() {
                break; // EOF
            }
            let newline_pos = available.iter().position(|&b| b == b'\n');
            let take = if let Some(pos) = newline_pos {
                pos + 1 // include the '\n'
            } else {
                available.len()
            };
            let budget = MAX_LINE_READ_BYTES.saturating_sub(total_read);
            let capped_take = take.min(budget);
            segment.extend_from_slice(&available[..capped_take]);
            reader.consume(capped_take);
            total_read += capped_take;
            if newline_pos.is_some_and(|pos| capped_take > pos) {
                found_newline = true;
                break;
            }
            if total_read >= MAX_LINE_READ_BYTES {
                // Byte cap hit before newline: stream-skip to end of line.
                loop {
                    let avail2 = reader.fill_buf()?;
                    if avail2.is_empty() {
                        break; // EOF
                    }
                    let nl = avail2.iter().position(|&b| b == b'\n');
                    if let Some(pos) = nl {
                        reader.consume(pos + 1);
                        break;
                    } else {
                        let len = avail2.len();
                        reader.consume(len);
                    }
                }
                break;
            }
        }
        if total_read == 0 && !found_newline {
            break; // EOF
        }
        // Decode with `decode_ignore` (not `from_utf8`): the byte-cap path above
        // can stop mid-multibyte-char at MAX_LINE_READ_BYTES, leaving an
        // incomplete trailing sequence in `segment`. `decode_ignore` drops it
        // (matching io.rs and Python's errors="ignore"), so a malformed
        // newline-free file cannot panic across the PyO3 boundary. Then apply
        // the char cap for parity with the Python reference.
        let raw = decode_ignore(&segment);
        let text = take_chars(&raw, MAX_LINE_CHARS);
        // `stripped` mirrors Python's `line.strip()` (incl. C0 separators).
        let stripped = py_strip(&text);
        if !stripped.is_empty() {
            saw_nonblank = true;
        }
        let is_comment = stripped.starts_with('#');
        // sample_lines: raw text (including its \n if present), blanks kept,
        // comments skipped — matches Python's `sample_lines.append(line)`.
        if !is_comment && sample_lines.len() < SNIFF_SAMPLE_ROWS {
            sample_lines.push(text.clone());
        }
        // sample_rows: stripped non-blank non-comment rows.
        if !stripped.is_empty() && !is_comment && sample_rows.len() < CANDIDATE_SAMPLE_ROWS {
            sample_rows.push(stripped.to_string());
        }
        if saw_nonblank
            && sample_lines.len() >= SNIFF_SAMPLE_ROWS
            && sample_rows.len() >= CANDIDATE_SAMPLE_ROWS
        {
            break;
        }
    }
    let first_row = sample_rows.first().cloned().unwrap_or_default();
    Ok(HeaderProbe {
        empty: false,
        blank: !saw_nonblank,
        first_row,
        sample_rows,
        sample_lines,
    })
}

/// CSVRows.leading_rows: up to `limit` leading non-blank, non-comment rows,
/// each stripped. Streams the file and stops once `limit` rows are found.
pub fn leading_rows(path: &Path, limit: usize) -> std::io::Result<Vec<String>> {
    let mut rows = Vec::new();
    let lines = universal_lines(path)?;
    // A zero limit asks for nothing. The check sits after the open so an
    // unreadable path still errors here, exactly as it does for every other
    // limit (issue #325).
    if limit == 0 {
        return Ok(rows);
    }
    for line in lines {
        let line = line?;
        let stripped = py_strip(&line);
        if !stripped.is_empty() && !stripped.starts_with('#') {
            rows.push(stripped.to_string());
            if rows.len() >= limit {
                break;
            }
        }
    }
    Ok(rows)
}

/// CSVRows.first_row: first non-comment row stripped, or "".
pub fn first_row(path: &Path) -> std::io::Result<String> {
    Ok(leading_rows(path, 1)?
        .into_iter()
        .next()
        .unwrap_or_default())
}

/// _count_leading_comments: '#' lines before the header; blanks skipped.
pub fn count_leading_comments(path: &Path) -> std::io::Result<u64> {
    let mut count: u64 = 0;
    for line in universal_lines(path)? {
        let line = line?;
        let stripped = py_strip(&line);
        if stripped.starts_with('#') {
            count = count.saturating_add(1);
        } else if stripped.is_empty() {
            continue;
        } else {
            break;
        }
    }
    Ok(count)
}

/// _count_leading_physical_lines_before_header: every physical line up to and
/// including the header.
pub fn count_leading_physical_lines_before_header(path: &Path) -> std::io::Result<u64> {
    let mut count: u64 = 0;
    for line in universal_lines(path)? {
        let line = line?;
        let stripped = py_strip(&line);
        count = count.saturating_add(1);
        if !stripped.is_empty() && !stripped.starts_with('#') {
            break;
        }
    }
    Ok(count)
}

/// Optional raw-byte drop accounting hook implemented by `DecodedReader` so
/// `RecordBudgetReader` bounds invalid-UTF-8 floods (RUST-M1) in addition to
/// decoded bytes.
pub(crate) trait RawByteBudget {
    fn set_raw_drop_limit(&mut self, _limit: Option<usize>) {}
    fn take_dropped_bytes(&mut self) -> usize {
        0
    }
    fn drop_limit_exceeded(&self) -> bool {
        false
    }
}

impl RawByteBudget for DecodedReader {
    fn set_raw_drop_limit(&mut self, limit: Option<usize>) {
        DecodedReader::set_raw_drop_limit(self, limit);
    }

    fn take_dropped_bytes(&mut self) -> usize {
        DecodedReader::take_dropped_bytes(self)
    }

    fn drop_limit_exceeded(&self) -> bool {
        DecodedReader::drop_limit_exceeded(self)
    }
}

#[cfg(test)]
impl<T> RawByteBudget for io::Cursor<T> {}

/// Minimal RFC-4180 quote-state tracker mirroring `csv-core` so
/// `RecordBudgetReader` can abort delimiter floods before `csv::StringRecord`'s
/// internal `bounds: Vec<usize>` amplifies memory 16x (RUST-M1).
#[derive(Clone, Copy)]
enum CsvFieldState {
    StartField,
    InField,
    InQuotedField,
    InQuotedFieldQuote,
}

/// Wraps a `Read` stream with a per-record byte and field-table budget.
///
/// Callers reset the byte budget before reading each CSV record so
/// multi-gigabyte files with normal row widths stream without limit, while a
/// single runaway record (unclosed quote, delimiter flood, or invalid-UTF-8
/// flood) aborts as soon as bytes or field-offset table entries exceed the cap.
pub(crate) struct RecordBudgetReader<R> {
    inner: R,
    read_limit: usize,
    max_fields: usize,
    delimiter: Option<u8>,
    bytes_this_record: usize,
    exceeded: bool,
    csv_state: CsvFieldState,
    fields_in_line: usize,
}

impl<R> RecordBudgetReader<R> {
    #[cfg(test)]
    fn new(inner: R, max_record_bytes: usize) -> Self {
        Self::with_delimiter(inner, max_record_bytes, None)
    }

    fn with_delimiter(inner: R, max_record_bytes: usize, delimiter: Option<u8>) -> Self {
        let max_fields = (max_record_bytes / std::mem::size_of::<usize>()).max(1);
        Self {
            inner,
            read_limit: max_record_bytes.saturating_add(CSV_READER_BUF_CAPACITY),
            max_fields,
            delimiter,
            bytes_this_record: 0,
            exceeded: false,
            csv_state: CsvFieldState::StartField,
            fields_in_line: 1,
        }
    }

    fn reset_budget(&mut self)
    where
        R: RawByteBudget,
    {
        self.bytes_this_record = 0;
        self.exceeded = false;
        let _ = self.inner.take_dropped_bytes();
        self.inner.set_raw_drop_limit(Some(self.read_limit));
    }

    fn budget_exceeded(&self) -> bool {
        self.exceeded
    }

    fn scan_fields(&mut self, bytes: &[u8], delim: u8) -> bool {
        let quotes_enabled = delim != b'"';
        for &b in bytes {
            match self.csv_state {
                CsvFieldState::StartField => {
                    if quotes_enabled && b == b'"' {
                        self.csv_state = CsvFieldState::InQuotedField;
                    } else if b == delim {
                        self.fields_in_line = self.fields_in_line.saturating_add(1);
                        if self.fields_in_line > self.max_fields {
                            return false;
                        }
                    } else if b == b'\n' || b == b'\r' {
                        self.fields_in_line = 1;
                    } else {
                        self.csv_state = CsvFieldState::InField;
                    }
                }
                CsvFieldState::InField => {
                    if b == delim {
                        self.fields_in_line = self.fields_in_line.saturating_add(1);
                        if self.fields_in_line > self.max_fields {
                            return false;
                        }
                        self.csv_state = CsvFieldState::StartField;
                    } else if b == b'\n' || b == b'\r' {
                        self.fields_in_line = 1;
                        self.csv_state = CsvFieldState::StartField;
                    }
                }
                CsvFieldState::InQuotedField => {
                    if b == b'"' {
                        self.csv_state = CsvFieldState::InQuotedFieldQuote;
                    }
                }
                CsvFieldState::InQuotedFieldQuote => {
                    if b == b'"' {
                        self.csv_state = CsvFieldState::InQuotedField;
                    } else if b == delim {
                        self.fields_in_line = self.fields_in_line.saturating_add(1);
                        if self.fields_in_line > self.max_fields {
                            return false;
                        }
                        self.csv_state = CsvFieldState::StartField;
                    } else if b == b'\n' || b == b'\r' {
                        self.fields_in_line = 1;
                        self.csv_state = CsvFieldState::StartField;
                    } else {
                        self.csv_state = CsvFieldState::InField;
                    }
                }
            }
        }
        true
    }
}

impl<R: Read + RawByteBudget> Read for RecordBudgetReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let pre_dropped = self.inner.take_dropped_bytes();
        self.bytes_this_record = self.bytes_this_record.saturating_add(pre_dropped);
        if self.bytes_this_record >= self.read_limit {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "CSV record exceeds maximum buffered byte limit",
            ));
        }
        let remaining = self.read_limit - self.bytes_this_record;
        self.inner.set_raw_drop_limit(Some(remaining));
        let capped_len = buf.len().min(remaining);
        let n = match self.inner.read(&mut buf[..capped_len]) {
            Ok(n) => n,
            Err(err) => {
                if self.inner.drop_limit_exceeded() {
                    self.exceeded = true;
                }
                return Err(err);
            }
        };
        let post_dropped = self.inner.take_dropped_bytes();
        self.bytes_this_record = self
            .bytes_this_record
            .saturating_add(n)
            .saturating_add(post_dropped);
        if self.bytes_this_record > self.read_limit {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "CSV record exceeds maximum buffered byte limit",
            ));
        }
        if let Some(delim) = self.delimiter {
            if !self.scan_fields(&buf[..n], delim) {
                self.exceeded = true;
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "CSV record exceeds maximum buffered byte limit",
                ));
            }
        }
        Ok(n)
    }
}

/// Streaming CSV reader enforcing a strict per-record byte cap.
pub(crate) struct BoundedCsvReader {
    reader: csv::Reader<RecordBudgetReader<DecodedReader>>,
    max_record_bytes: usize,
}

impl BoundedCsvReader {
    /// Read the next CSV record into `record`, failing closed with
    /// `io::ErrorKind::InvalidData` if the record's field data or internal
    /// field-offset table exceeds `max_record_bytes`.
    pub(crate) fn read_record(&mut self, record: &mut csv::StringRecord) -> io::Result<bool> {
        self.reader.get_mut().reset_budget();
        match self.reader.read_record(record) {
            Ok(false) => Ok(false),
            Ok(true) => {
                let field_table_bytes = record.len().saturating_mul(std::mem::size_of::<usize>());
                if record.as_slice().len() > self.max_record_bytes
                    || field_table_bytes > self.max_record_bytes
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "CSV record exceeds maximum size of {} bytes",
                            self.max_record_bytes
                        ),
                    ));
                }
                Ok(true)
            }
            Err(err) => {
                if self.reader.get_mut().budget_exceeded() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "CSV record exceeds maximum size of {} bytes",
                            self.max_record_bytes
                        ),
                    ));
                }
                match err.into_kind() {
                    csv::ErrorKind::Io(io_err) => Err(io_err),
                    other => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{other:?}"),
                    )),
                }
            }
        }
    }
}

/// Build a bounded streaming CSV reader over the file, matching Python's
/// `csv.reader` behaviour: no header auto-detection, flexible field counts
/// (Python never errors on ragged widths), single-byte delimiter, and a hard
/// per-record byte cap (`max_record_bytes`) so crafted inputs cannot cause OOM.
pub(crate) fn csv_reader_streaming_bounded(
    path: &Path,
    delimiter: u8,
    max_record_bytes: usize,
) -> io::Result<BoundedCsvReader> {
    if max_record_bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "max_record_bytes must be >= 1",
        ));
    }
    // Open the file once as a verified regular file: probe the first 4096 bytes
    // for the legacy-mac newline signature (\r present, \n absent), then rewind
    // to offset 0 so DecodedReader decodes from the beginning (including BOM).
    let mut file = open_regular_file(path)?;
    let mut probe = Vec::with_capacity(4096);
    // Mirror `is_legacy_mac_newlines`: a probe read error degrades to non-legacy
    // (swallowed, NOT propagated). A genuine read failure surfaces during scan.
    let legacy = file.by_ref().take(4096).read_to_end(&mut probe).is_ok()
        && probe.contains(&b'\r')
        && !probe.contains(&b'\n');
    file.seek(SeekFrom::Start(0))?;
    let reader = RecordBudgetReader::with_delimiter(
        DecodedReader::from_file(file, legacy),
        max_record_bytes,
        Some(delimiter),
    );
    let csv_reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true) // Python csv.reader never errors on ragged widths
        .delimiter(delimiter)
        .buffer_capacity(CSV_READER_BUF_CAPACITY)
        .from_reader(reader);
    Ok(BoundedCsvReader {
        reader: csv_reader,
        max_record_bytes,
    })
}

/// Build a streaming CSV reader bounded by [`MAX_RECORD_READ_BYTES`].
pub(crate) fn csv_reader_streaming(path: &Path, delimiter: u8) -> io::Result<BoundedCsvReader> {
    csv_reader_streaming_bounded(path, delimiter, MAX_RECORD_READ_BYTES)
}

/// True when the record mirrors Python's skip condition:
/// `not row or row[0].startswith("#")`.
///
/// The `csv` crate silently drops truly-blank lines (it never yields a
/// zero-field record for a blank line), so `is_empty()` here is a safety
/// guard — it will fire only if some future csv-crate version or a crafted
/// input somehow delivers a zero-field record. The `starts_with('#')` check
/// mirrors Python's comment-skipping logic.
pub(crate) fn skip_record(record: &csv::StringRecord) -> bool {
    record.is_empty() || record.get(0).is_some_and(|f| f.starts_with('#'))
}

/// Port of `CSVRows.row_count_with_header`.
///
/// Counts parsed CSV records (quoted fields with embedded newlines count as
/// one record) excluding blank records and comment records (first field starts
/// with `#`), matching the Python implementation while bounding per-record
/// memory to [`MAX_RECORD_READ_BYTES`].
pub fn row_count_with_header(path: &Path, delimiter: u8) -> std::io::Result<u64> {
    row_count_with_header_bounded(path, delimiter, MAX_RECORD_READ_BYTES)
}

pub(crate) fn row_count_with_header_bounded(
    path: &Path,
    delimiter: u8,
    max_record_bytes: usize,
) -> std::io::Result<u64> {
    let mut reader = csv_reader_streaming_bounded(path, delimiter, max_record_bytes)?;
    let mut record = csv::StringRecord::new();
    let mut count = 0u64;
    while reader.read_record(&mut record)? {
        if !skip_record(&record) {
            count = count.saturating_add(1);
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn tmp(content: &[u8]) -> tempfile::NamedTempFile {
        let mut f = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
        f.write_all(content).unwrap();
        f
    }

    #[test]
    fn probe_empty_file() {
        let f = tmp(b"");
        let p = probe_csv_header(f.path()).unwrap();
        assert!(p.empty);
        assert!(!p.blank);
        assert!(p.first_row.is_empty());
        assert!(p.sample_rows.is_empty());
        assert!(p.sample_lines.is_empty());
    }

    #[test]
    fn probe_blank_file() {
        let f = tmp(b"  \n\t\n  \n");
        let p = probe_csv_header(f.path()).unwrap();
        assert!(!p.empty);
        assert!(p.blank);
        assert!(p.first_row.is_empty());
        assert!(p.sample_rows.is_empty());
        // blank lines are not comments, so they go into sample_lines
        assert!(!p.sample_lines.is_empty());
    }

    #[test]
    fn probe_normal_file() {
        let f = tmp(b"name,age\nAlice,30\nBob,25\n");
        let p = probe_csv_header(f.path()).unwrap();
        assert!(!p.empty);
        assert!(!p.blank);
        assert_eq!(p.first_row, "name,age");
        assert_eq!(p.sample_rows[0], "name,age");
        // sample_lines include trailing \n to match Python text-mode
        assert_eq!(p.sample_lines[0], "name,age\n");
    }

    /// Regression (issue #325): the cap was checked after the append, so a
    /// zero limit yielded one row. Mirrors the Python oracle's own guard.
    #[test]
    fn leading_rows_limit_zero_returns_nothing() {
        let f = tmp(b"a\nb\n");
        assert!(leading_rows(f.path(), 0).unwrap().is_empty());
    }

    #[test]
    fn leading_rows_honors_its_cap() {
        let f = tmp(b"a\nb\nc\n");
        assert_eq!(leading_rows(f.path(), 2).unwrap(), vec!["a", "b"]);
    }

    #[test]
    fn leading_rows_limit_zero_still_reports_a_bad_path() {
        // Asking for nothing must not turn a bad path into a silent empty result.
        assert!(leading_rows(Path::new("/no/such/datagrunt-325.csv"), 0).is_err());
    }

    #[test]
    fn probe_comment_and_blank_mix() {
        // Comments skipped in both lists; blanks kept in sample_lines, skipped in sample_rows.
        let f = tmp(b"# comment\n\nname,age\nAlice,30\n");
        let p = probe_csv_header(f.path()).unwrap();
        assert!(!p.empty);
        assert!(!p.blank);
        // sample_rows: skips comment AND blank
        assert_eq!(p.sample_rows, vec!["name,age", "Alice,30"]);
        // sample_lines: skips comment, keeps blank line
        assert_eq!(p.sample_lines[0], "\n"); // the blank line
        assert_eq!(p.sample_lines[1], "name,age\n");
        assert_eq!(p.sample_lines[2], "Alice,30\n");
    }

    /// Regression (panic-DoS): a newline-free line whose bytes exceed
    /// MAX_LINE_READ_BYTES with a multibyte char straddling the byte cap must
    /// NOT panic. The byte-cap chop leaves an incomplete UTF-8 sequence in the
    /// buffer; `decode_ignore` drops it instead of `from_utf8` panicking across
    /// the PyO3 boundary.
    #[test]
    fn probe_multibyte_straddling_byte_cap_does_not_panic() {
        // (MAX_LINE_READ_BYTES - 1) ASCII bytes + '€' (3 bytes): the byte cap at
        // MAX_LINE_READ_BYTES slices the first byte of '€', leaving an incomplete
        // sequence. No trailing newline (pure #222 scenario).
        let mut content: Vec<u8> = b"a".repeat(MAX_LINE_READ_BYTES - 1);
        content.extend_from_slice("€".as_bytes());
        let f = tmp(&content);
        let p = probe_csv_header(f.path()).unwrap(); // must not panic
        assert_eq!(p.first_row.chars().count(), MAX_LINE_CHARS);
        assert_eq!(p.sample_lines[0].chars().count(), MAX_LINE_CHARS);
    }

    /// Parity-class lock: a giant line of a leading invalid byte + all-4-byte
    /// chars. The probe budgets on the DECODED stream (DecodedReader drops the
    /// invalid byte before the byte budget), so 8 MiB of decoded 4-byte chars is
    /// exactly MAX_LINE_CHARS chars — matching Python's decode-then-slice. This
    /// guards the probe path against the raw-vs-decoded-budget bug class that was
    /// fixed in io.rs (the probe was already correct via DecodedReader; this keeps
    /// it that way). A pure (undelimited) case can't live in the shared parity
    /// corpus because Python's csv.field_size_limit would trip in row-count parity.
    #[test]
    fn probe_giant_4byte_with_leading_invalid_byte_yields_full_char_cap() {
        let mut content: Vec<u8> = vec![0xff];
        content.extend_from_slice("\u{1F600}".repeat(MAX_LINE_CHARS + 50).as_bytes());
        let f = tmp(&content);
        let p = probe_csv_header(f.path()).unwrap();
        assert_eq!(p.first_row.chars().count(), MAX_LINE_CHARS);
        assert_eq!(p.sample_lines[0].chars().count(), MAX_LINE_CHARS);
    }

    // --- single-open path tests (issue #226) ---
    // These verify that the inline probe + seek + from_file in csv_reader_streaming
    // produces byte-identical row counts to the previous two-open path across all
    // newline conventions.

    /// Legacy-mac (\r-only) file: the inline probe must detect the legacy flag,
    /// translate lone \r to \n, and count rows correctly via the single-open path.
    #[test]
    fn single_open_legacy_mac_row_count() {
        // 1 header + 3 data rows separated by lone \r (no \n anywhere).
        let f = tmp(b"header,col\rrow1,a\rrow2,b\rrow3,c\r");
        assert_eq!(row_count_with_header(f.path(), b',').unwrap(), 4);
    }

    /// CRLF file: probe must NOT set the legacy flag (\n present), and the csv
    /// reader must count all rows without double-counting from the \r.
    #[test]
    fn single_open_crlf_row_count() {
        let f = tmp(b"header,col\r\nrow1,a\r\nrow2,b\r\n");
        assert_eq!(row_count_with_header(f.path(), b',').unwrap(), 3);
    }

    /// LF file: the standard case — probe sees no \r, no legacy translation,
    /// rows counted correctly.
    #[test]
    fn single_open_lf_row_count() {
        let f = tmp(b"header,col\nrow1,a\nrow2,b\nrow3,c\n");
        assert_eq!(row_count_with_header(f.path(), b',').unwrap(), 4);
    }

    // --- DG-05: bounded per-record buffering in csv_reader_streaming ---

    #[test]
    fn row_count_rejects_unclosed_quote_record_exceeding_max_record_bytes() {
        // An unclosed quoted field larger than MAX_RECORD_READ_BYTES (8 MiB) must
        // fail closed with InvalidData rather than buffering unboundedly.
        let mut content = Vec::with_capacity(MAX_RECORD_READ_BYTES + 128 * 1024);
        content.extend_from_slice(b"col1,col2\n\"");
        content.resize(MAX_RECORD_READ_BYTES + 128 * 1024, b'x');
        let f = tmp(&content);

        let err = row_count_with_header(f.path(), b',').unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn row_count_allows_total_file_larger_than_single_record_cap() {
        // A multi-row file whose total size far exceeds the per-record cap
        // (1 KiB cap, ~40 KiB file) must still count every row accurately.
        let mut content = Vec::new();
        content.extend_from_slice(b"a,b\n");
        for _ in 0..1000 {
            content.extend_from_slice(b"01234567890123456789,abcdefghijklmnop\n");
        }
        let f = tmp(&content);

        let count = row_count_with_header_bounded(f.path(), b',', 1024).unwrap();
        assert_eq!(count, 1001);
    }

    #[test]
    fn row_count_bounded_rejects_record_just_over_small_cap() {
        // Post-record size check enforces the exact cap even when the whole
        // file fits inside the csv::Reader internal buffer.
        let mut content = Vec::new();
        content.extend_from_slice(b"a,b\n\"");
        content.extend(std::iter::repeat_n(b'z', 200));
        content.extend_from_slice(b"\",1\n");
        let f = tmp(&content);

        let err = row_count_with_header_bounded(f.path(), b',', 128).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn check_ragged_handles_oversized_unclosed_quote_without_unbounded_buffering() {
        let mut content = Vec::with_capacity(MAX_RECORD_READ_BYTES + 128 * 1024);
        content.extend_from_slice(b"col1,col2\n\"");
        content.resize(MAX_RECORD_READ_BYTES + 128 * 1024, b'x');
        let f = tmp(&content);

        assert!(!crate::ragged::check_ragged(f.path(), b','));
    }

    #[test]
    fn record_budget_reader_aborts_early_without_reading_full_stream() {
        let mut content = Vec::with_capacity(1024 * 1024);
        content.push(b'"');
        content.resize(1024 * 1024, b'a');
        let cursor = io::Cursor::new(content);
        let budget = RecordBudgetReader::new(cursor, 1024);
        let mut csv_reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .buffer_capacity(CSV_READER_BUF_CAPACITY)
            .from_reader(budget);
        let mut record = csv::StringRecord::new();

        let err = csv_reader.read_record(&mut record).unwrap_err();
        assert!(
            csv_reader.get_mut().budget_exceeded(),
            "unexpected err: {err}"
        );
        let bytes_read = csv_reader.get_mut().inner.position() as usize;
        assert!(
            bytes_read <= 1024 + CSV_READER_BUF_CAPACITY,
            "reader consumed {bytes_read} bytes instead of stopping at budget"
        );
    }

    #[test]
    fn csv_reader_streaming_bounded_rejects_zero_cap() {
        let f = tmp(b"a,b\n1,2\n");
        let err = match csv_reader_streaming_bounded(f.path(), b',', 0) {
            Ok(_) => panic!("expected InvalidInput for max_record_bytes=0"),
            Err(e) => e,
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    // --- RUST-M1: comma-flood & invalid-UTF-8 flood bounds ---

    #[test]
    fn row_count_rejects_comma_flood_without_memory_amplification() {
        // Small cap: 128 bytes -> at most 16 fields (16 * 8 = 128 on 64-bit).
        // A line of 32 commas has 33 empty fields (`record.as_slice().len() == 0`)
        // and must be rejected as InvalidData.
        let mut small = Vec::new();
        small.extend_from_slice(b"a,b\n");
        small.resize(small.len() + 32, b',');
        small.push(b'\n');
        let f_small = tmp(&small);
        let err = row_count_with_header_bounded(f_small.path(), b',', 128).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // Full default cap: 3 MiB of commas (~3.14M fields -> ~25 MiB bounds Vec > 16 MiB).
        let mut large = vec![b','; 3 * 1024 * 1024];
        large.push(b'\n');
        let f_large = tmp(&large);
        let err = row_count_with_header(f_large.path(), b',').unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(!crate::ragged::check_ragged(f_large.path(), b','));
    }

    #[test]
    fn row_count_allows_quoted_delimiters_within_byte_budget() {
        // A single quoted field containing many delimiters has only 1 field, so
        // the delimiter-flood guard must NOT falsely reject it.
        let mut content = Vec::new();
        content.extend_from_slice(b"a,b\n\"");
        content.resize(content.len() + 400, b',');
        content.extend_from_slice(b"\",ok\n");
        let f = tmp(&content);
        assert_eq!(
            row_count_with_header_bounded(f.path(), b',', 512).unwrap(),
            2
        );
    }

    #[test]
    fn row_count_rejects_invalid_utf8_flood_exceeding_raw_budget() {
        // 64 KiB of invalid UTF-8 bytes (`0xFF`) decodes to 0 bytes, which
        // previously bypassed RecordBudgetReader completely.
        let mut content = Vec::new();
        content.extend_from_slice(b"a,b\n");
        content.extend(std::iter::repeat_n(0xFFu8, 64 * 1024));
        content.extend_from_slice(b"1,2\n");
        let f = tmp(&content);
        let err = row_count_with_header_bounded(f.path(), b',', 1024).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
