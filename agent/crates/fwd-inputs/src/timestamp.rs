//! Timestamp recognition for log lines.
//!
//! The indexer re-extracts timestamps when a sourcetype declares a format; this
//! module exists so the forwarder can attach a *reasonable* timestamp early,
//! which makes the spool and the indexer's time-partitioning correct even when
//! a batch is delivered hours late.
//!
//! All times are UTC milliseconds. A pattern without a timezone is interpreted
//! as UTC and marked [`Confidence::AssumedUtc`] so operators can see that a
//! source did not state its zone (the single most common cause of
//! mis-timestamped logs).

/// How much to trust a parsed timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confidence {
    /// Format included an explicit offset or `Z`.
    Explicit,
    /// Format had no zone; UTC was assumed.
    AssumedUtc,
    /// No pattern matched; the caller should use ingest time.
    None,
}

/// A parsed timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedTime {
    pub epoch_ms: i64,
    pub confidence: Confidence,
}

/// Tries the built-in formats in order of specificity.
///
/// The set is intentionally small and ordered: RFC 3339, then syslog RFC 5424,
/// then the common classic syslog format, then a bare `YYYY-MM-DD HH:MM:SS`.
/// Anything else is a sourcetype-specific job for the indexer, not a guess here.
#[must_use]
pub fn parse(line: &str) -> ParsedTime {
    if let Some(t) = parse_rfc3339(line) {
        return t;
    }
    if let Some(t) = parse_syslog_5424(line) {
        return t;
    }
    if let Some(t) = parse_classic_syslog(line) {
        return t;
    }
    if let Some(t) = parse_iso_naive(line) {
        return t;
    }
    ParsedTime {
        epoch_ms: 0,
        confidence: Confidence::None,
    }
}

/// Number of leading bytes of `line` that produced the timestamp, so a caller
/// can strip it if the sourcetype asks for that.
#[must_use]
pub fn prefix_len(line: &str) -> usize {
    leading_timestamp_end(line)
}

fn parse_rfc3339(line: &str) -> Option<ParsedTime> {
    let l = parse_rfc3339_len(line)?;
    let s = &line[..l];
    let ms = rfc3339_to_ms(s)?;
    Some(ParsedTime {
        epoch_ms: ms,
        confidence: Confidence::Explicit,
    })
}

fn parse_rfc3339_len(line: &str) -> Option<usize> {
    // Fast shape check before doing any real work: "YYYY-MM-DDTHH:MM:SS".
    let b = line.as_bytes();
    if b.len() < 20 {
        return None;
    }
    let digits_at = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let ok = digits_at(0)
        && digits_at(1)
        && digits_at(2)
        && digits_at(3)
        && b[4] == b'-'
        && digits_at(5)
        && digits_at(6)
        && b[7] == b'-'
        && digits_at(8)
        && digits_at(9)
        && (b[10] == b'T' || b[10] == b' ')
        && digits_at(11)
        && digits_at(12)
        && b[13] == b':'
        && digits_at(14)
        && digits_at(15)
        && b[16] == b':'
        && digits_at(17)
        && digits_at(18);
    if !ok {
        return None;
    }
    // Consume optional fractional seconds and offset.
    let mut i = 19;
    if b.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        if i == start {
            return None;
        }
    }
    match b.get(i) {
        Some(b'Z') | Some(b'z') => Some(i + 1),
        Some(b'+') | Some(b'-') => {
            // ±HH:MM. Validate the whole offset before accepting it: a partial
            // offset would otherwise be treated as the end of the timestamp.
            let at = |k: usize| b.get(k).is_some_and(u8::is_ascii_digit);
            let o = i + 1;
            (at(o) && at(o + 1) && b.get(o + 2) == Some(&b':') && at(o + 3) && at(o + 4))
                .then_some(o + 5)
        }
        _ => None,
    }
}

fn parse_syslog_5424(line: &str) -> Option<ParsedTime> {
    let (start, end) = parse_syslog_5424_span(line)?;
    let ts = line.get(start..end)?;
    let ms = rfc3339_to_ms(ts)?;
    Some(ParsedTime {
        epoch_ms: ms,
        confidence: Confidence::Explicit,
    })
}

/// `<165>1 2025-03-01T12:00:00.123Z host app pid msgid - message`
///
/// Returns the half-open byte span of the timestamp *within `line`*, not of the
/// whole header — a common source of "everything after the header is the
/// timestamp" bugs.
fn parse_syslog_5424_span(line: &str) -> Option<(usize, usize)> {
    let b = line.as_bytes();
    if b.first() != Some(&b'<') {
        return None;
    }
    let close = line.find('>')?;
    if close > 4 {
        return None;
    }
    let rest = &line[close + 1..];
    if !rest.starts_with('1') || rest.as_bytes().get(1) != Some(&b' ') {
        return None;
    }
    let ts_start = close + 1 + 2; // "<pri>" + version digit + space
    let len = parse_rfc3339_len(line.get(ts_start..)?)?;
    Some((ts_start, ts_start + len))
}

/// Number of leading bytes of `line` occupied by a leading timestamp (0 when
/// none was recognised). Used to strip a prefix when a sourcetype asks for it.
fn leading_timestamp_end(line: &str) -> usize {
    if let Some(l) = parse_rfc3339_len(line) {
        return l;
    }
    if let Some((_, end)) = parse_syslog_5424_span(line) {
        return end;
    }
    0
}

fn parse_classic_syslog(line: &str) -> Option<ParsedTime> {
    // "Mar  1 12:00:00 host app[123]: msg"  (no year: assume current year)
    let b = line.as_bytes();
    let month = match b.get(0..3)? {
        b"Jan" => 1,
        b"Feb" => 2,
        b"Mar" => 3,
        b"Apr" => 4,
        b"May" => 5,
        b"Jun" => 6,
        b"Jul" => 7,
        b"Aug" => 8,
        b"Sep" => 9,
        b"Oct" => 10,
        b"Nov" => 11,
        b"Dec" => 12,
        _ => return None,
    };
    if b.get(3) != Some(&b' ') {
        return None;
    }
    // Classic syslog pads single-digit days: "Mar  1". Trim before splitting.
    let rest = line[4..].trim_start();
    let mut it = rest.splitn(2, ' ');
    let day_s = it.next()?;
    let day: u32 = day_s.trim().parse().ok()?;
    let rest = it.next()?;
    let mut it = rest.splitn(3, ':');
    let h: u32 = it.next()?.parse().ok()?;
    let m: u32 = it.next()?.parse().ok()?;
    let s_frac = it.next()?;
    let sec: u32 = s_frac
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()?;
    if !(1..=31).contains(&day) || h > 23 || m > 59 || sec > 60 {
        return None;
    }
    let year = current_year_utc();
    let year = roll_year(year, month);
    let ms = epoch_ms(year, month, day, h, m, sec.min(59), 0)?;
    Some(ParsedTime {
        epoch_ms: ms,
        confidence: Confidence::AssumedUtc,
    })
}

fn parse_iso_naive(line: &str) -> Option<ParsedTime> {
    let b = line.as_bytes();
    if b.len() < 19 {
        return None;
    }
    if !(b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
        && (b[10] == b'T' || b[10] == b' ')
        && b[11..13].iter().all(u8::is_ascii_digit)
        && b[13] == b':'
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[16] == b':'
        && b[17..19].iter().all(u8::is_ascii_digit))
    {
        return None;
    }
    let y = line[0..4].parse().ok()?;
    let mo = line[5..7].parse().ok()?;
    let d = line[8..10].parse().ok()?;
    let h = line[11..13].parse().ok()?;
    let mi = line[14..16].parse().ok()?;
    let s = line[17..19].parse().ok()?;
    let ms = epoch_ms(y, mo, d, h, mi, s, 0)?;
    Some(ParsedTime {
        epoch_ms: ms,
        confidence: Confidence::AssumedUtc,
    })
}

/// Parses an RFC 3339 string into epoch milliseconds.
fn rfc3339_to_ms(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 19 {
        return None;
    }
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let mo: u32 = s.get(5..7)?.parse().ok()?;
    let d: u32 = s.get(8..10)?.parse().ok()?;
    let h: u32 = s.get(11..13)?.parse().ok()?;
    let mi: u32 = s.get(14..16)?.parse().ok()?;
    let sec: u32 = s.get(17..19)?.parse().ok()?;

    let mut idx = 19;
    let mut millis = 0i64;
    if b.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        while b.get(idx).is_some_and(u8::is_ascii_digit) {
            idx += 1;
        }
        let frac = &s[start..idx];
        // Take at most 3 digits of precision; pad to milliseconds.
        let mut f = frac.chars().take(3).collect::<String>();
        while f.len() < 3 {
            f.push('0');
        }
        millis = f.parse().ok()?;
    }

    let offset_secs = match b.get(idx) {
        Some(b'Z') | Some(b'z') | None => 0i64,
        Some(&sign) if sign == b'+' || sign == b'-' => {
            let oh: i64 = s.get(idx + 1..idx + 3)?.parse().ok()?;
            let om: i64 = s.get(idx + 4..idx + 6)?.parse().ok()?;
            if oh > 23 || om > 59 {
                return None;
            }
            let mag = oh * 3600 + om * 60;
            if sign == b'+' {
                mag
            } else {
                -mag
            }
        }
        _ => return None,
    };

    let base = epoch_ms(y, mo, d, h, mi, sec, millis)?;
    Some(base - offset_secs * 1000)
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let mp = (m as i64 + 9) % 12; // [0, 11]
    let doy = (153 * mp + 2) / 5 + d as i64 - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap(y) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn epoch_ms(y: i64, mo: u32, d: u32, h: u32, mi: u32, s: u32, ms: i64) -> Option<i64> {
    if !(1..=12).contains(&mo) || d == 0 || d > days_in_month(y, mo) {
        return None;
    }
    if h > 23 || mi > 59 || s > 60 {
        return None;
    }
    let days = days_from_civil(y, mo, d);
    let secs = days * 86_400 + (h as i64) * 3600 + (mi as i64) * 60 + s as i64;
    Some(secs * 1000 + ms)
}

fn current_year_utc() -> i64 {
    let ms = fwd_core::now_ms();
    let days = ms.div_euclid(86_400_000);
    // Inverse of days_from_civil.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        y + 1
    } else {
        y
    }
}

/// Classic syslog has no year. Resolve the ambiguity around New Year so a
/// December line read in January is not dated eleven months in the future.
fn roll_year(now_year: i64, month: u32) -> i64 {
    let now_month = current_month_utc();
    if month > now_month + 6 {
        now_year - 1
    } else if now_month > month + 6 {
        now_year + 1
    } else {
        now_year
    }
}

fn current_month_utc() -> u32 {
    let ms = fwd_core::now_ms();
    let days = ms.div_euclid(86_400_000);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    m as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    const T_2025_03_01T12_00_00Z: i64 = 1_740_830_400_000;

    #[test]
    fn rfc3339_utc() {
        let p = parse("2025-03-01T12:00:00Z rest of line");
        assert_eq!(p.confidence, Confidence::Explicit);
        assert_eq!(p.epoch_ms, T_2025_03_01T12_00_00Z);
    }

    #[test]
    fn rfc3339_with_offset() {
        // 13:00+01:00 == 12:00Z
        let p = parse("2025-03-01T13:00:00+01:00 msg");
        assert_eq!(p.epoch_ms, T_2025_03_01T12_00_00Z);
        let p = parse("2025-03-01T07:00:00-05:00 msg");
        assert_eq!(p.epoch_ms, T_2025_03_01T12_00_00Z);
    }

    #[test]
    fn rfc3339_fractional_seconds() {
        let p = parse("2025-03-01T12:00:00.123Z x");
        assert_eq!(p.epoch_ms, T_2025_03_01T12_00_00Z + 123);
        let p = parse("2025-03-01T12:00:00.1Z x");
        assert_eq!(p.epoch_ms, T_2025_03_01T12_00_00Z + 100);
    }

    #[test]
    fn syslog_5424() {
        let line = "<165>1 2025-03-01T12:00:00.000Z host app 123 ID47 - hello";
        let p = parse(line);
        assert_eq!(p.epoch_ms, T_2025_03_01T12_00_00Z);
        assert_eq!(p.confidence, Confidence::Explicit);
    }

    #[test]
    fn classic_syslog_assumes_utc_and_current_year() {
        let line = "Mar  1 12:00:00 host app: msg";
        let p = parse(line);
        assert_eq!(p.confidence, Confidence::AssumedUtc);
        assert!(p.epoch_ms > 0);
    }

    #[test]
    fn naive_iso_is_assumed_utc() {
        let p = parse("2025-03-01 12:00:00 plain");
        assert_eq!(p.confidence, Confidence::AssumedUtc);
        assert_eq!(p.epoch_ms, T_2025_03_01T12_00_00Z);
    }

    #[test]
    fn garbage_returns_none() {
        for s in [
            "",
            "hello",
            "2025",
            "not a date at all",
            "9999-99-99T99:99:99Z",
        ] {
            assert_eq!(parse(s).confidence, Confidence::None, "input {s:?}");
        }
    }

    #[test]
    fn rejects_impossible_dates() {
        assert_eq!(parse("2025-02-30T00:00:00Z").confidence, Confidence::None);
        assert_eq!(parse("2025-13-01T00:00:00Z").confidence, Confidence::None);
        assert_eq!(parse("2025-03-01T24:00:00Z").confidence, Confidence::None);
    }

    #[test]
    fn leap_day_is_valid() {
        let p = parse("2024-02-29T00:00:00Z");
        assert_eq!(p.confidence, Confidence::Explicit);
        assert_eq!(parse("2023-02-29T00:00:00Z").confidence, Confidence::None);
    }

    #[test]
    fn epoch_conversion_known_values() {
        assert_eq!(epoch_ms(1970, 1, 1, 0, 0, 0, 0), Some(0));
        assert_eq!(epoch_ms(2000, 1, 1, 0, 0, 0, 0), Some(946_684_800_000));
        assert_eq!(
            epoch_ms(2025, 3, 1, 12, 0, 0, 0),
            Some(T_2025_03_01T12_00_00Z)
        );
    }

    #[test]
    fn byte_prefix_is_reported() {
        let l = "2025-03-01T12:00:00Z rest";
        assert_eq!(prefix_len(l), 20);
    }
}
