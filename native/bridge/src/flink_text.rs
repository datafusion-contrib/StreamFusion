//! Flink-exact text→value parsers, shared by the ingest decoders. Flink's JSON and CSV formats both
//! funnel string-positioned values through the same converter family (`JsonToRowDataConverters` /
//! `CsvToRowDataConverters`): Java `parseLong`/`parseDouble`/`parseBoolean` over trimmed text,
//! `BigDecimal` + `DecimalData.fromBigDecimal` for decimals, and the `TimeFormats` formatters for
//! temporals. These functions reproduce those envelopes — what parses, what fails, and the produced
//! value — so a native decode accepts and rejects exactly the strings the host would. Deliberate
//! residual differences, including the timestamp 'Z' suffix and hex float literals, are documented
//! in `divergences/21-ingest-text-envelope.md`.

/// `Boolean.parseBoolean`: case-insensitive "true" is true, anything else — including numbers and
/// garbage — is false. Never fails. The caller trims first (both Flink converters do).
pub fn parse_java_boolean(s: &str) -> bool {
    s.eq_ignore_ascii_case("true")
}

/// `String.trim()` removes only UTF-16 code units at or below U+0020.
pub fn trim_java(s: &str) -> &str {
    s.trim_matches(|c: char| c <= '\u{20}')
}

/// Java's integer parsers accept BMP decimal digits through `Character.digit(char, 10)`.
/// Keep the ASCII path allocation-free and normalize only non-ASCII inputs before the target
/// type checks overflow; parsing through a floating-point intermediate would lose large integers.
pub fn parse_java_integer<T: std::str::FromStr>(s: &str) -> Option<T> {
    if s.is_ascii() {
        return s.parse::<T>().ok();
    }
    normalize_java_digits(s)?.parse::<T>().ok()
}

fn normalize_java_digits(s: &str) -> Option<std::borrow::Cow<'_, str>> {
    if s.is_ascii() {
        return Some(std::borrow::Cow::Borrowed(s));
    }
    const DIGIT_STARTS: &[u32] = &[
        0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66,
        0x0CE6, 0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946,
        0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0,
        0xA9F0, 0xAA50, 0xABF0, 0xFF10,
    ];
    let mut normalized = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_ascii() {
            normalized.push(c);
            continue;
        }
        let code = c as u32;
        let range = DIGIT_STARTS.partition_point(|&start| start <= code);
        let digit = code.checked_sub(*DIGIT_STARTS.get(range.checked_sub(1)?)?)?;
        if digit > 9 {
            return None;
        }
        normalized.push(char::from(b'0' + digit as u8));
    }
    Some(std::borrow::Cow::Owned(normalized))
}

/// Java floats trim ASCII controls, accept signed `NaN`/`Infinity`, and permit a trailing
/// f/F/d/D only on decimal literals. Hex float literals remain outside the documented envelope.
/// Parsed directly at the target width so a float result rounds once, like `parseFloat`.
pub fn parse_java_float<T: JavaFloat>(s: &str) -> Option<T> {
    let t = trim_java(s);
    match t {
        "NaN" | "+NaN" | "-NaN" => return Some(T::NAN),
        "Infinity" | "+Infinity" => return Some(T::INFINITY),
        "-Infinity" => return Some(T::NEG_INFINITY),
        _ => {}
    }
    let decimal = match t.as_bytes().last() {
        Some(b'f' | b'F' | b'd' | b'D') => &t[..t.len() - 1],
        _ => t,
    };
    parse_java_float_body::<T>(decimal)
}

/// SQL CAST also admits the hexadecimal Java floating-point literal grammar.
pub fn parse_java_sql_float<T: JavaFloat>(text: &str) -> Option<T> {
    let text = trim_java(text);
    let (negative, unsigned) = if let Some(value) = text.strip_prefix('-') {
        (true, value)
    } else {
        (false, text.strip_prefix('+').unwrap_or(text))
    };
    if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        parse_java_hex_float::<T>(hex, negative)
    } else {
        parse_java_float(text)
    }
}

fn parse_java_hex_float<T: JavaFloat>(text: &str, negative: bool) -> Option<T> {
    let (mantissa, exponent) = text.split_once(['p', 'P'])?;
    let exponent = exponent
        .strip_suffix(['f', 'F', 'd', 'D'])
        .unwrap_or(exponent);
    let (exponent_digits, exponent_sign) = if let Some(digits) = exponent.strip_prefix('-') {
        (digits, -1)
    } else {
        (exponent.strip_prefix('+').unwrap_or(exponent), 1)
    };
    if exponent_digits.is_empty() {
        return None;
    }
    let exponent = exponent_digits.bytes().try_fold(0i64, |value, digit| {
        digit.is_ascii_digit().then(|| {
            value
                .saturating_mul(10)
                .saturating_add(i64::from(digit - b'0'))
        })
    })? * exponent_sign;

    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let mut bits = 0;
    let mut bit_count = 0;
    let mut retained = 0;
    let mut sticky = false;
    for digit in whole.bytes().chain(fraction.bytes()) {
        let digit = u64::from(char::from(digit).to_digit(16)?);
        if bit_count == 0 {
            bit_count = i64::from(u64::BITS - digit.leading_zeros());
            bits = digit;
            retained = bit_count;
        } else {
            bit_count += 4;
            if retained <= T::FRACTION_BITS + 1 {
                bits = (bits << 4) | digit;
                retained += 4;
            } else {
                sticky |= digit != 0;
            }
        }
    }

    let sign = u64::from(negative) << (T::EXPONENT_BITS + T::FRACTION_BITS);
    if bits == 0 {
        return Some(T::from_ieee_bits(sign));
    }
    let bias = (1i64 << (T::EXPONENT_BITS - 1)) - 1;
    let normal_exponent = exponent
        .saturating_sub(4 * fraction.len() as i64)
        .saturating_add(bit_count - 1);
    let infinity = ((1u64 << T::EXPONENT_BITS) - 1) << T::FRACTION_BITS;
    if normal_exponent > bias {
        return Some(T::from_ieee_bits(sign | infinity));
    }
    let stored_exponent = (normal_exponent + bias).max(1);
    let significant = T::FRACTION_BITS + 1;
    let keep = significant + (normal_exponent + bias - stored_exponent);
    if keep < 0 {
        return Some(T::from_ieee_bits(sign));
    }
    // Round the retained bits to nearest-even. A discarded non-zero nibble acts as a sticky bit.
    let rounded = if keep >= retained {
        bits << (keep - retained)
    } else {
        let shift = retained - keep;
        let prefix = bits >> shift;
        let halfway = 1u64 << (shift - 1);
        let remainder = bits & ((halfway << 1) - 1);
        prefix
            + u64::from(remainder > halfway || remainder == halfway && (sticky || prefix & 1 != 0))
    };
    let base_exponent = ((stored_exponent - 1) as u64) << T::FRACTION_BITS;
    Some(T::from_ieee_bits(sign | (base_exponent + rounded)))
}

pub trait JavaFloat: std::str::FromStr + Copy {
    const NAN: Self;
    const INFINITY: Self;
    const NEG_INFINITY: Self;
    const EXPONENT_BITS: i64;
    const FRACTION_BITS: i64;
    fn from_ieee_bits(bits: u64) -> Self;
}
impl JavaFloat for f32 {
    const NAN: f32 = f32::NAN;
    const INFINITY: f32 = f32::INFINITY;
    const NEG_INFINITY: f32 = f32::NEG_INFINITY;
    const EXPONENT_BITS: i64 = 8;
    const FRACTION_BITS: i64 = 23;
    fn from_ieee_bits(bits: u64) -> Self {
        f32::from_bits(bits as u32)
    }
}
impl JavaFloat for f64 {
    const NAN: f64 = f64::NAN;
    const INFINITY: f64 = f64::INFINITY;
    const NEG_INFINITY: f64 = f64::NEG_INFINITY;
    const EXPONENT_BITS: i64 = 11;
    const FRACTION_BITS: i64 = 52;
    fn from_ieee_bits(bits: u64) -> Self {
        f64::from_bits(bits)
    }
}

fn parse_java_float_body<T: JavaFloat>(t: &str) -> Option<T> {
    // Restrict to Java's decimal grammar before handing to Rust's parser: Rust would otherwise
    // accept spellings Java rejects ("inf", "nan", "infinity").
    if t.is_empty()
        || !t
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E'))
    {
        return None;
    }
    t.parse::<T>().ok()
}

/// `DateTimeFormatter.ISO_LOCAL_DATE` (strict), with the epoch day narrowed like
/// Flink's `(int) date.toEpochDay()`.
pub fn parse_iso_local_date(s: &str) -> Option<i32> {
    Some(parse_iso_epoch_day(s, DateTimeResolver::Strict)? as i32)
}

#[derive(Clone, Copy, PartialEq)]
enum DateTimeResolver {
    Strict,
    Smart,
}

const MAX_ISO_YEAR: i64 = 999_999_999;

/// A four-digit year, or a signed one per `EXCEEDS_PAD`: `+` with 5–10 digits, `-` with
/// 4–10 digits that are not all zero. Both resolvers require the same zero-padded `-MM-dd`.
fn parse_iso_epoch_day(s: &str, resolver: DateTimeResolver) -> Option<i64> {
    let b = s.as_bytes();
    let sign = b.first().copied().filter(|c| matches!(c, b'+' | b'-'));
    let unsigned = &b[usize::from(sign.is_some())..];
    let (year_digits, month_day) = unsigned.split_at(unsigned.len().checked_sub(6)?);
    let year_width = match sign {
        None => 4..=4,
        Some(b'+') => 5..=10,
        Some(_) => 4..=10,
    };
    if !year_width.contains(&year_digits.len()) || month_day[0] != b'-' || month_day[3] != b'-' {
        return None;
    }
    let digits = |d: &[u8]| -> Option<i64> {
        d.iter().try_fold(0i64, |v, &c| {
            c.is_ascii_digit().then(|| v * 10 + i64::from(c - b'0'))
        })
    };
    let magnitude = digits(year_digits)?;
    let negative = sign == Some(b'-');
    if magnitude > MAX_ISO_YEAR || (negative && magnitude == 0) {
        return None;
    }
    let year = if negative { -magnitude } else { magnitude };
    let (month, day) = (digits(&month_day[1..3])?, digits(&month_day[4..6])?);
    let month_length = match month {
        2 if is_leap_year(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if !(1..=31).contains(&day) || (resolver == DateTimeResolver::Strict && day > month_length) {
        return None;
    }
    Some(epoch_day(year, month, day.min(month_length)))
}

/// `LocalDate.toEpochDay` for a valid proleptic-Gregorian date, over java.time's full year range.
const fn epoch_day(year: i64, month: i64, day: i64) -> i64 {
    let mut total = 365 * year;
    if year >= 0 {
        total += (year + 3) / 4 - (year + 99) / 100 + (year + 399) / 400;
    } else {
        total -= year / -4 - year / -100 + year / -400;
    }
    total += (367 * month - 362) / 12 + day - 1;
    if month > 2 {
        total -= if is_leap_year(year) { 1 } else { 2 };
    }
    total - 719_528
}

const fn is_leap_year(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// `java.sql.Date.valueOf` + `toLocalDate` (Flink's CSV DATE parse): `yyyy-[m]m-[d]d` with each
/// segment read by `parseInt` (so `+2020` passes), month 1–12 and day 1–31 range-checked, and the
/// day *leniently normalized* by the legacy calendar — `2020-02-31` becomes `2020-03-02`, exactly
/// as the host.
pub fn parse_java_sql_date(s: &str) -> Option<i32> {
    let first = s.find('-').filter(|&i| i > 0)?;
    let second = s[first + 1..].find('-').map(|i| first + 1 + i)?;
    if second + 1 >= s.len() {
        return None;
    }
    let year: i32 = s[..first].parse().ok()?;
    let month: u32 = s[first + 1..second].parse().ok()?;
    let day: u32 = s[second + 1..].parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let date = chrono::NaiveDate::from_ymd_opt(year, month, 1)?
        .checked_add_days(chrono::Days::new(day as u64 - 1))?;
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch");
    i32::try_from(date.signed_duration_since(epoch).num_days()).ok()
}

/// Whether a `timestamp-format.standard` string parse follows Flink's SQL or ISO-8601 formatter.
#[derive(Clone, Copy, PartialEq, Default)]
pub enum TimestampMode {
    /// `TimeFormats.SQL_TIMESTAMP_FORMAT`: `yyyy-MM-dd HH:mm:ss[.f{0,9}]` — space separator,
    /// seconds required.
    #[default]
    Sql,
    /// `TimeFormats.ISO8601_TIMESTAMP_FORMAT` (`DateTimeFormatter.ISO_LOCAL_DATE_TIME`):
    /// `yyyy-MM-dd'T'HH:mm[:ss[.f{0,9}]]` — 'T' separator, seconds optional.
    Iso8601,
}

/// A Flink timestamp string per `TimeFormats`, narrowed to signed 64-bit nanoseconds.
pub fn parse_flink_timestamp(s: &str, mode: TimestampMode) -> Option<i64> {
    i64::try_from(parse_flink_timestamp_value(s, mode)?.nanos()).ok()
}

pub fn parse_flink_timestamp_value(
    s: &str,
    mode: TimestampMode,
) -> Option<crate::timestamp::TimestampValue> {
    const NANOS_PER_DAY: i64 = 86_400_000_000_000;
    const MAX_EPOCH_DAY: i64 = epoch_day(MAX_ISO_YEAR, 12, 31);
    // The boundary schema carries no LTZ marker. A literal Z identifies the LTZ formatter,
    // whose ISO variant uses SMART resolution and a case-sensitive separator.
    let without_zone = s.strip_suffix('Z');
    let (parts, resolver) = match (mode, without_zone) {
        (TimestampMode::Sql, _) => (
            without_zone.unwrap_or(s).split_once(' '),
            DateTimeResolver::Smart,
        ),
        (TimestampMode::Iso8601, Some(text)) => (text.split_once('T'), DateTimeResolver::Smart),
        (TimestampMode::Iso8601, None) => (s.split_once(['T', 't']), DateTimeResolver::Strict),
    };
    let (date, time) = parts?;
    let days = parse_iso_epoch_day(date, resolver)?;
    let nanos = parse_flink_time(time, mode == TimestampMode::Iso8601)?;
    if nanos == NANOS_PER_DAY && (resolver == DateTimeResolver::Strict || days == MAX_EPOCH_DAY) {
        return None;
    }
    // TimestampData uses Java long arithmetic, including for years outside the i64 millisecond range.
    let millis = days
        .wrapping_mul(NANOS_PER_DAY / 1_000_000)
        .wrapping_add(nanos / 1_000_000);
    crate::timestamp::TimestampValue::new(millis, (nanos % 1_000_000) as u32).ok()
}

/// A TIME column string per Flink's `SQL_TIME_FORMAT` (`HH:mm:ss[.f{0,9}]` — seconds required,
/// no zone), as the **whole seconds** of the day: Flink's converter does
/// `localTime.toSecondOfDay() * 1000`, silently discarding any parsed fraction regardless of the
/// column's declared precision, so the produced value never carries sub-second digits (the
/// fraction still has to *parse* — 1–9 digits after the point).
pub fn parse_sql_time_second_of_day(s: &str) -> Option<i64> {
    // SMART hour-24 is a whole day; with no date to roll into, LocalTime is midnight.
    parse_flink_time(s, false).map(|nanos| (nanos / 1_000_000_000) % 86_400)
}

/// `HH:mm[:ss][.f{1,9}]` — seconds optional only for ISO-8601 (`ISO_LOCAL_TIME`), fraction only
/// after seconds.
fn parse_flink_time(s: &str, seconds_optional: bool) -> Option<i64> {
    let b = s.as_bytes();
    let two = |i: usize| -> Option<u32> {
        let (a, c) = (*b.get(i)?, *b.get(i + 1)?);
        (a.is_ascii_digit() && c.is_ascii_digit())
            .then(|| (a - b'0') as u32 * 10 + (c - b'0') as u32)
    };
    let hour = two(0)?;
    if b.get(2) != Some(&b':') {
        return None;
    }
    let minute = two(3)?;
    if hour > 24 || minute > 59 {
        return None;
    }
    let (second, rest) = if b.len() == 5 {
        if !seconds_optional {
            return None;
        }
        (0, "")
    } else {
        if b.get(5) != Some(&b':') {
            return None;
        }
        (two(6).filter(|&v| v <= 59)?, &s[8..])
    };
    let nanos = if rest.is_empty() {
        0
    } else {
        // Java's appendFraction(0, 9, true) even accepts a bare trailing '.' (zero digits) —
        // pinned by the decode parity test against Flink's own deserializer.
        let digits = rest.strip_prefix('.')?;
        if digits.len() > 9 || !digits.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        if digits.is_empty() {
            0
        } else {
            digits.parse::<i64>().ok()? * 10i64.pow(9 - digits.len() as u32)
        }
    };
    if hour == 24 && (minute != 0 || second != 0 || nanos != 0) {
        // java.time's SMART resolver (the formatters' default) accepts hour 24 only at exactly
        // zero minutes/seconds/fraction — resolved as a full day, which the callers fold per
        // Flink's queries: a timestamp rolls to the next day's midnight, a bare TIME's LocalTime
        // query sees 00:00 (the excess day is never applied without a date).
        return None;
    }
    Some(((hour as i64 * 60 + minute as i64) * 60 + second as i64) * 1_000_000_000 + nanos)
}

/// How a base64 read failed, mirroring what Jackson's *streaming* decoder does to the parser:
/// most bad inputs throw with the string's closing quote unread (`Recoverable` — Flink's
/// per-field skip then nulls just the value), but a group truncated after one character or after
/// a single `=` makes Jackson read — and consume — the closing quote before throwing, corrupting
/// the parser so Flink's lenient mode drops the whole message (`QuoteConsumed`).
#[derive(Debug, PartialEq)]
pub enum Base64Error {
    Recoverable,
    QuoteConsumed,
}

/// Base64 exactly as Flink's BINARY/VARBINARY JSON columns consume it —
/// `JsonParser.getBinaryValue()` with Jackson's default variant (MIME-NO-LINEFEEDS): the standard
/// `A–Za–z0–9+/` alphabet, whitespace skipped between (never inside) four-character groups, and
/// padding **required** on a trailing partial group (jackson-core 2.12+ reads the MIME variants
/// as padding-required). The declared column length is not enforced, matching Flink.
pub fn parse_jackson_base64(s: &str) -> Result<Vec<u8>, Base64Error> {
    fn decode(b: u8) -> Result<u32, Base64Error> {
        match b {
            b'A'..=b'Z' => Ok((b - b'A') as u32),
            b'a'..=b'z' => Ok((b - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((b - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(Base64Error::Recoverable),
        }
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let mut i = 0;
    loop {
        while i < bytes.len() && bytes[i] <= 0x20 {
            i += 1;
        }
        if i == bytes.len() {
            return Ok(out);
        }
        let head = decode(bytes[i])?;
        // A group of exactly one character: Jackson reads the closing quote as the second char.
        let second = *bytes.get(i + 1).ok_or(Base64Error::QuoteConsumed)?;
        let mut data = (head << 6) | decode(second)?;
        // A two-character group must carry `==`; end-of-string here is the rewound (recoverable)
        // missing-padding error.
        let third = *bytes.get(i + 2).ok_or(Base64Error::Recoverable)?;
        i += 3;
        if third == b'=' {
            // After one `=` Jackson insists on the second and reads the quote to find it.
            if *bytes.get(i).ok_or(Base64Error::QuoteConsumed)? != b'=' {
                return Err(Base64Error::Recoverable);
            }
            i += 1;
            out.push((data >> 4) as u8);
            continue;
        }
        data = (data << 6) | decode(third)?;
        let fourth = *bytes.get(i).ok_or(Base64Error::Recoverable)?;
        i += 1;
        if fourth == b'=' {
            data >>= 2;
            out.extend_from_slice(&[(data >> 8) as u8, data as u8]);
            continue;
        }
        data = (data << 6) | decode(fourth)?;
        out.extend_from_slice(&[(data >> 16) as u8, (data >> 8) as u8, data as u8]);
    }
}

/// `new BigDecimal(String)`: an optional sign, digits with at most one decimal point (at least one
/// digit overall), and an optional exponent. No whitespace, no specials. Returns the unscaled
/// arbitrary-precision value and its scale (fraction digits minus exponent — negative scales are
/// how `1e5` comes out, exactly as `BigDecimal`).
pub fn parse_java_big_decimal(s: &str) -> Option<(num_bigint::BigInt, i64)> {
    let normalized = normalize_java_digits(s)?;
    let s = normalized.as_ref();
    let b = s.as_bytes();
    let mut i = 0;
    let negative = match b.first()? {
        b'+' => {
            i += 1;
            false
        }
        b'-' => {
            i += 1;
            true
        }
        _ => false,
    };
    let mut digits: Vec<u8> = Vec::with_capacity(b.len());
    let mut fraction_digits: Option<i64> = None;
    while let Some(&c) = b.get(i) {
        match c {
            b'0'..=b'9' => {
                digits.push(c);
                if let Some(f) = fraction_digits.as_mut() {
                    *f += 1;
                }
            }
            b'.' if fraction_digits.is_none() => fraction_digits = Some(0),
            b'e' | b'E' => break,
            _ => return None,
        }
        i += 1;
    }
    if digits.is_empty() {
        return None;
    }
    let exponent: i64 = if i < b.len() {
        // At 'e'/'E': BigDecimal requires a parsable integer exponent.
        s[i + 1..]
            .parse()
            .ok()
            .filter(|e: &i64| e.unsigned_abs() <= i32::MAX as u64)?
    } else {
        0
    };
    let unscaled = num_bigint::BigInt::parse_bytes(&digits, 10)?;
    let unscaled = if negative { -unscaled } else { unscaled };
    let scale = i32::try_from(fraction_digits.unwrap_or(0) - exponent).ok()?;
    Some((unscaled, i64::from(scale)))
}

/// The full Flink decimal string decode: `new BigDecimal(s)` then
/// `DecimalData.fromBigDecimal(bd, precision, scale)` — HALF_UP rescale, **null** (not an error)
/// when the result exceeds the declared precision. `Err(())` covers malformed text and Java
/// scale/power range failures (the host fails the field); `Ok(None)` is precision-overflow null.
pub fn parse_flink_decimal(s: &str, precision: u8, scale: i8) -> Result<Option<i128>, ()> {
    let (unscaled, source_scale) = parse_java_big_decimal(s).ok_or(())?;
    if unscaled.sign() != num_bigint::Sign::NoSign {
        let difference = (i64::from(scale) - source_scale).unsigned_abs();
        // BigDecimal checks the scale difference, then BigInteger.TEN.pow checks its maximum
        // magnitude length from TEN.bitLength() (4), before attempting any large allocation.
        let max_magnitude_length = i32::MAX as u64 / 32 + 1;
        if difference > i32::MAX as u64 || difference * 4 / 32 > max_magnitude_length {
            return Err(());
        }
    }
    Ok(crate::jdk_decimal::rescale_half_up(
        unscaled,
        source_scale,
        precision,
        scale,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_boolean_never_fails() {
        assert!(parse_java_boolean("true"));
        assert!(parse_java_boolean("TRUE"));
        assert!(!parse_java_boolean("false"));
        assert!(!parse_java_boolean("yes"));
        assert!(!parse_java_boolean("1"));
        assert!(!parse_java_boolean(""));
    }

    #[test]
    fn java_integer_grammar() {
        assert_eq!(parse_java_integer::<i64>("42"), Some(42));
        assert_eq!(parse_java_integer::<i64>("+42"), Some(42));
        assert_eq!(parse_java_integer::<i64>("-42"), Some(-42));
        assert_eq!(parse_java_integer::<i64>("1.5"), None);
        assert_eq!(parse_java_integer::<i64>(""), None);
        assert_eq!(parse_java_integer::<i8>("128"), None);
    }

    #[test]
    fn java_unicode_integer_digits_keep_target_width_and_overflow() {
        assert_eq!(parse_java_integer::<i8>("+١٢٧"), Some(127));
        assert_eq!(parse_java_integer::<i8>("١٢٨"), None);
        assert_eq!(parse_java_integer::<i16>("-３２７６８"), Some(i16::MIN));
        assert_eq!(parse_java_integer::<i32>("२१४७४८३६४७"), Some(i32::MAX));
        assert_eq!(
            parse_java_integer::<i64>("٩٢٢٣٣٧٢٠٣٦٨٥٤٧٧٥٨٠٧"),
            Some(i64::MAX)
        );
        assert_eq!(
            parse_java_integer::<i64>("-٩٢٢٣٣٧٢٠٣٦٨٥٤٧٧٥٨٠٨"),
            Some(i64::MIN)
        );
        assert_eq!(parse_java_integer::<i64>("٩٢٢٣٣٧٢٠٣٦٨٥٤٧٧٥٨٠٨"), None);
        assert_eq!(
            parse_java_integer::<i128>("١٧٠١٤١١٨٣٤٦٠٤٦٩٢٣١٧٣١٦٨٧٣٠٣٧١٥٨٨٤١٠٥٧٢٧"),
            Some(i128::MAX)
        );
        for invalid in ["é", "²", "𝟙", "١_٢", "١+٢", "＋１２", "\u{a0}١٢"] {
            assert_eq!(parse_java_integer::<i64>(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn java_float_invalid_unicode_and_suffixes_return_none() {
        for invalid in [
            "é",
            "1é",
            "NaNf",
            "-InfinityD",
            "nanF",
            "\u{a0}1.5\u{a0}",
            "\u{2003}1.5",
            "1.5\u{85}",
        ] {
            assert_eq!(parse_java_float::<f32>(invalid), None, "{invalid}");
            assert_eq!(parse_java_float::<f64>(invalid), None, "{invalid}");
        }
        assert_eq!(parse_java_float::<f64>("\0\u{1f}1.5d\u{20}"), Some(1.5));
        assert_eq!(trim_java("\0\u{1f}true\u{20}"), "true");
        assert_eq!(trim_java("\u{a0}true\u{a0}"), "\u{a0}true\u{a0}");
    }

    #[test]
    fn malformed_unicode_timestamps_fail_without_panicking() {
        for invalid in [
            "aaaaaaaaaéxx",
            "éééééé",
            "2020-01-01é12:00:00",
            "2020-01-01 12:00:é",
            "2020-01-01 12:é",
        ] {
            assert!(parse_flink_timestamp_value(invalid, TimestampMode::Sql).is_none());
            assert!(parse_flink_timestamp_value(invalid, TimestampMode::Iso8601).is_none());
        }
    }

    #[test]
    fn java_float_specials_and_suffixes() {
        assert_eq!(parse_java_float::<f64>("1.5"), Some(1.5));
        assert_eq!(parse_java_float::<f64>(" 1.5 "), Some(1.5));
        assert_eq!(parse_java_float::<f64>("1.5d"), Some(1.5));
        assert_eq!(parse_java_float::<f32>("1.5f"), Some(1.5));
        assert_eq!(parse_java_float::<f64>("Infinity"), Some(f64::INFINITY));
        assert_eq!(
            parse_java_float::<f64>("-Infinity"),
            Some(f64::NEG_INFINITY)
        );
        assert!(parse_java_float::<f64>("NaN").unwrap().is_nan());
        assert_eq!(parse_java_float::<f64>("1e999"), Some(f64::INFINITY));
        // Java rejects Rust-only spellings.
        assert_eq!(parse_java_float::<f64>("inf"), None);
        assert_eq!(parse_java_float::<f64>("nan"), None);
        assert_eq!(parse_java_float::<f64>("infinity"), None);
        assert_eq!(parse_java_float::<f64>(""), None);
    }

    #[test]
    fn iso_local_date_is_strict() {
        assert_eq!(parse_iso_local_date("1970-01-02"), Some(1));
        assert_eq!(parse_iso_local_date("1969-12-31"), Some(-1));
        assert_eq!(parse_iso_local_date("2020-1-1"), None);
        assert_eq!(parse_iso_local_date("2020-02-30"), None);
        assert_eq!(parse_iso_local_date("2020-01-01 "), None);
        assert_eq!(parse_iso_local_date("2020-01-01T00:00:00"), None);
        assert_eq!(parse_iso_local_date("2020-+1-01"), None);
        assert_eq!(parse_iso_local_date("2020-00-01"), None);
        assert_eq!(parse_iso_local_date("2020-13-01"), None);
        assert_eq!(parse_iso_local_date("2020-01-00"), None);
        assert_eq!(parse_iso_local_date(""), None);
        assert_eq!(parse_iso_local_date("-01-01"), None);
    }

    #[test]
    fn iso_local_date_reads_signed_years_like_exceeds_pad() {
        // Expected epoch days from java.time's ISO_LOCAL_DATE and LocalDate.toEpochDay.
        assert_eq!(parse_iso_local_date("-0001-01-01"), Some(-719_893));
        assert_eq!(parse_iso_local_date("+10000-01-01"), Some(2_932_897));
        assert_eq!(parse_iso_local_date("+00000-01-01"), Some(-719_528));
        assert_eq!(parse_iso_local_date("0000-01-01"), Some(-719_528));
        assert_eq!(parse_iso_local_date("+0000000001-01-01"), Some(-719_162));
        assert_eq!(parse_iso_local_date("-2024-02-29"), Some(-1_458_720));
        assert_eq!(parse_iso_local_date("-0004-02-29"), Some(-720_930));
        assert_eq!(parse_iso_local_date("-0400-02-29"), Some(-865_566));
        assert_eq!(parse_iso_local_date("+10400-02-29"), Some(3_079_053));
        // A sign is required past four digits and forbidden at four; minus zero is rejected.
        assert_eq!(parse_iso_local_date("12024-01-05"), None);
        assert_eq!(parse_iso_local_date("+2024-01-05"), None);
        assert_eq!(parse_iso_local_date("-0000-01-01"), None);
        assert_eq!(parse_iso_local_date("-00000-01-01"), None);
        assert_eq!(parse_iso_local_date("-999-01-01"), None);
        assert_eq!(parse_iso_local_date("+12345678901-01-01"), None);
        assert_eq!(parse_iso_local_date("+1000000000-01-01"), None);
        assert_eq!(parse_iso_local_date("-1000000000-01-01"), None);
        assert_eq!(parse_iso_local_date("-2023-02-29"), None);
        assert_eq!(parse_iso_local_date("-0100-02-29"), None);
        // The epoch day narrows to an int the way Java's (int) cast does.
        assert_eq!(parse_iso_local_date("+999999999-12-31"), Some(169_560_311));
        assert_eq!(parse_iso_local_date("+999999999-01-01"), Some(169_559_947));
        assert_eq!(parse_iso_local_date("-999999999-01-01"), Some(-170_999_002));
        assert_eq!(parse_iso_local_date("-999999999-12-31"), Some(-170_998_638));
    }

    #[test]
    fn java_sql_date_is_lenient() {
        assert_eq!(parse_java_sql_date("1970-01-02"), Some(1));
        assert_eq!(parse_java_sql_date("1970-1-2"), Some(1));
        assert_eq!(parse_java_sql_date("+1970-01-02"), Some(1));
        // Day overflow normalizes into the next month, like java.util.Date.
        assert_eq!(
            parse_java_sql_date("2020-02-31"),
            parse_iso_local_date("2020-03-02")
        );
        assert_eq!(parse_java_sql_date("2020-13-01"), None);
        assert_eq!(parse_java_sql_date("2020-01-32"), None);
        assert_eq!(parse_java_sql_date("2020-01-01x"), None);
        assert_eq!(parse_java_sql_date("-2020-01-01"), None);
    }

    #[test]
    fn sql_timestamps_require_space_and_seconds() {
        let base = 86_400_000_000_000i64;
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00", TimestampMode::Sql),
            Some(base)
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00.5", TimestampMode::Sql),
            Some(base + 500_000_000)
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00.123456789", TimestampMode::Sql),
            Some(base + 123_456_789)
        );
        // The LTZ 'Z' is tolerated (documented leniency), same value.
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00Z", TimestampMode::Sql),
            Some(base)
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02T00:00:00", TimestampMode::Sql),
            None
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00", TimestampMode::Sql),
            None
        );
        // Java's fraction parser tolerates the bare decimal point (parity-pinned).
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00.", TimestampMode::Sql),
            Some(base)
        );
        // SMART hour-24 rolls a timestamp to the NEXT day's midnight (parity-pinned against
        // Flink's deserializer); anything nonzero behind the 24 is an error.
        assert_eq!(
            parse_flink_timestamp("1970-01-02 24:00:00", TimestampMode::Sql),
            Some(2 * base)
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02 24:00:00.5", TimestampMode::Sql),
            None
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00.1234567890", TimestampMode::Sql),
            None
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00+05:00", TimestampMode::Sql),
            None
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02", TimestampMode::Sql),
            None
        );
    }

    #[test]
    fn iso_timestamps_require_t_and_allow_missing_seconds() {
        let base = 86_400_000_000_000i64;
        assert_eq!(
            parse_flink_timestamp("1970-01-02T00:00:00", TimestampMode::Iso8601),
            Some(base)
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02T00:01", TimestampMode::Iso8601),
            Some(base + 60_000_000_000)
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02 00:00:00", TimestampMode::Iso8601),
            None
        );
        assert_eq!(
            parse_flink_timestamp("1970-01-02T00:01.5", TimestampMode::Iso8601),
            None
        );
    }

    #[test]
    fn sql_time_requires_seconds_and_discards_the_fraction() {
        assert_eq!(parse_sql_time_second_of_day("00:00:00"), Some(0));
        assert_eq!(parse_sql_time_second_of_day("12:34:56"), Some(45_296));
        // Sub-second digits parse but never reach the value (Flink's toSecondOfDay * 1000).
        assert_eq!(parse_sql_time_second_of_day("12:34:56.789"), Some(45_296));
        assert_eq!(
            parse_sql_time_second_of_day("12:34:56.123456789"),
            Some(45_296)
        );
        assert_eq!(parse_sql_time_second_of_day("12:34:56."), Some(45_296));
        assert_eq!(parse_sql_time_second_of_day("23:59:59"), Some(86_399));
        // Seconds are required (SQL_TIME_FORMAT, unlike ISO_LOCAL_TIME) and the shape is strict.
        assert_eq!(parse_sql_time_second_of_day("12:34"), None);
        // SMART resolution: hour 24 is midnight when everything else is zero, an error otherwise.
        assert_eq!(parse_sql_time_second_of_day("24:00:00"), Some(0));
        assert_eq!(parse_sql_time_second_of_day("24:00:00.000"), Some(0));
        assert_eq!(parse_sql_time_second_of_day("24:00:01"), None);
        assert_eq!(parse_sql_time_second_of_day("24:00:00.5"), None);
        assert_eq!(parse_sql_time_second_of_day("25:00:00"), None);
        assert_eq!(parse_sql_time_second_of_day("12:34:60"), None);
        assert_eq!(parse_sql_time_second_of_day("12:34:56.1234567890"), None);
        assert_eq!(parse_sql_time_second_of_day("12:34:56Z"), None);
        assert_eq!(parse_sql_time_second_of_day(" 12:34:56"), None);
        assert_eq!(parse_sql_time_second_of_day("123456"), None);
    }

    #[test]
    fn jackson_base64_requires_padding_and_rejects_inner_whitespace() {
        assert_eq!(parse_jackson_base64(""), Ok(vec![]));
        assert_eq!(parse_jackson_base64("AQID"), Ok(vec![1, 2, 3]));
        assert_eq!(parse_jackson_base64("AQ=="), Ok(vec![1]));
        assert_eq!(parse_jackson_base64("AQI="), Ok(vec![1, 2]));
        assert_eq!(parse_jackson_base64("AQIDBA=="), Ok(vec![1, 2, 3, 4]));
        // Whitespace between four-char groups is skipped; inside a group it is an error.
        assert_eq!(parse_jackson_base64(" AQID AQ== "), Ok(vec![1, 2, 3, 1]));
        assert_eq!(parse_jackson_base64("AQ ID"), Err(Base64Error::Recoverable));
        // A trailing partial group without padding fails (jackson-core 2.12+ MIME read behavior).
        assert_eq!(parse_jackson_base64("AQ"), Err(Base64Error::Recoverable));
        assert_eq!(parse_jackson_base64("AQI"), Err(Base64Error::Recoverable));
        assert_eq!(parse_jackson_base64("QQ=Q"), Err(Base64Error::Recoverable));
        // Outside the standard alphabet (url-safe chars included) is an error.
        assert_eq!(parse_jackson_base64("AQ*D"), Err(Base64Error::Recoverable));
        assert_eq!(parse_jackson_base64("AQ-_"), Err(Base64Error::Recoverable));
        // The quote-consuming shapes: a 1-char group, or a group cut after a single '='.
        assert_eq!(parse_jackson_base64("A"), Err(Base64Error::QuoteConsumed));
        assert_eq!(
            parse_jackson_base64("AQIDA"),
            Err(Base64Error::QuoteConsumed)
        );
        assert_eq!(parse_jackson_base64("AQ="), Err(Base64Error::QuoteConsumed));
    }

    #[test]
    fn big_decimal_exponent_boundaries_and_extreme_rescale() {
        assert_eq!(parse_flink_decimal("0e2147483647", 5, 2), Ok(Some(0)));
        assert_eq!(parse_flink_decimal("0e-2147483647", 5, 2), Ok(Some(0)));
        assert_eq!(parse_flink_decimal("0e100000000", 5, 2), Ok(Some(0)));
        assert_eq!(parse_flink_decimal("1e100000000", 5, 2), Ok(None));
        assert_eq!(parse_flink_decimal("1e-100000000", 5, 2), Ok(Some(0)));
        assert_eq!(parse_flink_decimal("1e2147483647", 5, 2), Err(()));
        assert_eq!(parse_flink_decimal("1e-2147483647", 5, 2), Err(()));
        assert_eq!(parse_java_big_decimal("0.0e-2147483647"), None);
        assert_eq!(parse_java_big_decimal("0e2147483648"), None);
        assert_eq!(parse_java_big_decimal("0e-2147483648"), None);
    }

    #[test]
    fn big_decimal_grammar_and_rescale() {
        use num_bigint::BigInt;
        assert_eq!(parse_java_big_decimal("1.5"), Some((BigInt::from(15), 1)));
        assert_eq!(
            parse_java_big_decimal("١.٥e-٢"),
            Some((BigInt::from(15), 3))
        );
        assert_eq!(
            parse_java_big_decimal("-１.５"),
            Some((BigInt::from(-15), 1))
        );
        assert_eq!(parse_java_big_decimal("𝟙.5"), None);
        assert_eq!(parse_java_big_decimal("\u{a0}1.5"), None);
        assert_eq!(parse_java_big_decimal("-1.5"), Some((BigInt::from(-15), 1)));
        assert_eq!(parse_java_big_decimal(".5"), Some((BigInt::from(5), 1)));
        assert_eq!(parse_java_big_decimal("1."), Some((BigInt::from(1), 0)));
        assert_eq!(parse_java_big_decimal("1e5"), Some((BigInt::from(1), -5)));
        assert_eq!(
            parse_java_big_decimal("1.5e-2"),
            Some((BigInt::from(15), 3))
        );
        assert_eq!(parse_java_big_decimal(" 1.5"), None);
        assert_eq!(parse_java_big_decimal("."), None);
        assert_eq!(parse_java_big_decimal("1.5.5"), None);
        assert_eq!(parse_java_big_decimal("NaN"), None);

        // HALF_UP rescale + precision-overflow null, DecimalData.fromBigDecimal's contract.
        assert_eq!(parse_flink_decimal("1.235", 5, 2), Ok(Some(124)));
        assert_eq!(parse_flink_decimal("-1.235", 5, 2), Ok(Some(-124)));
        assert_eq!(parse_flink_decimal("1.234", 5, 2), Ok(Some(123)));
        assert_eq!(parse_flink_decimal("12345.6", 5, 2), Ok(None));
        assert_eq!(parse_flink_decimal("junk", 5, 2), Err(()));
    }
}
