use super::text;
use crate::expression_protocol::certified_op;
use arrow::array::{ArrayRef, Date32Array, Int64Array, StringBuilder, Time32MillisecondArray};
use arrow::datatypes::DataType;
use chrono::{Datelike, NaiveDate};
use std::collections::HashMap;
use std::sync::Arc;
use streamfusion_bridge::timestamp::{
    timestamp_array, timestamp_type, TimestampColumn, TimestampValue,
};

pub(super) fn timestamps(operation: i64, args: &[ArrayRef], target: &DataType) -> Option<ArrayRef> {
    if *target != timestamp_type() {
        return None;
    }
    let mut output = Vec::with_capacity(args.first()?.len());
    for row in 0..args[0].len() {
        if args.iter().any(|arg| arg.is_null(row)) {
            output.push(None);
            continue;
        }
        let input = text(&args[0], row)?.as_bytes();
        let format = if args.len() >= 2 {
            Some(text(&args[1], row)?)
        } else {
            None
        };
        let offset_seconds = if args.len() == 3 {
            fixed_offset(text(&args[2], row)?)?
        } else {
            0
        };
        let (date, seconds, nanos) = parse(input, format)?;
        // TO_TIMESTAMP always returns millisecond precision. Formatted LTZ derives precision
        // from the format, while unformatted LTZ has the same default precision of three.
        let nanos = if operation == certified_op::TO_TIMESTAMP_LTZ_TEXT && format.is_some() {
            nanos
        } else {
            nanos / 1_000_000 * 1_000_000
        };
        let millis = date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis()
            + i64::from(seconds as i32 - offset_seconds) * 1000
            + i64::from(nanos / 1_000_000);
        output.push(Some(TimestampValue::new(millis, nanos % 1_000_000).ok()?));
    }
    Some(Arc::new(timestamp_array(output)))
}

pub(super) fn parse_cast(input: &ArrayRef, target: &DataType, precision: u32) -> Option<ArrayRef> {
    let rows = 0..input.len();
    match target {
        DataType::Date32 => {
            let days = rows.map(|row| {
                if input.is_null(row) {
                    return Some(None);
                }
                let value = text(input, row)?;
                let (date, _, _) = parse(value.as_bytes(), Some("yyyy-MM-dd"))?;
                if !legacy_complete(value, "yyyy-MM-dd", date) {
                    return None;
                }
                Some(Some(date.num_days_from_ce() - 719163))
            });
            Some(Arc::new(Date32Array::from(
                days.collect::<Option<Vec<_>>>()?,
            )))
        }
        DataType::Time32(arrow::datatypes::TimeUnit::Millisecond) => {
            let times = rows.map(|row| {
                if input.is_null(row) {
                    return Some(None);
                }
                let value = text(input, row)?.as_bytes();
                let [h1, h2, b':', m1, m2, b':', s1, s2] = value else {
                    return None;
                };
                let (hour, minute, second) = (
                    digits(&[*h1, *h2])?,
                    digits(&[*m1, *m2])?,
                    digits(&[*s1, *s2])?,
                );
                let time = chrono::NaiveTime::from_hms_opt(hour, minute, second)?;
                use chrono::Timelike;
                Some(Some(time.num_seconds_from_midnight() as i32 * 1000))
            });
            Some(Arc::new(Time32MillisecondArray::from(
                times.collect::<Option<Vec<_>>>()?,
            )))
        }
        ty if *ty == timestamp_type() => {
            let divisor = 10_u32.pow(9_u32.checked_sub(precision)?);
            let timestamps = rows.map(|row| {
                if input.is_null(row) {
                    return Some(None);
                }
                let (date, seconds, nanos) = parse(text(input, row)?.as_bytes(), None)?;
                let nanos = nanos / divisor * divisor;
                let millis = date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis()
                    + i64::from(seconds) * 1000
                    + i64::from(nanos / 1_000_000);
                Some(Some(TimestampValue::new(millis, nanos % 1_000_000).ok()?))
            });
            Some(Arc::new(timestamp_array(
                timestamps.collect::<Option<Vec<_>>>()?,
            )))
        }
        _ => None,
    }
}

pub(super) fn format_cast(
    input: &ArrayRef,
    precision: usize,
    legacy_release: bool,
) -> Option<ArrayRef> {
    let timestamps = TimestampColumn::try_new(input.as_ref()).ok()?;
    let format = crate::flink_functions::date_format::TimestampFormat::from_java_pattern(
        "yyyy-MM-dd HH:mm:ss.SSSSSSSSS",
    )?;
    let mut result = StringBuilder::with_capacity(input.len(), input.len() * (20 + precision));
    let mut formatted = String::new();
    for row in 0..input.len() {
        if timestamps.is_null(row) {
            result.append_null();
            continue;
        }
        let timestamp = timestamps.value(row).ok()?;
        // java.time's formatter and the cast use distinct year representations outside CE 1..9999.
        if !(-62_135_596_800_000..253_402_300_800_000).contains(&timestamp.millis()) {
            return None;
        }
        format.write(&mut formatted, timestamp, 0);
        let fraction = &formatted[20..];
        let width = if legacy_release {
            precision.max(fraction.trim_end_matches('0').len())
        } else {
            precision
        };
        result.append_value(&formatted[..if width == 0 { 19 } else { 20 + width }]);
    }
    Some(Arc::new(result.finish()))
}

pub(super) fn format_numeric(args: &[ArrayRef], target: &DataType) -> Option<ArrayRef> {
    let [values, patterns] = args else {
        return None;
    };
    if target != &DataType::Utf8 {
        return None;
    }
    let values = TimestampColumn::try_new(values.as_ref()).ok()?;
    let mut formats = HashMap::new();
    let mut output = StringBuilder::with_capacity(patterns.len(), patterns.len() * 24);
    let mut formatted = String::new();
    for row in 0..patterns.len() {
        if values.is_null(row) || patterns.is_null(row) {
            output.append_null();
            continue;
        }
        let pattern = text(patterns, row)?;
        let formatter = match formats.entry(pattern) {
            std::collections::hash_map::Entry::Occupied(format) => format.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                crate::flink_functions::date_format::TimestampFormat::from_java_pattern(pattern)?,
            ),
        };
        formatter.write(&mut formatted, values.value(row).ok()?, 0);
        output.append_value(&formatted);
    }
    Some(Arc::new(output.finish()))
}

pub(super) fn legacy_numeric(
    operation: i64,
    args: &[ArrayRef],
    target: &DataType,
) -> Option<ArrayRef> {
    let parsed = (0..args.first()?.len()).map(|row| {
        if args.iter().any(|array| array.is_null(row)) {
            return Some(None);
        }
        let source = text(&args[0], row)?;
        let pattern = if operation == certified_op::CONVERT_TZ_FIXED || args.len() == 1 {
            "yyyy-MM-dd HH:mm:ss"
        } else {
            text(&args[1], row)?
        };
        let (date, seconds, fraction) = parse(source.as_bytes(), Some(pattern))?;
        // SimpleDateFormat uses a hybrid Julian/Gregorian calendar and lenient normalization.
        // A formatted round-trip identifies SMART normalization and excludes legacy-only shapes.
        let midnight = date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis();
        if midnight < -12_219_292_800_000
            || fraction != 0
            || !legacy_complete(source, pattern, date)
        {
            return None;
        }
        Some(Some(midnight + i64::from(seconds) * 1000))
    });
    match (operation, target) {
        (certified_op::TO_DATE_FORMATTED, DataType::Date32) => {
            let days =
                parsed.map(|value| Some(value?.map(|millis| millis.div_euclid(86_400_000) as i32)));
            Some(Arc::new(Date32Array::from(
                days.collect::<Option<Vec<_>>>()?,
            )))
        }
        (certified_op::UNIX_TIMESTAMP_TEXT_UTC, DataType::Int64) => {
            let seconds = parsed.map(|value| Some(value?.map(|millis| millis / 1000)));
            Some(Arc::new(Int64Array::from(
                seconds.collect::<Option<Vec<_>>>()?,
            )))
        }
        (certified_op::CONVERT_TZ_FIXED, DataType::Utf8) => {
            let format = crate::flink_functions::date_format::TimestampFormat::from_java_pattern(
                "yyyy-MM-dd HH:mm:ss",
            )?;
            let mut output = StringBuilder::with_capacity(args[0].len(), args[0].len() * 19);
            let mut formatted = String::new();
            for (row, value) in parsed.enumerate() {
                match value? {
                    None => output.append_null(),
                    Some(millis) => {
                        let from = legacy_offset(text(&args[1], row)?)?;
                        let to = legacy_offset(text(&args[2], row)?)?;
                        let local_millis = millis + i64::from(to - from) * 1000;
                        if !(-12_219_292_800_000..253_402_300_800_000).contains(&local_millis) {
                            return None;
                        }
                        format.write(&mut formatted, TimestampValue::from_millis(local_millis), 0);
                        output.append_value(&formatted);
                    }
                }
            }
            Some(Arc::new(output.finish()))
        }
        _ => None,
    }
}

fn legacy_complete(input: &str, format: &str, date: NaiveDate) -> bool {
    let input = input.as_bytes();
    let len = match format {
        "yyyy-MM-dd" | "yyyy/MM/dd" => 10,
        "yyyy-MM-dd HH:mm:ss" | "yyyy/MM/dd HH:mm:ss" | "yyyy-MM-dd'T'HH:mm:ss" => 19,
        _ => return false,
    };
    input.len() == len
        && digits(&input[8..10]) == Some(date.day())
        && digits(&input[5..7]) == Some(date.month())
        && digits(&input[..4]) == Some(date.year() as u32)
        && (len == 10 || &input[11..13] != b"24")
}

fn legacy_offset(zone: &str) -> Option<i32> {
    if matches!(zone, "UTC" | "GMT") {
        return Some(0);
    }
    fixed_offset(zone.strip_prefix("GMT")?)
}

// Only complete, verified numeric fields use this parser. Flink resolves its remaining grammar,
// invalid input, and release-specific exception behavior through the retained generated evaluator.
fn parse(input: &[u8], pattern: Option<&str>) -> Option<(NaiveDate, u32, u32)> {
    let (date_sep, time_sep, fraction) = match pattern {
        None => (b'-', b' ', None),
        Some("yyyy-MM-dd" | "yyyy/MM/dd") if input.len() == 10 => {
            (pattern?.as_bytes()[4], b' ', Some(0))
        }
        Some(format) => {
            let (base, fraction) = format.split_once('.').unwrap_or((format, ""));
            let (date_sep, time_sep) = match base {
                "yyyy-MM-dd HH:mm:ss" => (b'-', b' '),
                "yyyy/MM/dd HH:mm:ss" => (b'/', b' '),
                "yyyy-MM-dd'T'HH:mm:ss" => (b'-', b'T'),
                _ => return None,
            };
            if fraction.len() > 9 || !fraction.bytes().all(|byte| byte == b'S') {
                return None;
            }
            (date_sep, time_sep, Some(fraction.len()))
        }
    };
    let (date, time) = input.split_at_checked(10)?;
    if date[4] != date_sep || date[7] != date_sep {
        return None;
    }
    let year = digits(&date[..4])? as i32;
    let month = digits(&date[5..7])?;
    let day = digits(&date[8..])?;
    if year == 0 || !(1..=31).contains(&day) {
        return None;
    }
    let first = NaiveDate::from_ymd_opt(year, month, 1)?;
    // DateTimeFormatter's SMART resolver clamps a syntactically valid day to month end.
    let last = first
        .checked_add_months(chrono::Months::new(1))?
        .pred_opt()?
        .day();
    let date = first.with_day(day.min(last))?;
    if time.is_empty() {
        return match pattern {
            None | Some("yyyy-MM-dd" | "yyyy/MM/dd") => Some((date, 0, 0)),
            _ => None,
        };
    }
    if time.len() < 9 || time[0] != time_sep || time[3] != b':' || time[6] != b':' {
        return None;
    }
    let hour = digits(&time[1..3])?;
    let minute = digits(&time[4..6])?;
    let second = digits(&time[7..9])?;
    if minute > 59 || second > 59 || hour > 24 {
        return None;
    }
    let nanos = match time.get(9..) {
        Some([]) if fraction.is_none_or(|width| width == 0) => 0,
        Some([b'.', tail @ ..])
            if !tail.is_empty()
                && tail.len() <= 9
                && fraction.is_none_or(|width| width == tail.len()) =>
        {
            digits(tail)? * 10_u32.pow(9 - tail.len() as u32)
        }
        _ => return None,
    };
    if hour == 24 {
        return (minute == 0 && second == 0 && nanos == 0)
            .then(|| Some((date.succ_opt()?, 0, 0)))
            .flatten();
    }
    Some((date, hour * 3600 + minute * 60 + second, nanos))
}

fn digits(bytes: &[u8]) -> Option<u32> {
    bytes.iter().try_fold(0, |value, byte| {
        byte.is_ascii_digit()
            .then(|| value * 10 + u32::from(*byte - b'0'))
    })
}

fn fixed_offset(zone: &str) -> Option<i32> {
    if matches!(zone, "UTC" | "Z" | "UT" | "GMT") {
        return Some(0);
    }
    let (sign, hour, minute) = match zone.as_bytes() {
        [sign @ (b'+' | b'-'), a, b, b':', c, d] => (*sign, digits(&[*a, *b])?, digits(&[*c, *d])?),
        _ => return None,
    };
    if hour > 18 || minute > 59 || hour == 18 && minute != 0 {
        return None;
    }
    let seconds = (hour * 3600 + minute * 60) as i32;
    Some(if sign == b'-' { -seconds } else { seconds })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;

    #[test]
    fn parses_numeric_formats_smart_calendar_and_fixed_offsets() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![
            Some("1970-01-01 00:00:00.123456789"),
            Some("1969-12-31 23:59:59.000000001"),
            Some("2001-02-31 24:00:00.000000000"),
            None,
        ]));
        let formats: ArrayRef =
            Arc::new(StringArray::from(vec!["yyyy-MM-dd HH:mm:ss.SSSSSSSSS"; 4]));
        let zones: ArrayRef = Arc::new(StringArray::from(vec!["+01:00", "-01:00", "UTC", "UTC"]));
        let output = timestamps(
            certified_op::TO_TIMESTAMP_LTZ_TEXT,
            &[input.clone(), formats.clone(), zones],
            &timestamp_type(),
        )
        .unwrap();
        let column = TimestampColumn::try_new(output.as_ref()).unwrap();
        assert_eq!(
            column.value(0).unwrap(),
            TimestampValue::new(-3599877, 456789).unwrap()
        );
        assert_eq!(
            column.value(1).unwrap(),
            TimestampValue::new(3599000, 1).unwrap()
        );
        assert_eq!(column.value(2).unwrap().millis(), 983404800000);
        assert!(column.is_null(3));
        let output = timestamps(
            certified_op::TO_TIMESTAMP_TEXT,
            &[input, formats],
            &timestamp_type(),
        )
        .unwrap();
        let column = TimestampColumn::try_new(output.as_ref()).unwrap();
        assert_eq!(column.value(0).unwrap(), TimestampValue::from_millis(123));
        assert_eq!(column.value(1).unwrap(), TimestampValue::from_millis(-1000));
        assert!(fixed_offset("PST").is_none());
        assert!(parse(b"2001-02-01 24:01:00", None).is_none());
        assert!(parse(b"0000-01-01", None).is_none());
    }
}
