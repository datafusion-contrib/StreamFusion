use crate::flink_functions::calendar::CalendarOffsets;
use chrono::{DateTime, Datelike, Timelike};
use jni::objects::{JString, JValue};
use std::collections::HashMap;
use std::fmt::Write;
use std::sync::{Arc, Mutex, OnceLock};
use streamfusion_bridge::timestamp::TimestampValue;

pub(super) struct Calendar {
    offsets: CalendarOffsets,
    fixed_name: Option<String>,
}

impl Calendar {
    fn decode(table: &str) -> Option<Self> {
        let (name, offsets) = table.split_once('|')?;
        Some(Self {
            offsets: CalendarOffsets::decode(offsets).ok()?,
            fixed_name: (!name.is_empty()).then(|| name.to_owned()),
        })
    }

    pub(super) fn append(&self, field: u8, millis: i64, out: &mut String) -> Option<()> {
        const WEEKDAYS: [&str; 7] = [
            "Sunday",
            "Monday",
            "Tuesday",
            "Wednesday",
            "Thursday",
            "Friday",
            "Saturday",
        ];
        const MONTHS: [&str; 12] = [
            "January",
            "February",
            "March",
            "April",
            "May",
            "June",
            "July",
            "August",
            "September",
            "October",
            "November",
            "December",
        ];
        let offset = self.offsets.offset(millis);
        let time = DateTime::from_timestamp_millis(millis.checked_add(offset)?)?;
        // Java's default calendar has a Julian cutover. Chrono's Gregorian fields agree after it.
        if time.year() < 1583 {
            return None;
        }
        let (hour, minute, second) = (time.hour(), time.minute(), time.second());
        let (_, hour12) = time.hour12();
        let half = if hour < 12 { "am" } else { "pm" };
        let month = MONTHS[time.month0() as usize];
        let weekday = WEEKDAYS[time.weekday().num_days_from_sunday() as usize];
        let (year, month_number, day) = (time.year(), time.month(), time.day());
        match field {
            b'H' => write!(out, "{hour:02}").ok()?,
            b'I' => write!(out, "{hour12:02}").ok()?,
            b'k' => write!(out, "{hour}").ok()?,
            b'l' => write!(out, "{hour12}").ok()?,
            b'M' => write!(out, "{minute:02}").ok()?,
            b'S' => write!(out, "{second:02}").ok()?,
            b'L' => write!(out, "{:03}", time.timestamp_subsec_millis()).ok()?,
            b'N' => write!(out, "{:09}", time.timestamp_subsec_nanos()).ok()?,
            b'p' => out.push_str(half),
            b'z' => {
                let minutes = offset.unsigned_abs() / 60_000;
                let sign = if offset < 0 { '-' } else { '+' };
                write!(out, "{sign}{:02}{:02}", minutes / 60, minutes % 60).ok()?;
            }
            b'Z' => out.push_str(self.fixed_name.as_deref()?),
            b'B' => out.push_str(month),
            b'b' | b'h' => out.push_str(&month[..3]),
            b'A' => out.push_str(weekday),
            b'a' => out.push_str(&weekday[..3]),
            b'C' => write!(out, "{:02}", year / 100).ok()?,
            b'Y' => write!(out, "{year:04}").ok()?,
            b'y' => write!(out, "{:02}", year % 100).ok()?,
            b'j' => write!(out, "{:03}", time.ordinal()).ok()?,
            b'm' => write!(out, "{month_number:02}").ok()?,
            b'd' => write!(out, "{day:02}").ok()?,
            b'e' => write!(out, "{day}").ok()?,
            b'R' => write!(out, "{hour:02}:{minute:02}").ok()?,
            b'T' => write!(out, "{hour:02}:{minute:02}:{second:02}").ok()?,
            b'r' => write!(
                out,
                "{hour12:02}:{minute:02}:{second:02} {}",
                if hour < 12 { "AM" } else { "PM" }
            )
            .ok()?,
            b'D' => write!(out, "{month_number:02}/{day:02}/{:02}", year % 100).ok()?,
            b'F' => write!(out, "{year:04}-{month_number:02}-{day:02}").ok()?,
            b'c' => write!(
                out,
                "{} {} {day:02} {hour:02}:{minute:02}:{second:02} {} {year:04}",
                &weekday[..3],
                &month[..3],
                self.fixed_name.as_deref()?
            )
            .ok()?,
            _ => return None,
        }
        Some(())
    }
}

pub(super) fn append_timestamp_value(value: TimestampValue, out: &mut String) -> Option<()> {
    let seconds = value.millis().div_euclid(1000);
    let nanos = value.millis().rem_euclid(1000) as u32 * 1_000_000 + value.nano_of_milli();
    let date = DateTime::from_timestamp(seconds, nanos)?;
    let year = date.year();
    match year {
        ..=-1 => write!(out, "-{:04}", year.unsigned_abs()).ok()?,
        0..=9999 => write!(out, "{year:04}").ok()?,
        _ => write!(out, "+{year}").ok()?,
    }
    write!(
        out,
        "-{:02}-{:02}T{:02}:{:02}",
        date.month(),
        date.day(),
        date.hour(),
        date.minute()
    )
    .ok()?;
    if date.second() != 0 || nanos != 0 {
        write!(out, ":{:02}", date.second()).ok()?;
    }
    if nanos != 0 {
        if nanos.is_multiple_of(1_000_000) {
            write!(out, ".{:03}", nanos / 1_000_000).ok()?;
        } else if nanos.is_multiple_of(1000) {
            write!(out, ".{:06}", nanos / 1000).ok()?;
        } else {
            write!(out, ".{nanos:09}").ok()?;
        }
    }
    Some(())
}

pub(super) fn worker_calendar() -> Option<Arc<Calendar>> {
    const CLASS: &str = "tech/streamfusion/planner/NativeUnixTimeFormat";
    static HISTORY: OnceLock<Mutex<HashMap<String, Arc<Calendar>>>> = OnceLock::new();
    let history = HISTORY.get_or_init(Mutex::default);
    let mut env = streamfusion_bridge::JVM
        .get()?
        .attach_current_thread()
        .ok()?;
    env.with_local_frame(4, |env| -> jni::errors::Result<_> {
        let zone = env
            .call_static_method(CLASS, "printfTimeZoneId", "()Ljava/lang/String;", &[])?
            .l()?;
        if zone.is_null() {
            return Ok(None);
        }
        let zone = JString::from(zone);
        let id: String = env.get_string(&zone)?.into();
        if let Some(calendar) = history.lock().expect("PRINTF calendar cache").get(&id) {
            return Ok(Some(Arc::clone(calendar)));
        }
        let encoded = env
            .call_static_method(
                CLASS,
                "printfTimeZoneHistory",
                "(Ljava/lang/String;)Ljava/lang/String;",
                &[JValue::Object(&zone)],
            )?
            .l()?;
        if encoded.is_null() {
            return Ok(None);
        }
        let encoded: String = env.get_string(&JString::from(encoded))?.into();
        let calendar = Calendar::decode(&encoded).map(Arc::new);
        if let Some(calendar) = &calendar {
            history
                .lock()
                .expect("PRINTF calendar cache")
                .insert(id, Arc::clone(calendar));
        }
        Ok(calendar)
    })
    .ok()
    .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_us_calendar_fields_with_fraction_and_zone() {
        let calendar = Calendar::decode("UTC|0").unwrap();
        let millis = 5000 + 7;
        for (field, expected) in [
            (b'c', "Thu Jan 01 00:00:05 UTC 1970"),
            (b'F', "1970-01-01"),
            (b'e', "1"),
            (b'I', "12"),
            (b'N', "007000000"),
            (b'j', "001"),
            (b'z', "+0000"),
        ] {
            let mut out = String::new();
            calendar.append(field, millis, &mut out).unwrap();
            assert_eq!(out, expected, "{}", char::from(field));
        }
    }
}
