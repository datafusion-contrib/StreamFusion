use super::{integer, text};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, StringArray,
    StringBuilder,
};
use arrow::datatypes::DataType;
use std::cell::OnceCell;
use std::collections::HashMap;
use std::fmt::Write;
use std::sync::{Arc, OnceLock};
use streamfusion_bridge::timestamp::{is_timestamp, TimestampColumn};

mod temporal;

pub(super) fn evaluate(args: &[ArrayRef]) -> Option<ArrayRef> {
    const CACHED_FORMATS: usize = 64;
    let (formats, args) = args.split_first()?;
    let formats = formats.as_any().downcast_ref::<StringArray>()?;
    if !formats.is_empty() && formats.null_count() == 0 {
        let pattern = formats.value(0);
        if formats.iter().skip(1).all(|value| value == Some(pattern)) {
            return literal::<true>(pattern, args, formats.len());
        }
    }
    let mut cache = HashMap::new();
    let mut uncached = Vec::new();
    let mut output = StringBuilder::with_capacity(formats.len(), formats.len().saturating_mul(32));
    let mut scratch = String::new();
    let mut value = String::with_capacity(32);
    let calendar = OnceCell::new();
    for (row, pattern) in formats.iter().enumerate() {
        let Some(pattern) = pattern else {
            output.append_null();
            continue;
        };
        let parts = if let Some(parts) = cache.get(pattern) {
            parts
        } else if cache.len() < CACHED_FORMATS {
            let mut parts = Vec::new();
            collect_parts(pattern, &mut parts)?;
            cache.entry(pattern).or_insert(parts)
        } else {
            uncached.clear();
            collect_parts(pattern, &mut uncached)?;
            &uncached
        };
        scratch.clear();
        for part in parts {
            part.write::<true>(args, row, &mut scratch, &mut value, &calendar)?;
        }
        output.append_value(&scratch);
    }
    Some(Arc::new(output.finish()))
}

#[cfg(test)]
fn format(pattern: &str, args: &[ArrayRef], row: usize) -> Option<String> {
    let mut output = String::with_capacity(pattern.len() + 32);
    let mut value = String::new();
    let calendar = OnceCell::new();
    parse_format(pattern, |part| {
        part.write::<true>(args, row, &mut output, &mut value, &calendar)
    })?;
    Some(output)
}

pub(super) fn primitive_literal<const BOOLEAN_OBJECTS: bool>(
    pattern: &str,
    args: &[ArrayRef],
    rows: usize,
) -> Option<ArrayRef> {
    literal::<BOOLEAN_OBJECTS>(pattern, args, rows)
}

fn literal<const BOOLEAN_OBJECTS: bool>(
    pattern: &str,
    args: &[ArrayRef],
    rows: usize,
) -> Option<ArrayRef> {
    let mut parts = Vec::new();
    collect_parts(pattern, &mut parts)?;
    let mut output = StringBuilder::with_capacity(rows, rows.saturating_mul(pattern.len() + 32));
    let mut scratch = String::with_capacity(pattern.len() + 32);
    let mut value = String::with_capacity(32);
    let calendar = OnceCell::new();
    for row in 0..rows {
        scratch.clear();
        for part in &parts {
            part.write::<BOOLEAN_OBJECTS>(args, row, &mut scratch, &mut value, &calendar)?;
        }
        output.append_value(&scratch);
    }
    Some(Arc::new(output.finish()))
}

enum FormatPart<'a> {
    Text(&'a str),
    Percent {
        width: usize,
        left: bool,
    },
    Argument {
        index: usize,
        conversion: u8,
        width: usize,
        precision: Option<usize>,
        left: bool,
        zero: bool,
        hex_width_ignores_sign: bool,
        plus: bool,
        space: bool,
        alternate: bool,
        parentheses: bool,
        grouping: bool,
        temporal: Option<u8>,
    },
}

fn parse_format<'a>(
    pattern: &'a str,
    mut append: impl FnMut(FormatPart<'a>) -> Option<()>,
) -> Option<()> {
    let bytes = pattern.as_bytes();
    let mut i = 0;
    let mut ordinary = 0;
    let mut previous = None;
    while i < bytes.len() {
        let Some(percent) = pattern[i..].find('%') else {
            return append(FormatPart::Text(&pattern[i..]));
        };
        if percent > 0 {
            append(FormatPart::Text(&pattern[i..i + percent]))?;
        }
        i += percent + 1;
        let escape = match bytes.get(i) {
            Some(b'%') => Some("%"),
            Some(b'n') => Some(worker_line_separator()),
            _ => None,
        };
        if let Some(escape) = escape {
            append(FormatPart::Text(escape))?;
            i += 1;
            continue;
        }
        let digits_start = i;
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        let explicit = if bytes.get(i) == Some(&b'$') {
            let index = pattern[digits_start..i]
                .parse::<i32>()
                .ok()?
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())?;
            i += 1;
            Some(index)
        } else {
            i = digits_start;
            None
        };
        let mut left = false;
        let mut zero = false;
        let mut plus = false;
        let mut space = false;
        let mut reuse = false;
        let mut alternate = false;
        let mut parentheses = false;
        let mut grouping = false;
        while let Some(flag) = bytes.get(i) {
            let seen = match flag {
                b'-' => &mut left,
                b'0' => &mut zero,
                b'+' => &mut plus,
                b' ' => &mut space,
                b'<' => &mut reuse,
                b'#' => &mut alternate,
                b'(' => &mut parentheses,
                b',' => &mut grouping,
                _ => break,
            };
            if *seen {
                return None;
            }
            *seen = true;
            i += 1;
        }
        if left && zero || plus && space || explicit.is_some() && reuse {
            return None;
        }
        let start = i;
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        let width = if start == i {
            0
        } else {
            pattern[start..i].parse::<usize>().ok()?
        };
        if width > 10000 || (left || zero) && width == 0 {
            return None;
        }
        let precision = if bytes.get(i) == Some(&b'.') {
            i += 1;
            let start = i;
            while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                i += 1;
            }
            Some(pattern[start..i].parse::<usize>().ok()?)
        } else {
            None
        };
        if precision.is_some_and(|p| p > i32::MAX as usize) {
            return None;
        }
        let conversion = *bytes.get(i)?;
        i += 1;
        let temporal = if matches!(conversion, b't' | b'T') {
            let field = *bytes.get(i)?;
            i += 1;
            if !b"HIklMSLNpzZsQBbhAaCYyjmdeRTrDFc".contains(&field)
                || precision.is_some()
                || plus
                || space
                || zero
                || alternate
                || parentheses
                || grouping
            {
                return None;
            }
            Some(field)
        } else {
            None
        };
        if conversion == b'n' {
            if width != 0
                || left
                || reuse
                || precision.is_some()
                || zero
                || plus
                || space
                || alternate
                || parentheses
                || grouping
            {
                return None;
            }
            append(FormatPart::Text(worker_line_separator()))?;
            continue;
        }
        if conversion == b'%' {
            if reuse
                || precision.is_some()
                || zero
                || plus
                || space
                || alternate
                || parentheses
                || grouping
            {
                return None;
            }
            append(FormatPart::Percent { width, left })?;
            continue;
        }
        if (alternate
            && !matches!(
                conversion,
                b'x' | b'X' | b'o' | b'f' | b'e' | b'E' | b'a' | b'A'
            ))
            || (parentheses && !matches!(conversion, b'd' | b'f' | b'e' | b'E' | b'g' | b'G'))
            || (grouping && !matches!(conversion, b'd' | b'f' | b'g' | b'G'))
        {
            return None;
        }
        if matches!(conversion, b's' | b'S' | b'b' | b'B' | b'h' | b'H') && (plus || space || zero)
        {
            return None;
        }
        if matches!(conversion, b'x' | b'X' | b'o') && (plus || space)
            || matches!(conversion, b'c' | b'C') && (precision.is_some() || plus || space || zero)
        {
            return None;
        }
        if !matches!(
            conversion,
            b's' | b'S'
                | b'd'
                | b'x'
                | b'X'
                | b'o'
                | b'b'
                | b'B'
                | b'f'
                | b'e'
                | b'E'
                | b'g'
                | b'G'
                | b'c'
                | b'C'
                | b'h'
                | b'H'
                | b'a'
                | b'A'
                | b't'
                | b'T'
        ) {
            return None;
        }
        let index = if reuse {
            previous?
        } else if let Some(index) = explicit {
            index
        } else {
            let index = ordinary;
            ordinary += 1;
            index
        };
        previous = Some(index);
        let hex_width_ignores_sign =
            zero && matches!(conversion, b'a' | b'A') && worker_hex_width_ignores_sign()?;
        append(FormatPart::Argument {
            index,
            conversion,
            width,
            precision,
            left,
            zero,
            hex_width_ignores_sign,
            plus,
            space,
            alternate,
            parentheses,
            grouping,
            temporal,
        })?;
    }
    Some(())
}

fn collect_parts<'a>(pattern: &'a str, parts: &mut Vec<FormatPart<'a>>) -> Option<()> {
    parse_format(pattern, |part| {
        parts.push(part);
        Some(())
    })
}

fn worker_line_separator() -> &'static str {
    static SEPARATOR: OnceLock<String> = OnceLock::new();
    let Some(vm) = streamfusion_bridge::JVM.get() else {
        return if cfg!(windows) { "\r\n" } else { "\n" };
    };
    SEPARATOR.get_or_init(|| {
        let mut env = vm.attach_current_thread().expect("PRINTF worker JVM");
        env.with_local_frame(2, |env| -> jni::errors::Result<String> {
            let result = env
                .call_static_method(
                    "java/lang/System",
                    "lineSeparator",
                    "()Ljava/lang/String;",
                    &[],
                )?
                .l()?;
            let string = jni::objects::JString::from(result);
            let separator = env.get_string(&string)?;
            Ok(separator.into())
        })
        .expect("read PRINTF worker line separator")
    })
}

fn worker_hex_width_ignores_sign() -> Option<bool> {
    static IGNORES_SIGN: OnceLock<Option<bool>> = OnceLock::new();
    let Some(vm) = streamfusion_bridge::JVM.get() else {
        return Some(false);
    };
    *IGNORES_SIGN.get_or_init(|| {
        // The sign-width rule differs across JDK releases and vendor backports.
        let mut env = vm.attach_current_thread().ok()?;
        let formatted = env
            .with_local_frame(8, |env| -> jni::errors::Result<String> {
                use jni::objects::{JString, JValue};

                let locale = env
                    .get_static_field("java/util/Locale", "US", "Ljava/util/Locale;")?
                    .l()?;
                let format = env.new_string("%+08a")?;
                let one = env
                    .call_static_method(
                        "java/lang/Double",
                        "valueOf",
                        "(D)Ljava/lang/Double;",
                        &[JValue::Double(1.0)],
                    )?
                    .l()?;
                let args = env.new_object_array(1, "java/lang/Object", &one)?;
                let result = env
                    .call_static_method(
                        "java/lang/String",
                        "format",
                        "(Ljava/util/Locale;Ljava/lang/String;[Ljava/lang/Object;)Ljava/lang/String;",
                        &[
                            JValue::Object(&locale),
                            JValue::Object(format.as_ref()),
                            JValue::Object(args.as_ref()),
                        ],
                    )?
                    .l()?;
                let result = JString::from(result);
                let text = env.get_string(&result)?;
                Ok(text.into())
            })
            .ok()?;
        match formatted.as_str() {
            "+0x1.0p0" => Some(false),
            "+0x01.0p0" => Some(true),
            _ => None,
        }
    })
}

impl FormatPart<'_> {
    fn write<const BOOLEAN_OBJECTS: bool>(
        &self,
        args: &[ArrayRef],
        row: usize,
        output: &mut String,
        value: &mut String,
        calendar: &OnceCell<Option<Arc<temporal::Calendar>>>,
    ) -> Option<()> {
        let Self::Argument {
            index,
            conversion,
            width,
            precision,
            left,
            zero,
            hex_width_ignores_sign,
            plus,
            space,
            alternate,
            parentheses,
            grouping,
            temporal,
        } = *self
        else {
            match self {
                Self::Text(text) => output.push_str(text),
                Self::Percent { width, left } => {
                    let padding = width.saturating_sub(1);
                    if *left {
                        output.push('%');
                    }
                    output.extend(std::iter::repeat_n(' ', padding));
                    if !*left {
                        output.push('%');
                    }
                }
                Self::Argument { .. } => unreachable!(),
            }
            return Some(());
        };
        let mut digits = itoa::Buffer::new();
        let arg = args.get(index)?;
        value.clear();
        let mut prefix = 0;
        let mut zero_pad = zero;
        let mut precision_zeros = 0;
        if arg.is_null(row) {
            value.push_str(if matches!(conversion, b'b' | b'B') {
                "false"
            } else {
                "null"
            });
        } else {
            match conversion {
                b't' | b'T' => {
                    let millis = arg
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()?
                        .value(row);
                    match temporal? {
                        b'Q' => value.push_str(digits.format(millis)),
                        b's' => value.push_str(digits.format(millis / 1000)),
                        field => calendar
                            .get_or_init(temporal::worker_calendar)
                            .as_ref()?
                            .append(field, millis, value)?,
                    }
                }
                b's' | b'S' => {
                    if plus || space || zero {
                        return None;
                    }
                    if let Some(text) = text(arg, row) {
                        value.push_str(text);
                    } else if let Some(number) = integer(arg, row) {
                        value.push_str(digits.format(number));
                    } else if BOOLEAN_OBJECTS && arg.data_type() == &DataType::Boolean {
                        value.push_str(
                            if arg.as_any().downcast_ref::<BooleanArray>()?.value(row) {
                                "true"
                            } else {
                                "false"
                            },
                        );
                    } else if let Some(values) = arg.as_any().downcast_ref::<Decimal128Array>() {
                        append_decimal_text(values.value(row), values.scale(), value)?;
                    } else if let Some(number) = floating(arg, row) {
                        append_floating_text(number, arg.data_type() == &DataType::Float32, value)?;
                    } else if is_timestamp(arg.data_type()) {
                        temporal::append_timestamp_value(
                            TimestampColumn::try_new(arg.as_ref())
                                .ok()?
                                .value(row)
                                .ok()?,
                            value,
                        )?;
                    } else {
                        return None;
                    }
                }
                b'd' => {
                    if precision.is_some() {
                        return None;
                    }
                    let number = integer(arg, row)?;
                    let bracketed = number < 0 && parentheses;
                    if number < 0 {
                        value.push(if bracketed { '(' } else { '-' });
                    } else if plus {
                        value.push('+');
                    } else if space {
                        value.push(' ');
                    }
                    prefix = value.len();
                    append_integral_digits(digits.format(number.unsigned_abs()), grouping, value);
                    if bracketed {
                        value.push(')');
                    }
                }
                // Formatter treats any non-NULL, non-Boolean object as true.
                b'b' | b'B' if arg.data_type() != &DataType::Boolean => {
                    value.push_str("true");
                }
                b'b' | b'B' if BOOLEAN_OBJECTS && arg.data_type() == &DataType::Boolean => {
                    value.push_str(if arg.as_any().downcast_ref::<BooleanArray>()?.value(row) {
                        "true"
                    } else {
                        "false"
                    });
                }
                b'h' | b'H' => {
                    let hash = if BOOLEAN_OBJECTS && arg.data_type() == &DataType::Boolean {
                        if arg.as_any().downcast_ref::<BooleanArray>()?.value(row) {
                            1231
                        } else {
                            1237
                        }
                    } else if let Some(array) = arg.as_any().downcast_ref::<Float32Array>() {
                        let number = array.value(row);
                        if number.is_nan() {
                            0x7fc0_0000
                        } else {
                            number.to_bits()
                        }
                    } else if let Some(array) = arg.as_any().downcast_ref::<Float64Array>() {
                        let number = array.value(row);
                        let bits = if number.is_nan() {
                            0x7ff8_0000_0000_0000
                        } else {
                            number.to_bits()
                        };
                        (bits ^ (bits >> 32)) as u32
                    } else if let Some(array) = arg.as_any().downcast_ref::<Decimal128Array>() {
                        decimal_hash(array.value(row), array.scale())
                    } else if let Some(text) = text(arg, row) {
                        crate::flink_key::hash_string_bytes(text.as_bytes()) as u32
                    } else if is_timestamp(arg.data_type()) {
                        let value = TimestampColumn::try_new(arg.as_ref())
                            .ok()?
                            .value(row)
                            .ok()?;
                        let millis = value.millis();
                        ((millis ^ (millis >> 32)) as u32)
                            .wrapping_mul(31)
                            .wrapping_add(value.nano_of_milli())
                    } else {
                        let number = integer(arg, row)?;
                        if arg.data_type() == &DataType::Int64 {
                            (number ^ (number >> 32)) as u32
                        } else {
                            number as u32
                        }
                    };
                    write!(value, "{hash:x}").ok()?;
                }
                b'f' | b'e' | b'E' | b'g' | b'G' | b'a' | b'A' => {
                    // Java Formatter receives a boxed Float or Double, but DECIMAL stays
                    // DecimalData and retains the released function's argument-type checks.
                    let number = floating(arg, row)?;
                    zero_pad &= number.is_finite();
                    if number.is_nan() {
                        value.push_str("NaN");
                    } else {
                        let bracketed = number.is_sign_negative() && parentheses;
                        if number.is_sign_negative() {
                            value.push(if bracketed { '(' } else { '-' });
                        } else if plus {
                            value.push('+');
                        } else if space {
                            value.push(' ');
                        }
                        prefix = value.len();
                        if number.is_infinite() {
                            value.push_str("Infinity");
                        } else if matches!(conversion, b'a' | b'A') {
                            precision_zeros = append_hexadecimal(number.abs(), precision, value)?;
                            prefix += 2;
                        } else {
                            append_decimal_float(
                                number.abs(),
                                precision.unwrap_or(6),
                                conversion.to_ascii_lowercase(),
                                alternate,
                                grouping,
                                value,
                            )?;
                        }
                        if bracketed {
                            value.push(')');
                        }
                    }
                }
                b'c' | b'C' => {
                    if precision.is_some() || plus || space || zero {
                        return None;
                    }
                    if !matches!(
                        arg.data_type(),
                        DataType::Int8 | DataType::Int16 | DataType::Int32
                    ) {
                        return None;
                    }
                    let code = u32::try_from(integer(arg, row)?).ok()?;
                    value.push(char::from_u32(code)?);
                }
                b'x' | b'X' | b'o' => {
                    if precision.is_some() || plus || space {
                        return None;
                    }
                    let number = integer(arg, row)?;
                    let bits = match arg.data_type() {
                        DataType::Int8 => number as u8 as u64,
                        DataType::Int16 => number as u16 as u64,
                        DataType::Int32 => number as u32 as u64,
                        DataType::Int64 => number as u64,
                        _ => return None,
                    };
                    if alternate {
                        value.push_str(if conversion == b'o' { "0" } else { "0x" });
                        prefix = value.len();
                    }
                    if conversion == b'o' {
                        write!(value, "{bits:o}").ok()?;
                    } else {
                        write!(value, "{bits:x}").ok()?;
                    }
                }
                _ => return None,
            }
        }
        if precision.is_some()
            && !matches!(
                conversion,
                b's' | b'S'
                    | b'b'
                    | b'B'
                    | b'f'
                    | b'e'
                    | b'E'
                    | b'g'
                    | b'G'
                    | b'h'
                    | b'H'
                    | b'a'
                    | b'A'
            )
        {
            return None;
        }
        if let Some(limit) = precision.filter(|_| {
            !matches!(conversion, b'f' | b'e' | b'E' | b'g' | b'G' | b'a' | b'A')
                || arg.is_null(row)
        }) {
            value.truncate(utf16_prefix(value, limit)?);
        }
        if matches!(
            conversion,
            b'S' | b'X' | b'B' | b'C' | b'H' | b'A' | b'E' | b'G' | b'T'
        ) {
            if value.is_ascii() {
                value.make_ascii_uppercase();
            } else {
                *value = super::super::jdk_case::printf_uppercase(value)?;
            }
        }
        let length = if value.is_ascii() {
            value.len()
        } else {
            value.encode_utf16().count()
        };
        let padding = width.saturating_sub(length);
        if left {
            output.push_str(value);
            output.extend(std::iter::repeat_n(' ', padding));
        } else if zero_pad && !arg.is_null(row) {
            output.push_str(&value[..prefix]);
            // Java applies leading hexadecimal zero padding before padding the fraction.
            let sign = usize::from(hex_width_ignores_sign && prefix == 3);
            output.extend(std::iter::repeat_n(
                '0',
                width.saturating_sub(length - precision_zeros - sign),
            ));
            output.push_str(&value[prefix..]);
        } else {
            output.extend(std::iter::repeat_n(' ', padding));
            output.push_str(value);
        }
        Some(())
    }
}

fn decimal_hash(unscaled: i128, scale: i8) -> u32 {
    let magnitude = unscaled.unsigned_abs().to_be_bytes();
    let hash = magnitude.chunks_exact(4).fold(0_u32, |hash, word| {
        hash.wrapping_mul(31)
            .wrapping_add(u32::from_be_bytes(word.try_into().expect("four-byte word")))
    });
    let signed = if unscaled < 0 {
        hash.wrapping_neg()
    } else {
        hash
    };
    signed.wrapping_mul(31).wrapping_add(scale as u32)
}

fn floating(array: &ArrayRef, row: usize) -> Option<f64> {
    if let Some(values) = array.as_any().downcast_ref::<Float32Array>() {
        return Some(f64::from(values.value(row)));
    }
    array
        .as_any()
        .downcast_ref::<Float64Array>()
        .map(|values| values.value(row))
}

fn append_floating_text(value: f64, single_precision: bool, text: &mut String) -> Option<()> {
    if value.is_nan() {
        text.push_str("NaN");
        return Some(());
    }
    if value.is_sign_negative() {
        text.push('-');
    }
    let value = value.abs();
    if value.is_infinite() {
        text.push_str("Infinity");
        return Some(());
    }
    if value == 0.0 {
        text.push_str("0.0");
        return Some(());
    }
    let limit = if single_precision {
        1_u64 << 24
    } else {
        1_u64 << 53
    };
    if value > limit as f64 {
        return None;
    }
    let bits = value.to_bits();
    let exponent = (bits >> 52) as i32 - 1023;
    let significand = (bits & ((1 << 52) - 1)) | (1 << 52);
    let scale = (52 - exponent - significand.trailing_zeros() as i32).max(0);
    if scale > 6 {
        return None;
    }
    // These dyadic numbers have an exact terminating decimal with at most six fraction
    // digits. A wider round-trip interval could permit a different shorter JDK rendering.
    let adjacent_gap = if single_precision {
        f64::from(f32::from_bits((value as f32).to_bits() + 1)) - value
    } else {
        f64::from_bits(bits + 1) - value
    };
    if scale > 0 && adjacent_gap >= 10_f64.powi(-scale) {
        return None;
    }
    let unscaled = round_dyadic_decimal(bits, scale)?;
    let mut buffer = itoa::Buffer::new();
    let digits = buffer.format(unscaled);
    if (0.001..10_000_000.0).contains(&value) {
        append_fixed_digits(digits, scale as usize, false, false, text);
        if scale == 0 {
            text.push_str(".0");
        }
    } else {
        let significant = digits.trim_end_matches('0');
        let (first, fraction) = significant.split_at(1);
        text.push_str(first);
        text.push('.');
        text.push_str(if fraction.is_empty() { "0" } else { fraction });
        let exponent = digits.len() as i32 - 1 - scale;
        write!(text, "E{exponent}").ok()?;
    }
    Some(())
}

fn append_integral_digits(digits: &str, grouping: bool, text: &mut String) {
    if !grouping || digits.len() <= 3 {
        text.push_str(digits);
        return;
    }
    for (index, byte) in digits.bytes().enumerate() {
        if index != 0 && (digits.len() - index).is_multiple_of(3) {
            text.push(',');
        }
        text.push(char::from(byte));
    }
}

fn append_decimal_float(
    value: f64,
    precision: usize,
    conversion: u8,
    alternate: bool,
    grouping: bool,
    text: &mut String,
) -> Option<()> {
    let mut buffer = itoa::Buffer::new();
    if conversion == b'f' {
        if value <= (1_u64 << 53) as f64 && value.fract() == 0.0 && precision <= 256 {
            append_integral_digits(buffer.format(value as u64), grouping, text);
            if precision != 0 || alternate {
                text.push('.');
                text.extend(std::iter::repeat_n('0', precision));
            }
            return Some(());
        }
        if precision > 16 {
            return None;
        }
        let unscaled = certified_decimal_round(value, precision as i32)?;
        append_fixed_digits(
            buffer.format(unscaled),
            precision,
            alternate,
            grouping,
            text,
        );
        return Some(());
    }

    let significant = if conversion == b'g' {
        precision.max(1)
    } else {
        precision.checked_add(1)?
    };
    if significant > 17 {
        return None;
    }
    let (unscaled, exponent) = if value == 0.0 {
        (0, 0)
    } else {
        let mut exponent = value.log10().floor() as i32;
        if !(-16..=16).contains(&exponent) {
            return None;
        }
        let mut unscaled = certified_decimal_round(value, significant as i32 - 1 - exponent)?;
        if unscaled >= 10_u128.pow(significant as u32) {
            unscaled /= 10;
            exponent += 1;
        }
        if unscaled < 10_u128.pow(significant as u32 - 1) {
            return None;
        }
        (unscaled, exponent)
    };
    if conversion == b'g' && (-4..significant as i32).contains(&exponent) {
        let fraction = (significant as i32 - 1 - exponent) as usize;
        append_fixed_digits(buffer.format(unscaled), fraction, false, grouping, text);
        return Some(());
    }
    let digits = buffer.format(unscaled);
    let (first, fraction) = digits.split_at(1);
    text.push_str(first);
    if significant > 1 || alternate {
        text.push('.');
        text.push_str(fraction);
        text.extend(std::iter::repeat_n('0', significant - digits.len()));
    }
    write!(
        text,
        "e{}{:02}",
        if exponent < 0 { '-' } else { '+' },
        exponent.unsigned_abs()
    )
    .ok()
}

fn append_fixed_digits(
    digits: &str,
    precision: usize,
    alternate: bool,
    grouping: bool,
    text: &mut String,
) {
    let (integer, fraction) = digits.split_at(digits.len().saturating_sub(precision));
    if integer.is_empty() {
        text.push('0');
    } else {
        append_integral_digits(integer, grouping, text);
    }
    if precision != 0 || alternate {
        text.push('.');
        text.extend(std::iter::repeat_n('0', precision - fraction.len()));
        text.push_str(fraction);
    }
}

fn certified_decimal_round(value: f64, scale: i32) -> Option<u128> {
    if value == 0.0 || scale >= 0 && scale <= 16 && value < 1e-17 {
        return Some(0);
    }
    // Java rounds a decimal representation of the double. Every decimal that rounds back to
    // this double lies between its neighbours. Certify only when both endpoints round the same
    // way, so the answer is independent of how many digits the worker JDK selected.
    let lower = round_dyadic_decimal(value.to_bits() - 1, scale)?;
    let upper = round_dyadic_decimal(value.to_bits() + 1, scale)?;
    (lower == upper).then_some(lower)
}

fn round_dyadic_decimal(bits: u64, scale: i32) -> Option<u128> {
    let encoded_exponent = (bits >> 52) as i32;
    if encoded_exponent == 2047 {
        return None;
    }
    let mut numerator = u128::from(bits & ((1_u64 << 52) - 1));
    if encoded_exponent != 0 {
        numerator |= 1_u128 << 52;
    }
    let power_two = encoded_exponent.max(1) - 1023 - 52 + scale;
    let power_five = 5_u128.checked_pow(scale.unsigned_abs())?;
    let mut denominator = 1_u128;
    if scale >= 0 {
        numerator = numerator.checked_mul(power_five)?;
    } else {
        denominator = power_five;
    }
    if power_two < 0 {
        let shift = power_two.unsigned_abs();
        if shift >= 128 || denominator > (u128::MAX >> shift) {
            return None;
        }
        denominator <<= shift;
    } else {
        let shift = power_two as u32;
        if shift >= 128 || numerator > (u128::MAX >> shift) {
            return None;
        }
        numerator <<= shift;
    }
    let remainder = numerator % denominator;
    Some(numerator / denominator + u128::from(remainder >= denominator - remainder))
}

fn append_hexadecimal(value: f64, precision: Option<usize>, text: &mut String) -> Option<usize> {
    let precision = precision.map(|digits| digits.max(1));
    if precision.is_some_and(|digits| digits > 256) {
        return None;
    }
    let mut bits = value.to_bits();
    let mut scaled_exponent = 0;
    if let Some(digits) = precision.filter(|&digits| digits < 13 && value != 0.0) {
        if value.is_subnormal() {
            scaled_exponent = 54;
            bits = (value * (1_u64 << 54) as f64).to_bits();
        }
        // One hex digit retains four bits. Round the discarded bits to nearest, ties
        // to even; incrementing the retained bits can carry through to the exponent.
        let step = 1_u64 << (52 - 4 * digits);
        let discarded = bits % step;
        bits -= discarded;
        if discarded > step / 2 || discarded == step / 2 && bits & step != 0 {
            bits += step;
        }
    }
    let encoded_exponent = (bits >> 52) as i32;
    let mantissa = bits & ((1_u64 << 52) - 1);
    let exponent = match encoded_exponent {
        0 if mantissa == 0 => 0,
        0 => -1022,
        _ => encoded_exponent - 1023 - scaled_exponent,
    };
    text.push_str(if encoded_exponent == 0 {
        "0x0."
    } else {
        "0x1."
    });
    let start = text.len();
    write!(text, "{mantissa:013x}").ok()?;
    let significant = text[start..].trim_end_matches('0').len().max(1);
    text.truncate(start + significant);
    let zeros = precision.map_or(0, |digits| digits.saturating_sub(significant));
    text.extend(std::iter::repeat_n('0', zeros));
    write!(text, "p{exponent}").ok()?;
    Some(zeros)
}

fn utf16_prefix(value: &str, limit: usize) -> Option<usize> {
    if value.is_ascii() {
        return Some(value.len().min(limit));
    }
    let mut remaining = limit;
    for (offset, character) in value.char_indices() {
        if remaining == 0 {
            return Some(offset);
        }
        // Java can split a surrogate pair. The generated path retains that UTF-16 value.
        remaining = remaining.checked_sub(character.len_utf16())?;
    }
    Some(value.len())
}

fn append_decimal_text(value: i128, scale: i8, text: &mut String) -> Option<()> {
    if !(0..=38).contains(&scale) {
        return None;
    }
    let scale = scale as usize;
    if value < 0 {
        text.push('-');
    }
    let mut buffer = itoa::Buffer::new();
    let digits = buffer.format(value.unsigned_abs());
    if scale == 0 {
        text.push_str(digits);
    } else if digits.len() <= scale {
        text.push_str("0.");
        text.extend(std::iter::repeat_n('0', scale - digits.len()));
        text.push_str(digits);
    } else {
        let (integer, fraction) = digits.split_at(digits.len() - scale);
        text.push_str(integer);
        text.push('.');
        text.push_str(fraction);
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int16Array, Int32Array, Int64Array, Int8Array};

    #[test]
    fn equal_and_varying_formats_preserve_decimal_nulls_and_batch_rejection() {
        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(12000), None, Some(-1), Some(0)])
                .with_precision_and_scale(20, 3)
                .unwrap(),
        );
        let original = values.to_data();
        for offset in 0..=values.len() {
            let rows = values.len() - offset;
            let formats: ArrayRef = Arc::new(StringArray::from(vec!["%s/%1$s"; rows]));
            let output = evaluate(&[formats, values.slice(offset, rows)]).unwrap();
            let expected = StringArray::from(vec![
                "12.000/12.000",
                "null/null",
                "-0.001/-0.001",
                "0.000/0.000",
            ]);
            assert_eq!(output.to_data(), expected.slice(offset, rows).to_data());
        }
        let formats: ArrayRef = Arc::new(StringArray::from(vec![
            Some("%s"),
            None,
            Some("%s/%1$s"),
            Some("%s"),
        ]));
        let output = evaluate(&[formats, values.clone()]).unwrap();
        assert_eq!(
            output.to_data(),
            StringArray::from(vec![
                Some("12.000"),
                None,
                Some("-0.001/-0.001"),
                Some("0.000")
            ])
            .to_data()
        );
        let invalid: ArrayRef = Arc::new(StringArray::from(vec!["%q"; values.len()]));
        assert!(evaluate(&[invalid, values.clone()]).is_none());
        let booleans: ArrayRef = Arc::new(BooleanArray::from(vec![true; values.len()]));
        let formats: ArrayRef = Arc::new(StringArray::from(vec!["%b"; values.len()]));
        assert_eq!(
            evaluate(&[formats, booleans]).unwrap().to_data(),
            StringArray::from(vec!["true"; values.len()]).to_data(),
        );
        assert_eq!(values.to_data(), original);
    }

    #[test]
    fn boolean_integer_format_uses_object_nullness_not_numeric_truth() {
        for input in [
            Arc::new(Int8Array::from(vec![
                Some(i8::MIN),
                Some(0),
                Some(i8::MAX),
                None,
            ])) as ArrayRef,
            Arc::new(Int16Array::from(vec![
                Some(i16::MIN),
                Some(0),
                Some(i16::MAX),
                None,
            ])),
            Arc::new(Int32Array::from(vec![
                Some(i32::MIN),
                Some(0),
                Some(i32::MAX),
                None,
            ])),
            Arc::new(Int64Array::from(vec![
                Some(i64::MIN),
                Some(0),
                Some(i64::MAX),
                None,
            ])),
        ] {
            let original = input.to_data();
            for offset in 0..=input.len() {
                let len = input.len() - offset;
                let output = primitive_literal::<false>(
                    "%b/%1$B/%1$.2b/%1$8.1B",
                    &[input.slice(offset, len)],
                    len,
                )
                .unwrap();
                let expected = StringArray::from(vec![
                    "true/TRUE/tr/       T",
                    "true/TRUE/tr/       T",
                    "true/TRUE/tr/       T",
                    "false/FALSE/fa/       F",
                ]);
                assert_eq!(output.to_data(), expected.slice(offset, len).to_data());
            }
            assert_eq!(input.to_data(), original);
            for pattern in ["%+b", "%0b", "%#B"] {
                assert!(format(pattern, &[input.clone()], 0).is_none());
            }
        }
    }

    #[test]
    fn java_indexing_sign_padding_twos_complement_and_nulls() {
        let args = [
            Arc::new(Int64Array::from(vec![-42])) as ArrayRef,
            Arc::new(Int32Array::from(vec![-1])) as ArrayRef,
        ];
        assert_eq!(
            format("%1$+08d|%2$x|%<X|%1$d|%%", &args, 0).as_deref(),
            Some("-0000042|ffffffff|FFFFFFFF|-42|%")
        );
        assert_eq!(format("%d %d", &args, 0).as_deref(), Some("-42 -1"));
        assert!(format("%q", &args, 0).is_none());
        assert!(format("%9$s", &args, 0).is_none());
        assert!(format("%.2f", &args, 0).is_none());
    }

    #[test]
    fn integer_prefixes_parentheses_and_percent_padding() {
        let args = [Arc::new(Int32Array::from(vec![Some(-5), Some(0), None])) as ArrayRef];
        let pattern = "%3%|%1$(08d|%1$#012X|%1$#-4o|%-3%";
        for (row, expected) in [
            "  %|(000005)|0X00FFFFFFFB|037777777773|%  ",
            "  %|00000000|0X0000000000|00  |%  ",
            "  %|    null|        NULL|null|%  ",
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(format(pattern, &args, row).as_deref(), Some(expected));
        }
        let long = [Arc::new(Int64Array::from(vec![i64::MIN])) as ArrayRef];
        assert_eq!(
            format("%(d", &long, 0).as_deref(),
            Some("(9223372036854775808)")
        );
        for invalid in ["%#d", "%(x", "%+3%", "%<%", "%.1%"] {
            assert!(format(invalid, &args, 0).is_none());
        }
        assert_eq!(
            format("%n%1$n", &args, 0).unwrap(),
            worker_line_separator().repeat(2),
        );
    }

    #[test]
    fn checked_floating_formats_preserve_jdk_special_values_and_bits() {
        let args = [Arc::new(Float64Array::from(vec![
            -0.0,
            -12.0,
            f64::from_bits(1),
            f64::NEG_INFINITY,
            f64::from_bits(0xfff8_1234_5678_0000),
        ])) as ArrayRef];
        assert_eq!(format("%a", &args, 0).as_deref(), Some("-0x0.0p0"));
        assert_eq!(
            format("%(012.2f", &args, 1).as_deref(),
            Some("(0000012.00)")
        );
        assert_eq!(
            format("%.14A", &args, 2).as_deref(),
            Some("0X0.00000000000010P-1022")
        );
        assert_eq!(
            format("%(012.2f", &args, 3).as_deref(),
            Some("  (Infinity)")
        );
        assert_eq!(format("%h/%<f", &args, 4).as_deref(), Some("7ff80000/NaN"));
        assert_eq!(format("%.2a", &args, 1).as_deref(), Some("-0x1.80p3"));
        assert_eq!(format("%.2a", &args, 2).as_deref(), Some("0x1.00p-1074"));
        assert_eq!(
            format("%020a", &args, 1).as_deref(),
            Some("-0x0000000000001.8p3")
        );
        let largest = [Arc::new(Float64Array::from(vec![f64::MAX])) as ArrayRef];
        assert_eq!(format("%.0a", &largest, 0).as_deref(), Some("0x1.0p1024"));
        assert_eq!(format("%f", &args, 2).as_deref(), Some("0.000000"));
    }

    #[test]
    fn decimal_floating_formats_certify_rounding_grouping_and_general_exponents() {
        let args = [Arc::new(Float64Array::from(vec![
            -1234.567,
            0.0000123456,
            999.999,
            0.0,
            1.005,
        ])) as ArrayRef];
        let pattern = "%(,012.2f/%1$.2E/%1$,.4g";
        for (row, expected) in [
            "(001,234.57)/-1.23E+03/-1,235",
            "000000000.00/1.23E-05/1.235e-05",
            "00001,000.00/1.00E+03/1,000",
            "000000000.00/0.00E+00/0.000",
        ]
        .iter()
        .enumerate()
        {
            assert_eq!(format(pattern, &args, row).as_deref(), Some(*expected));
        }
        assert!(format("%.2f", &args, 4).is_none());
        assert!(format("%,e", &args, 0).is_none());
    }

    #[test]
    fn dynamic_unicode_formats_observe_utf16_width_and_precision() {
        let args = [
            Arc::new(StringArray::from(vec!["é😀o"])) as ArrayRef,
            Arc::new(Int32Array::from(vec![0x1f600])),
            Arc::new(BooleanArray::from(vec![false])),
        ];
        assert_eq!(
            format("中%1$5.3s/%2$3c/%3$b/%3$H", &args, 0).as_deref(),
            Some("中  é😀/ 😀/false/4D5")
        );
        assert!(format("%.2s", &args, 0).is_none());
        assert!(format("%S", &args, 0).is_none());
        assert!(format("%2$C", &args, 0).is_none());
    }

    #[test]
    fn decimal_string_preserves_plain_notation_and_scale() {
        let decimal_text = |value, scale| {
            let mut text = String::new();
            append_decimal_text(value, scale, &mut text).map(|()| text)
        };
        assert_eq!(decimal_text(12345, 3).as_deref(), Some("12.345"));
        assert_eq!(decimal_text(-1, 3).as_deref(), Some("-0.001"));
        assert_eq!(decimal_text(12345000, 6).as_deref(), Some("12.345000"));
        assert_eq!(decimal_text(10, 8).as_deref(), Some("0.00000010"));
        assert_eq!(decimal_text(0, 7).as_deref(), Some("0.0000000"));
        assert_eq!(decimal_text(1, 0).as_deref(), Some("1"));
        for scale in 1..=38 {
            let zeros = "0".repeat(scale as usize);
            let prefix = "0".repeat(scale as usize - 1);
            assert_eq!(decimal_text(0, scale), Some(format!("0.{zeros}")));
            assert_eq!(decimal_text(1, scale), Some(format!("0.{prefix}1")));
            assert_eq!(decimal_text(-1, scale), Some(format!("-0.{prefix}1")));
        }
        assert!(decimal_text(1, -1).is_none());
        assert!(decimal_text(1, 39).is_none());
    }

    #[test]
    fn high_scale_decimal_certificates_preserve_slices_formats_and_rejection() {
        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(99), Some(1), Some(0), Some(-1), None])
                .with_precision_and_scale(19, 19)
                .unwrap()
                .slice(1, 4),
        );
        let text = [
            "0.0000000000000000001",
            "0.0000000000000000000",
            "-0.0000000000000000001",
            "null",
        ];
        let args = [values.clone()];
        for (row, expected) in text.iter().enumerate() {
            assert_eq!(format("%s", &args, row).as_deref(), Some(*expected));
            assert_eq!(
                format("%S", &args, row),
                Some(expected.to_ascii_uppercase())
            );
            assert_eq!(
                format("%1$24.4s", &args, row),
                Some(format!("{:>24}", &expected[..4]))
            );
            assert_eq!(format("%.0s", &args, row).as_deref(), Some(""));
        }
        for offset in 0..=4 {
            let formats: ArrayRef = Arc::new(StringArray::from(vec!["%s"; 4 - offset]));
            let output = evaluate(&[formats, values.slice(offset, 4 - offset)]).unwrap();
            assert_eq!(
                output.to_data(),
                StringArray::from(text[offset..].to_vec()).to_data()
            );
        }
        let formats: ArrayRef = Arc::new(StringArray::from(vec![
            Some("%.4s"),
            None,
            Some("%S"),
            Some("%s"),
        ]));
        assert_eq!(
            evaluate(&[formats, values.clone()]).unwrap().to_data(),
            StringArray::from(vec![Some("0.00"), None, Some(text[2]), Some("null")]).to_data()
        );
        for pattern in ["%f", "%d", "%x"] {
            let formats: ArrayRef = Arc::new(StringArray::from(vec![pattern; 4]));
            assert!(evaluate(&[formats, values.clone()]).is_none());
        }
    }

    #[test]
    fn uppercase_character_also_uppercases_the_null_literal() {
        let args = [Arc::new(Int32Array::from(vec![Some(97), None])) as ArrayRef];
        assert_eq!(format("%C", &args, 0).as_deref(), Some("A"));
        assert_eq!(format("%C", &args, 1).as_deref(), Some("NULL"));
        assert!(format("%.2147483648s", &args, 0).is_none());
        let longs = [Arc::new(Int64Array::from(vec![97])) as ArrayRef];
        assert!(format("%c", &longs, 0).is_none());
    }
}
