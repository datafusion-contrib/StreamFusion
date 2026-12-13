//! Character-to-DECIMAL conversions using Flink's two released parsers.

use arrow::array::{ArrayRef, Decimal128Array};
use arrow::datatypes::DataType;
use datafusion::common::cast::{
    as_binary_array, as_float32_array, as_float64_array, as_string_array,
};
use datafusion::common::{exec_err, DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;
use streamfusion_bridge::flink_text::{parse_flink_decimal, parse_java_big_decimal};
use streamfusion_bridge::FlinkException;

const COMPACT_DIGITS: u8 = 18;
const POWERS_OF_TEN: [i64; COMPACT_DIGITS as usize + 1] = {
    let mut powers = [1; COMPACT_DIGITS as usize + 1];
    let mut index = 1;
    while index < powers.len() {
        powers[index] = powers[index - 1] * 10;
        index += 1;
    }
    powers
};

pub(crate) fn function(precision: u8, scale: i8, null_on_error: bool, floating: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(TextDecimal {
        signature: Signature::any(1, Volatility::Immutable),
        precision,
        scale,
        null_on_error,
        floating,
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TextDecimal {
    signature: Signature,
    precision: u8,
    scale: i8,
    null_on_error: bool,
    floating: bool,
}

impl TextDecimal {
    fn convert(&self, bytes: Option<&[u8]>) -> Result<Option<i128>> {
        let Some(bytes) = bytes else { return Ok(None) };
        match parse(bytes, self.precision, self.scale) {
            Ok(value) => Ok(Some(value)),
            Err(_) if self.null_on_error => Ok(None),
            Err(problem) => Err(DataFusionError::External(Box::new(
                problem.to_exception(bytes),
            ))),
        }
    }
    fn convert_float(&self, value: f64, buffer: &mut Vec<u8>) -> Result<Option<i128>> {
        let text = match super::floating_text::decimal_spelling(value, buffer) {
            Ok(text) => text,
            Err(_) if self.null_on_error => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(parse_flink_decimal(text, self.precision, self.scale)
            .expect("finite Java double fits the BigDecimal parser"))
    }
}

impl ScalarUDFImpl for TextDecimal {
    fn name(&self) -> &str {
        if self.floating {
            "flink_float_decimal"
        } else {
            "flink_text_decimal"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let compatible = if self.floating {
            matches!(types, [DataType::Float32 | DataType::Float64])
        } else {
            matches!(types, [DataType::Utf8 | DataType::Binary])
        };
        if !compatible {
            return exec_err!("Native DECIMAL conversion received unexpected {types:?}");
        }
        Ok(DataType::Decimal128(self.precision, self.scale))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions::utils::make_scalar_function(
            |arrays| {
                let [input] = arrays else {
                    return exec_err!("Character-to-DECIMAL expects one character argument");
                };
                let output: Decimal128Array = if self.floating {
                    let target = DataType::Decimal128(self.precision, self.scale);
                    if let Some(exact) = super::numeric_cast::evaluate(arrays, &target) {
                        return Ok(exact);
                    }
                    let mut buffer = Vec::with_capacity(32);
                    match input.data_type() {
                        DataType::Float32 => as_float32_array(input)?
                            .iter()
                            .map(|value| {
                                value
                                    .map(|value| self.convert_float(f64::from(value), &mut buffer))
                                    .transpose()
                                    .map(Option::flatten)
                            })
                            .collect::<Result<_>>()?,
                        DataType::Float64 => as_float64_array(input)?
                            .iter()
                            .map(|value| {
                                value
                                    .map(|value| self.convert_float(value, &mut buffer))
                                    .transpose()
                                    .map(Option::flatten)
                            })
                            .collect::<Result<_>>()?,
                        other => {
                            return exec_err!("Floating DECIMAL conversion cannot use {other}")
                        }
                    }
                } else if input.data_type() == &DataType::Binary {
                    as_binary_array(input)?
                        .iter()
                        .map(|value| self.convert(value))
                        .collect::<Result<_>>()?
                } else {
                    as_string_array(input)?
                        .iter()
                        .map(|value| self.convert(value.map(str::as_bytes)))
                        .collect::<Result<_>>()?
                };
                Ok(
                    Arc::new(output.with_precision_and_scale(self.precision, self.scale)?)
                        as ArrayRef,
                )
            },
            vec![],
        )(&args.args)
    }
}

#[derive(Debug)]
enum ParseFailure {
    Overflow,
    NumberFormat,
    Scale,
    PowerIndex(usize),
}

impl ParseFailure {
    fn to_exception(self, bytes: &[u8]) -> FlinkException {
        match self {
            Self::Overflow => FlinkException::number_format(format!(
                "For input string: '{}'. Overflow.",
                String::from_utf8_lossy(bytes)
            )),
            Self::NumberFormat => FlinkException::number_format(format!(
                "Invalid decimal: '{}'",
                String::from_utf8_lossy(bytes)
            )),
            Self::Scale => FlinkException::arithmetic("BigDecimal scale overflow".into()),
            Self::PowerIndex(index) => {
                FlinkException::array_index_out_of_bounds(index, POWERS_OF_TEN.len())
            }
        }
    }
}

fn parse(bytes: &[u8], precision: u8, scale: i8) -> std::result::Result<i128, ParseFailure> {
    if precision <= COMPACT_DIGITS && bytes.len() <= COMPACT_DIGITS as usize {
        return compact(bytes, i32::from(precision), i32::from(scale)).map(i128::from);
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| ParseFailure::Overflow)?
        .trim_matches([' ', '\n', '\t']);
    match parse_flink_decimal(text, precision, scale) {
        Ok(value) => value.ok_or(ParseFailure::Overflow),
        Err(()) if parse_java_big_decimal(text).is_some() => Err(ParseFailure::Scale),
        Err(()) => Err(ParseFailure::NumberFormat),
    }
}

fn space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\n' | b'\t')
}

fn compact(bytes: &[u8], precision: i32, scale: i32) -> std::result::Result<i64, ParseFailure> {
    // Both released BinaryStringDataUtil versions count leading zeros in the precision
    // check, and the byte ending a digit run has already been consumed when they check
    // the remaining suffix. The BigDecimal branch follows neither of these rules.
    let mut input = bytes
        .iter()
        .copied()
        .skip_while(|byte| space(*byte))
        .peekable();
    let negative = match input.peek().ok_or(ParseFailure::Overflow)? {
        b'-' | b'+' => {
            let negative = input.next() == Some(b'-');
            input.peek().ok_or(ParseFailure::Overflow)?;
            negative
        }
        _ => false,
    };
    let mut significand = 0;
    let mut digits = 0;
    let mut point = None;
    let mut terminal = None;
    for byte in input.by_ref() {
        match byte {
            b'0'..=b'9' => {
                significand = significand * 10 + i64::from(byte - b'0');
                digits += 1;
            }
            b'.' if point.is_none() => point = Some(digits),
            b'.' => return Err(ParseFailure::Overflow),
            _ => {
                terminal = Some(byte);
                break;
            }
        }
    }
    let mut exponent = 0;
    if matches!(terminal, Some(b'e' | b'E')) && input.peek().is_some() {
        let negative_exponent = match input.peek() {
            Some(b'-' | b'+') => {
                let negative = input.next() == Some(b'-');
                input.peek().ok_or(ParseFailure::Overflow)?;
                negative
            }
            _ => false,
        };
        for byte in input.by_ref() {
            if !byte.is_ascii_digit() {
                break;
            }
            if exponent < 40 {
                exponent = exponent * 10 + i32::from(byte - b'0');
            }
        }
        if negative_exponent {
            exponent = -exponent;
        }
    }
    if !input.all(space) {
        return Err(ParseFailure::Overflow);
    }
    let change = exponent - (digits - point.unwrap_or(digits)) + scale;
    if digits + change > precision {
        return Err(ParseFailure::Overflow);
    }
    let significand = if negative { -significand } else { significand };
    let power = |index| {
        POWERS_OF_TEN
            .get(index)
            .copied()
            .ok_or(ParseFailure::PowerIndex(index))
    };
    if change >= 0 {
        Ok(significand * power(change as usize)?)
    } else {
        let dropped = (-change) as usize;
        let rounding = 5 * power(dropped - 1)?;
        let rounding = if negative { -rounding } else { rounding };
        Ok((significand + rounding) / power(dropped)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn released_compact_and_big_decimal_contracts_differ() {
        for (bytes, small, wide) in [
            (&b"1e"[..], Some(100), None),
            (b"x", Some(0), None),
            (b"1x", Some(100), None),
            (b"1xx", None, None),
            (b"1x ", Some(100), None),
            (b"1eX", Some(100), None),
            (b"1e+", None, None),
            (b"1e2Z", None, None),
            (b"1e-44", None, Some(0)),
            (b"\r", Some(0), None),
            (b".", Some(0), None),
            (b"+.", Some(0), None),
            (b"9.995", Some(1000), Some(1000)),
            (b"000.1", None, Some(10)),
            (b"0e9999", None, Some(0)),
            (b"1.20\r", Some(120), None),
            (b"1\t1", None, None),
            (b"1\n", Some(100), Some(100)),
            (b"1\0", Some(100), None),
            (b"\xff", Some(0), None),
            ("١.٥".as_bytes(), None, Some(150)),
            (b"9.5e1", None, Some(9500)),
        ] {
            assert_eq!(parse(bytes, 3, 2).ok(), small, "{bytes:?}");
            assert_eq!(parse(bytes, 38, 2).ok(), wide, "{bytes:?}");
        }
        assert_eq!(parse(b"0.0000000000000000005", 18, 18).ok(), Some(1));
        assert_eq!(
            parse(b"999999999999999999", 18, 0).ok(),
            Some(999999999999999999)
        );
    }
}
