use arrow::array::{ArrayRef, PrimitiveArray, StringBuilder};
use arrow::datatypes::{ArrowPrimitiveType, DataType, Float32Type, Float64Type};
use datafusion::common::{
    cast::{as_primitive_array, as_string_array},
    exec_err, DataFusionError, Result,
};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::fmt::Write;
use std::sync::Arc;
use streamfusion_bridge::flink_text::{parse_java_sql_float, trim_java, JavaFloat};
use streamfusion_bridge::jdk_double::{jdk_double_to_string, jdk_float_to_string};
use streamfusion_bridge::FlinkException;

pub(super) fn decimal_spelling(value: f64, buffer: &mut Vec<u8>) -> Result<&str> {
    if !value.is_finite() {
        return Err(nonfinite_decimal(value));
    }
    buffer.clear();
    jdk_double_to_string(value, buffer);
    Ok(std::str::from_utf8(buffer).expect("Java floating spelling is ASCII"))
}

pub(super) fn nonfinite_decimal(value: f64) -> DataFusionError {
    let initial = if value.is_nan() { 'N' } else { 'I' };
    DataFusionError::External(Box::new(FlinkException::number_format(format!(
        "Character {initial} is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark."
    ))))
}

pub(crate) fn parse(single: bool, null_on_error: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(FloatingText {
        signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        operation: Operation::Parse {
            single,
            null_on_error,
        },
    })
}

pub(crate) fn format(width: i32) -> ScalarUDF {
    ScalarUDF::new_from_impl(FloatingText {
        signature: Signature::uniform(
            1,
            vec![DataType::Float32, DataType::Float64],
            Volatility::Immutable,
        ),
        operation: Operation::Format(width),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
enum Operation {
    Parse { single: bool, null_on_error: bool },
    Format(i32),
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct FloatingText {
    signature: Signature,
    operation: Operation,
}

impl ScalarUDFImpl for FloatingText {
    fn name(&self) -> &str {
        match self.operation {
            Operation::Parse { .. } => "flink_parse_floating",
            Operation::Format(_) => "flink_format_floating",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.operation {
            Operation::Parse { single: true, .. } => DataType::Float32,
            Operation::Parse { single: false, .. } => DataType::Float64,
            Operation::Format(_) => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions::utils::make_scalar_function(
            |args| {
                let [input] = args else {
                    return exec_err!("Floating text CAST requires one argument");
                };
                match self.operation {
                    Operation::Parse {
                        single: true,
                        null_on_error,
                    } => parse_array::<Float32Type>(input, null_on_error),
                    Operation::Parse {
                        single: false,
                        null_on_error,
                    } => parse_array::<Float64Type>(input, null_on_error),
                    Operation::Format(width) => match input.data_type() {
                        DataType::Float32 => {
                            format_array::<Float32Type>(input, width, jdk_float_to_string)
                        }
                        DataType::Float64 => {
                            format_array::<Float64Type>(input, width, jdk_double_to_string)
                        }
                        other => exec_err!("Floating character CAST cannot use {other}"),
                    },
                }
            },
            vec![],
        )(&args.args)
    }
}

fn parse_array<T: ArrowPrimitiveType>(input: &ArrayRef, null_on_error: bool) -> Result<ArrayRef>
where
    T::Native: JavaFloat,
    PrimitiveArray<T>: FromIterator<Option<T::Native>>,
{
    let input = as_string_array(input)?;
    let output = input
        .iter()
        .map(|value| {
            let Some(value) = value else { return Ok(None) };
            let text = trim_java(value);
            match parse_java_sql_float::<T::Native>(text) {
                Some(value) => Ok(Some(value)),
                None if null_on_error => Ok(None),
                None => {
                    let message = if text.is_empty() {
                        "empty String".into()
                    } else {
                        format!("For input string: \"{text}\"")
                    };
                    Err(DataFusionError::External(Box::new(
                        FlinkException::number_format(message),
                    )))
                }
            }
        })
        .collect::<Result<PrimitiveArray<T>>>()?;
    Ok(Arc::new(output))
}

fn format_array<T: ArrowPrimitiveType>(
    input: &ArrayRef,
    width: i32,
    spell: fn(T::Native, &mut Vec<u8>),
) -> Result<ArrayRef> {
    let input = as_primitive_array::<T>(input)?;
    let limit = width.unsigned_abs() as usize;
    let pad = width < 0;
    let mut output = StringBuilder::with_capacity(input.len(), input.len().saturating_mul(19));
    let mut buffer = Vec::with_capacity(32);
    for value in input {
        let Some(value) = value else {
            output.append_null();
            continue;
        };
        buffer.clear();
        spell(value, &mut buffer);
        buffer.truncate(limit);
        let padding = if pad { limit - buffer.len() } else { 0 };
        super::check_string_capacity(
            output.values_slice().len(),
            buffer.len().saturating_add(padding),
        )?;
        if pad {
            buffer.resize(limit, b' ');
        }
        output
            .write_str(std::str::from_utf8(&buffer).expect("Java floating spelling is ASCII"))
            .expect("Arrow string writer");
        output.append_value("");
    }
    Ok(Arc::new(output.finish()))
}
