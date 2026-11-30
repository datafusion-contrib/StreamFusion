use std::sync::Arc;

use arrow::array::{Array, ArrayRef, NullBufferBuilder, StringArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::DataType;
use datafusion::common::{
    cast::{as_boolean_array, as_string_array},
    exec_datafusion_err, Result,
};
use datafusion::logical_expr::{function::Hint, ScalarUDF};

pub(crate) fn function(concat_args: usize) -> ScalarUDF {
    let types = std::iter::once(DataType::Boolean)
        .chain(std::iter::repeat_n(DataType::Utf8, concat_args + 1))
        .collect();
    super::udf_with_hints(
        "flink_case_concat",
        types,
        DataType::Utf8,
        evaluate,
        vec![Hint::AcceptsSingular; concat_args + 2],
    )
}

fn evaluate(args: &[ArrayRef]) -> Result<ArrayRef> {
    let plain = as_string_array(&args[1])?;
    let rows = plain.len();
    let predicate = as_boolean_array(&args[0])?;
    let use_plain = |row| {
        let index = if predicate.len() == 1 { 0 } else { row };
        predicate.is_valid(index) && predicate.value(index)
    };
    if rows == 0 || (predicate.len() == 1 && use_plain(0)) || predicate.true_count() == rows {
        return Ok(Arc::clone(&args[1]));
    }

    let concat = args[2..]
        .iter()
        .map(|arg| as_string_array(arg))
        .collect::<Result<Vec<_>>>()?;
    let nulls = concat.iter().fold(None, |mask, arg| {
        if arg.len() == 1 && rows != 1 {
            // The only singular arguments in a multirow batch are non-null literals.
            mask
        } else {
            NullBuffer::union(mask.as_ref(), arg.nulls())
        }
    });
    let plain_offsets = plain.value_offsets();
    let capacity = (plain_offsets[rows] - plain_offsets[0]) as usize;
    let mut values = Vec::with_capacity(capacity);
    let mut offsets = Vec::with_capacity(rows + 1);
    let mut validity = NullBufferBuilder::new(rows);
    offsets.push(0);
    for row in 0..rows {
        if use_plain(row) {
            let valid = plain.is_valid(row);
            validity.append(valid);
            if valid {
                values.extend_from_slice(plain.value(row).as_bytes());
            }
        } else if nulls.as_ref().is_none_or(|mask| mask.is_valid(row)) {
            validity.append_non_null();
            for arg in &concat {
                let index = if arg.len() == 1 { 0 } else { row };
                values.extend_from_slice(arg.value(index).as_bytes());
            }
        } else {
            validity.append_null();
        }
        offsets.push(
            i32::try_from(values.len())
                .map_err(|_| exec_datafusion_err!("CASE output exceeds the UTF-8 offset limit"))?,
        );
    }
    // SAFETY: each row is built from whole UTF-8 strings. The offsets start at zero, stay
    // within i32, and end at values.len(). Validity has one bit per row.
    let result = unsafe {
        StringArray::new_unchecked(
            OffsetBuffer::new(offsets.into()),
            values.into(),
            validity.finish(),
        )
    };
    Ok(Arc::new(result))
}
