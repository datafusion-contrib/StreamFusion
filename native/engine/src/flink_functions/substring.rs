use arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use arrow::datatypes::DataType;
use datafusion::common::{
    cast::{as_int32_array, as_string_array},
    exec_err, Result,
};
use datafusion::logical_expr::{function::Hint, ScalarUDF};
use std::sync::Arc;

pub(crate) fn function(arity: usize) -> ScalarUDF {
    let mut types = vec![DataType::Int32; arity];
    if let Some(first) = types.first_mut() {
        *first = DataType::Utf8;
    }
    super::udf_with_hints(
        "flink_substring",
        types,
        DataType::Utf8,
        substring,
        vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
    )
}

fn substring(args: &[ArrayRef]) -> Result<ArrayRef> {
    if !(2..=3).contains(&args.len()) {
        return exec_err!("SUBSTRING expects two or three arguments");
    }
    let input = as_string_array(&args[0])?;
    let start = as_int32_array(&args[1])?;
    let length = args.get(2).map(|array| as_int32_array(array)).transpose()?;
    let offsets = input.value_offsets();
    let source_bytes = (offsets[input.len()] - offsets[0]) as usize;
    if start.len() == 1 && length.is_none_or(|length| length.len() == 1) {
        let start = start.iter().next().flatten();
        let length = match length {
            Some(length) => length.iter().next().flatten(),
            None => Some(i32::MAX),
        };
        let Some((start, length)) = start.zip(length).filter(|&(_, length)| length >= 0) else {
            return Ok(Arc::new(StringArray::new_null(input.len())));
        };
        let max_bytes = input
            .len()
            .saturating_mul(length as usize)
            .saturating_mul(4);
        let mut output = StringBuilder::with_capacity(input.len(), source_bytes.min(max_bytes));
        for value in input {
            output.append_option(value.and_then(|value| slice(value, start, length)));
        }
        return Ok(Arc::new(output.finish()));
    }

    let mut output = StringBuilder::with_capacity(input.len(), source_bytes);
    for row in 0..input.len() {
        let start_row = if start.len() == 1 { 0 } else { row };
        let length_row = if length.is_some_and(|len| len.len() == 1) {
            0
        } else {
            row
        };
        if input.is_null(row)
            || start.is_null(start_row)
            || length.is_some_and(|len| len.is_null(length_row))
        {
            output.append_null();
            continue;
        }
        match slice(
            input.value(row),
            start.value(start_row),
            length.map_or(i32::MAX, |len| len.value(length_row)),
        ) {
            Some(value) => output.append_value(value),
            None => output.append_null(),
        }
    }
    Ok(Arc::new(output.finish()))
}

fn slice(value: &str, start: i32, length: i32) -> Option<&str> {
    if length < 0 {
        return None;
    }
    let ascii_check_end = if start >= 0 {
        ((start.saturating_sub(1).max(0) as usize).saturating_add(length as usize)).min(value.len())
    } else {
        value.len()
    };
    if value.as_bytes()[..ascii_check_end].is_ascii() {
        let begin = if start < 0 {
            value.len() as i64 + i64::from(start)
        } else {
            (i64::from(start) - 1).max(0)
        };
        if begin < 0 || begin as usize >= value.len() {
            return Some("");
        }
        let end = (begin as usize + length as usize).min(value.len());
        return Some(&value[begin as usize..end]);
    }
    let begin = if start < 0 {
        let Some(begin) = reverse_offset(value, start.unsigned_abs() as usize) else {
            return Some("");
        };
        begin
    } else {
        value
            .char_indices()
            .nth(start.saturating_sub(1).max(0) as usize)
            .map_or(value.len(), |(index, _)| index)
    };
    Some(prefix(&value[begin..], length as usize))
}

pub(super) fn reverse_offset(value: &str, count: usize) -> Option<usize> {
    if count == 0 {
        return Some(value.len());
    }
    value
        .char_indices()
        .rev()
        .nth(count - 1)
        .map(|(index, _)| index)
}

pub(super) fn prefix(value: &str, count: usize) -> &str {
    let end = value
        .char_indices()
        .nth(count)
        .map_or(value.len(), |(index, _)| index);
    &value[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;

    #[test]
    fn substring_handles_flink_start_and_length_bounds() {
        assert_eq!(slice("a\u{1f600}b", -2, 1), Some("\u{1f600}"));
        assert_eq!(slice("abc", -4, 5), Some(""));
        assert_eq!(slice("abc", 0, 2), Some("ab"));
        assert_eq!(slice("abc", i32::MIN, i32::MAX), Some(""));
        assert_eq!(slice("abc", i32::MAX, i32::MAX), Some(""));
        assert_eq!(slice("", 0, -1), None);
        assert_eq!(slice("h界", 1, 1), Some("h"));
        assert_eq!(slice("h界", 2, 1), Some("界"));
        assert_eq!(slice("h界", 3, 0), Some(""));
        assert!(substring(&[]).is_err());
    }

    #[test]
    fn substring_matches_literal_and_per_row_bounds() {
        let input: ArrayRef = Arc::new(
            StringArray::from(vec![Some("skip"), Some("a😀b"), Some("abc"), None]).slice(1, 3),
        );
        let starts: ArrayRef = Arc::new(Int32Array::from(vec![2, 2, 2]));
        let start: ArrayRef = Arc::new(Int32Array::from(vec![2]));
        let lengths: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 1]));
        let length: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let expected = StringArray::from(vec![Some("😀"), Some("b"), None]);
        for (start, length) in [
            (start.clone(), length.clone()),
            (starts.clone(), length),
            (start, lengths.clone()),
            (starts, lengths),
        ] {
            let result = substring(&[input.clone(), start, length]).unwrap();
            assert_eq!(result.as_ref(), &expected);
        }
    }
}
