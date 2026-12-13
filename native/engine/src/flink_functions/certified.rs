//! Batch certificates for builtins with a retained released-Flink evaluator.
//! A failed certificate never returns a partial batch or guesses at Java behavior.

use crate::expression_protocol::certified_op;
use arrow::array::{Array, ArrayRef, BooleanArray, Int32Array, Int64Array, StringArray};
use arrow::datatypes::DataType;
use std::sync::Arc;
use streamfusion_bridge::string_cache::JavaStringCacheColumn;

mod charsets;
mod patterns;
mod printf;
pub(crate) mod trim;
mod url;

pub(super) fn integer_printf(pattern: &str, args: &[ArrayRef], rows: usize) -> Option<ArrayRef> {
    printf::primitive_literal::<false>(pattern, args, rows)
}

pub(super) fn boolean_printf(pattern: &str, args: &[ArrayRef], rows: usize) -> Option<ArrayRef> {
    printf::primitive_literal::<true>(pattern, args, rows)
}

pub(crate) fn evaluate(
    operation: i64,
    arrays: &[ArrayRef],
    caches: &[ArrayRef],
    target: &DataType,
) -> Option<ArrayRef> {
    if operation == certified_op::SHA2_RUNTIME {
        let [source, bits] = arrays else {
            return None;
        };
        return super::sha2_runtime::evaluate([source, bits]);
    }
    if operation == certified_op::SPLIT_INDEX_INTEGER {
        let [input, separator, index] = arrays else {
            return None;
        };
        return super::split_index::integer_separator([input, separator, index], caches);
    }
    if matches!(
        operation,
        certified_op::ROUND_INTEGER | certified_op::TRUNCATE_INTEGER
    ) {
        let [input, position] = arrays else {
            return None;
        };
        return super::integral_round::certified_array(
            input,
            position,
            operation == certified_op::TRUNCATE_INTEGER,
        )
        .ok();
    }
    if (certified_op::TRIM..=certified_op::RTRIM).contains(&operation) {
        return trim::evaluate(operation, arrays, caches, target);
    }
    if operation == certified_op::PRINTF {
        return utf16_cache_matches(arrays, caches)
            .then(|| printf::evaluate(arrays))
            .flatten();
    }
    if operation == certified_op::PARSE_URL
        || (certified_op::ENCODE_CHARSET..=certified_op::DECODE_CHARSET_LEGACY_BOM)
            .contains(&operation)
    {
        if !utf16_cache_matches(arrays, caches) {
            return None;
        }
        return match operation {
            certified_op::PARSE_URL => url::evaluate(arrays),
            certified_op::ENCODE_CHARSET => charsets::encode(arrays),
            _ => charsets::decode(arrays, operation == certified_op::DECODE_CHARSET_LEGACY_BOM),
        };
    }
    for (index, input) in arrays.iter().enumerate() {
        if let Some(strings) = input.as_any().downcast_ref::<StringArray>() {
            let cache = caches
                .get(index)
                .filter(|a| a.data_type() != &DataType::Null)
                .map(JavaStringCacheColumn::new);
            for (row, value) in strings.iter().enumerate() {
                let Some(value) = value else { continue };
                if !value.is_ascii() {
                    return None;
                }
                if let Some(units) = cache.as_ref().and_then(|cache| cache.value(row)) {
                    if !ascii_cache_matches(value.as_bytes(), units) {
                        return None;
                    }
                }
            }
        }
    }
    match operation {
        certified_op::REGEXP..=certified_op::SIMILAR => {
            patterns::evaluate(operation, arrays, target)
        }
        _ => None,
    }
}

fn utf16_cache_matches(arrays: &[ArrayRef], caches: &[ArrayRef]) -> bool {
    arrays.iter().zip(caches).all(|(input, cache)| {
        if cache.data_type() == &DataType::Null {
            return true;
        }
        let Some(strings) = input.as_any().downcast_ref::<StringArray>() else {
            return false;
        };
        let cache = JavaStringCacheColumn::new(cache);
        strings.iter().enumerate().all(|(row, value)| {
            let (Some(value), Some(units)) = (value, cache.value(row)) else {
                return true;
            };
            if value.is_ascii() {
                ascii_cache_matches(value.as_bytes(), units)
            } else {
                value.encode_utf16().eq(units.iter().copied())
            }
        })
    })
}

fn ascii_cache_matches(bytes: &[u8], units: &[u16]) -> bool {
    if bytes.len() != units.len() {
        return false;
    }
    let mut offset = 0;
    // Widen eight ASCII bytes together so LLVM can compare UTF-16 lanes in parallel.
    while offset + 8 <= bytes.len() {
        let b = &bytes[offset..offset + 8];
        let widened = [
            u16::from(b[0]),
            u16::from(b[1]),
            u16::from(b[2]),
            u16::from(b[3]),
            u16::from(b[4]),
            u16::from(b[5]),
            u16::from(b[6]),
            u16::from(b[7]),
        ];
        if units[offset..offset + 8] != widened {
            return false;
        }
        offset += 8;
    }
    units[offset..]
        .iter()
        .copied()
        .eq(bytes[offset..].iter().copied().map(u16::from))
}

fn text(array: &ArrayRef, row: usize) -> Option<&str> {
    let values = array.as_any().downcast_ref::<StringArray>()?;
    (!values.is_null(row)).then(|| values.value(row))
}

fn integer(array: &ArrayRef, row: usize) -> Option<i64> {
    if array.is_null(row) {
        return None;
    }
    macro_rules! primitive {
        ($ty:ty) => {
            array
                .as_any()
                .downcast_ref::<$ty>()
                .map(|a| i64::from(a.value(row)))
        };
    }
    match array.data_type() {
        DataType::Int64 => primitive!(Int64Array),
        DataType::Int32 => primitive!(Int32Array),
        DataType::Int16 => primitive!(arrow::array::Int16Array),
        DataType::Int8 => primitive!(arrow::array::Int8Array),
        _ => None,
    }
}

fn number_output(values: Vec<Option<i64>>, target: &DataType) -> Option<ArrayRef> {
    Some(match target {
        DataType::Int32 => Arc::new(Int32Array::from_iter(
            values.into_iter().map(|v| v.map(|v| v as i32)),
        )),
        DataType::Int64 => Arc::new(Int64Array::from(values)),
        DataType::Boolean => Arc::new(BooleanArray::from_iter(
            values.into_iter().map(|v| v.map(|v| v != 0)),
        )),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_rounding_certifies_only_positions_with_native_semantics() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(155),
            Some(155),
            None,
            Some(0),
            Some(0),
            Some(i64::MAX),
            Some(i64::MIN),
        ]));
        let safe: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(-1),
            None,
            Some(i32::MIN),
            Some(i32::MIN),
            Some(i32::MAX),
            Some(-1000),
            Some(1000),
        ]));
        for (operation, expected) in [
            (certified_op::ROUND_INTEGER, 160),
            (certified_op::TRUNCATE_INTEGER, 150),
        ] {
            let output = evaluate(
                operation,
                &[values.clone(), safe.clone()],
                &[],
                &DataType::Int64,
            )
            .unwrap();
            assert_eq!(
                output.as_any().downcast_ref::<Int64Array>().unwrap(),
                &Int64Array::from(vec![
                    Some(expected),
                    None,
                    None,
                    Some(0),
                    Some(0),
                    Some(0),
                    Some(i64::MIN),
                ]),
            );
            let extreme: ArrayRef = Arc::new(Int32Array::from(vec![Some(i32::MIN); 7]));
            assert!(
                evaluate(operation, &[values.clone(), extreme], &[], &DataType::Int64).is_none()
            );
        }
        let large: ArrayRef = Arc::new(Int32Array::from(vec![Some(i32::MAX); 7]));
        assert!(evaluate(
            certified_op::TRUNCATE_INTEGER,
            &[values, large],
            &[],
            &DataType::Int64,
        )
        .is_some());
    }

    #[test]
    fn original_java_utf16_must_agree_before_native_matching() {
        let args = [
            Arc::new(StringArray::from(vec!["?"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["."])) as ArrayRef,
        ];
        let cache = streamfusion_bridge::string_cache::string_cache_array([Some(&[0xd800][..])]);
        assert!(evaluate(1, &args, &[cache], &DataType::Boolean).is_none());
        assert!(evaluate(1, &args, &[], &DataType::Boolean).is_some());
    }

    #[test]
    fn dynamic_printf_preserves_observable_utf16() {
        let formats = Arc::new(StringArray::from(vec!["é[%5.2s]"])) as ArrayRef;
        let args = [formats.clone(), Arc::new(StringArray::from(vec!["😀"]))];
        let format_cache = streamfusion_bridge::string_cache::string_cache_array([Some(
            &[0xe9, 0x5b, 0x25, 0x35, 0x2e, 0x32, 0x73, 0x5d][..],
        )]);
        let valid = evaluate(
            certified_op::PRINTF,
            &args,
            &[format_cache],
            &DataType::Utf8,
        )
        .unwrap();
        assert_eq!(
            valid
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "é[   😀]"
        );
        let normalized = [formats, Arc::new(StringArray::from(vec!["?"])) as ArrayRef];
        let original = streamfusion_bridge::string_cache::string_cache_array([Some(&[0xd800][..])]);
        let no_cache = Arc::new(arrow::array::NullArray::new(1)) as ArrayRef;
        assert!(evaluate(
            certified_op::PRINTF,
            &normalized,
            &[no_cache, original],
            &DataType::Utf8
        )
        .is_none());
    }

    #[test]
    fn ascii_cache_comparison_checks_every_lane_tail_and_length() {
        for length in 0..65 {
            let bytes: Vec<_> = (0..length).map(|i| (i * 31 % 128) as u8).collect();
            let mut units: Vec<_> = bytes.iter().copied().map(u16::from).collect();
            assert!(ascii_cache_matches(&bytes, &units));
            for index in 0..length {
                units[index] ^= 0xd800;
                assert!(!ascii_cache_matches(&bytes, &units));
                units[index] ^= 0xd800;
            }
            units.push(0);
            assert!(!ascii_cache_matches(&bytes, &units));
        }
    }
}
