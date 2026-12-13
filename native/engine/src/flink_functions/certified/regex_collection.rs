use super::patterns::{cached_regex, java_matches, single_regex_capture};
use super::{integer, text};
use crate::expression_protocol::certified_op;
use crate::group_agg::java_map_order::JavaMapOrder;
use arrow::array::{
    Array, ArrayRef, ListArray, ListBuilder, MapArray, StringArray, StructArray, UInt16Builder,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::DataType;
use std::collections::HashMap;
use std::sync::Arc;
use streamfusion_bridge::string_cache::JavaStringCacheColumn;

pub(super) fn evaluate(
    operation: i64,
    args: &[ArrayRef],
    caches: &[ArrayRef],
    target: &DataType,
) -> Option<ArrayRef> {
    let DataType::Struct(fields) = target else {
        return None;
    };
    let [field] = fields.as_ref() else {
        return None;
    };
    let args = ascii_inputs(args, caches)?;
    let result = match operation {
        certified_op::REGEXP_ARRAY_RESULT => extract_all(&args, field.data_type())?,
        certified_op::REGEXP_MAP_RESULT => str_to_map(&args, field.data_type())?,
        _ => return None,
    };
    Some(Arc::new(
        StructArray::try_new(fields.clone(), vec![result], None).ok()?,
    ))
}

fn ascii_inputs(args: &[ArrayRef], caches: &[ArrayRef]) -> Option<Vec<ArrayRef>> {
    args.iter()
        .enumerate()
        .map(|(index, arg)| {
            if let Some(record) = arg.as_any().downcast_ref::<StructArray>() {
                if crate::flink_functions::collection_string::represented_byte_type(arg.data_type())
                    != Some(&DataType::Utf8)
                {
                    return None;
                }
                let utf8 = record.column(0).as_any().downcast_ref::<StringArray>()?;
                let array = StringArray::new(
                    utf8.offsets().clone(),
                    utf8.values().clone(),
                    NullBuffer::union(record.nulls(), utf8.nulls()),
                );
                if !matches_ascii_cache(&array, Some(record.column(1))) {
                    return None;
                }
                return Some(Arc::new(array) as ArrayRef);
            }
            if let Some(utf8) = arg.as_any().downcast_ref::<StringArray>() {
                if !matches_ascii_cache(utf8, caches.get(index)) {
                    return None;
                }
            }
            Some(arg.clone())
        })
        .collect()
}

fn matches_ascii_cache(values: &StringArray, cache: Option<&ArrayRef>) -> bool {
    let cache = cache
        .filter(|array| array.data_type() != &DataType::Null)
        .map(JavaStringCacheColumn::new);
    values.iter().enumerate().all(|(row, value)| {
        value.is_none_or(|value| {
            value.is_ascii()
                && cache
                    .as_ref()
                    .and_then(|cache| cache.value(row))
                    .is_none_or(|units| super::ascii_cache_matches(value.as_bytes(), units))
        })
    })
}

fn extract_all(args: &[ArrayRef], target: &DataType) -> Option<ArrayRef> {
    let DataType::List(item) = target else {
        return None;
    };
    let mut offsets = Offsets::new(args[0].len());
    let mut cache = HashMap::new();
    let mut values = Vec::new();
    for row in 0..args[0].len() {
        let mut present = false;
        if args.iter().all(|arg| !arg.is_null(row)) {
            let source = text(&args[0], row)?;
            let index = if args.len() == 3 {
                integer(&args[2], row)?
            } else {
                1
            };
            if index >= 0 {
                let pattern = text(&args[1], row)?;
                if let Some((literal, groups)) = single_regex_capture(pattern) {
                    present = index <= groups;
                    if present {
                        values.extend(
                            memchr::memchr_iter(literal, source.as_bytes())
                                .map(|position| Some(&source[position..position + 1])),
                        );
                    }
                } else {
                    present = append_captures(&mut cache, pattern, source, index, &mut values)?;
                }
            }
        }
        offsets.finish_row(values.len(), present)?;
    }
    let (offsets, valid) = offsets.finish();
    let strings = strings(values, item.data_type())?;
    Some(Arc::new(
        ListArray::try_new(item.clone(), offsets, strings, Some(valid)).ok()?,
    ))
}

fn append_captures<'a>(
    cache: &mut HashMap<&'a str, regex::bytes::Regex>,
    pattern: &'a str,
    source: &'a str,
    index: i64,
    values: &mut Vec<Option<&'a str>>,
) -> Option<bool> {
    let regex = cached_regex(cache, pattern)?;
    if index >= regex.captures_len() as i64 {
        return Some(false);
    }
    let mut next = 0;
    while next <= source.len() {
        let Some(matches) = regex.captures_at(source.as_bytes(), next) else {
            break;
        };
        let whole = matches.get(0)?;
        next = whole.end() + usize::from(whole.is_empty());
        values.push(
            matches
                .get(index as usize)
                .map(|group| &source[group.start()..group.end()]),
        );
    }
    Some(true)
}

fn str_to_map(args: &[ArrayRef], target: &DataType) -> Option<ArrayRef> {
    let DataType::Map(item, ordered) = target else {
        return None;
    };
    let DataType::Struct(fields) = item.data_type() else {
        return None;
    };
    let mut offsets = Offsets::new(args[0].len());
    let mut cache = HashMap::new();
    let mut keys = Vec::new();
    let mut values = Vec::new();
    let mut parts = Vec::new();
    let mut pairs = HashMap::new();
    for row in 0..args[0].len() {
        let present = args.iter().all(|arg| !arg.is_null(row));
        if present {
            let source = text(&args[0], row)?;
            if !source.is_empty() {
                let (entry_pattern, value_pattern) = if args.len() == 3 {
                    (text(&args[1], row)?, text(&args[2], row)?)
                } else {
                    (",", "=")
                };
                cached_regex(&mut cache, entry_pattern)?;
                cached_regex(&mut cache, value_pattern)?;
                let mut start = 0;
                parts.clear();
                for matched in
                    java_matches(&cache[entry_pattern], source).filter(|matched| matched.end() != 0)
                {
                    parts.push(&source[start..matched.start()]);
                    start = matched.end();
                }
                parts.push(&source[start..]);
                while parts.last().is_some_and(|part| part.is_empty()) {
                    parts.pop();
                }
                // Match CollectionUtil.newHashMapWithExpectedSize. Cap the temporary
                // per-row table so an unusually large map remains on the released evaluator.
                let capacity = match parts.len() {
                    count @ 0..=2 => count + 1,
                    count @ 3..=8192 => (count * 4).div_ceil(3),
                    _ => return None,
                }
                .next_power_of_two();
                let mut order = JavaMapOrder::with_capacity(capacity);
                pairs.clear();
                for &entry in &parts {
                    let (key, value) = java_matches(&cache[value_pattern], entry)
                        .find(|delimiter| delimiter.end() != 0)
                        .map_or((entry, None), |delimiter| {
                            (&entry[..delimiter.start()], Some(&entry[delimiter.end()..]))
                        });
                    let hash = key.bytes().fold(0u32, |hash, byte| {
                        hash.wrapping_mul(31).wrapping_add(u32::from(byte))
                    });
                    order.insert(key, (hash ^ (hash >> 16)) as i32);
                    pairs.insert(key, value);
                }
                for key in order.iter() {
                    keys.push(Some(key));
                    values.push(pairs[&key]);
                }
            }
        }
        offsets.finish_row(keys.len(), present)?;
    }
    let (offsets, valid) = offsets.finish();
    let (key, value) = (
        strings(keys, fields[0].data_type())?,
        strings(values, fields[1].data_type())?,
    );
    let entries = StructArray::try_new(fields.clone(), vec![key, value], None).ok()?;
    Some(Arc::new(
        MapArray::try_new(item.clone(), offsets, entries, Some(valid), *ordered).ok()?,
    ))
}

fn strings(values: Vec<Option<&str>>, target: &DataType) -> Option<ArrayRef> {
    if target == &DataType::Utf8 {
        return Some(Arc::new(StringArray::from(values)));
    }
    if target != &crate::flink_functions::collection_string::represented_type() {
        return None;
    }
    let DataType::Struct(fields) = target else {
        return None;
    };
    let DataType::List(unit) = fields[1].data_type() else {
        return None;
    };
    let mut cache = ListBuilder::new(UInt16Builder::new()).with_field(unit.clone());
    for value in &values {
        if let Some(value) = value {
            for byte in value.bytes() {
                cache.values().append_value(u16::from(byte));
            }
        }
        cache.append(value.is_some());
    }
    crate::flink_functions::collection_string::represented_values(
        Arc::new(StringArray::from(values)),
        Some(cache.finish()),
    )
    .ok()
}

struct Offsets {
    offsets: Vec<i32>,
    valid: Vec<bool>,
}

impl Offsets {
    fn new(rows: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            offsets,
            valid: Vec::with_capacity(rows),
        }
    }

    fn finish_row(&mut self, end: usize, valid: bool) -> Option<()> {
        self.offsets.push(i32::try_from(end).ok()?);
        self.valid.push(valid);
        Some(())
    }

    fn finish(self) -> (OffsetBuffer<i32>, NullBuffer) {
        (
            OffsetBuffer::new(self.offsets.into()),
            NullBuffer::from(self.valid),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Fields};

    fn array(values: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(StringArray::from(values))
    }

    #[test]
    fn regex_array_constructs_represented_strings_and_nullable_groups() {
        let represented = crate::flink_functions::collection_string::represented_type();
        let list = DataType::List(Arc::new(Field::new("element", represented, true)));
        let row = DataType::Struct(Fields::from(vec![Field::new("groups", list, true)]));
        let result = evaluate(
            certified_op::REGEXP_ARRAY_RESULT,
            &[
                array(vec![Some("ab b"), Some("nonmatching"), None]),
                array(vec![Some("(a)?b"), Some("(Z)"), Some("(a)?b")]),
            ],
            &[],
            &row,
        )
        .unwrap();
        let record = result.as_any().downcast_ref::<StructArray>().unwrap();
        let list = record
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let entries = list.value(0);
        let entries = entries.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(text(entries.column(0), 0), Some("a"));
        assert!(entries.is_null(1));
        assert!(list.value(1).is_empty());
        assert!(list.is_null(2));
    }

    #[test]
    fn regex_map_constructs_last_values_in_java_hash_order() {
        let fields = Fields::from(vec![
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Utf8, true),
        ]);
        let map = DataType::Map(
            Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            false,
        );
        let row = DataType::Struct(Fields::from(vec![Field::new("pairs", map, true)]));
        let result = evaluate(
            certified_op::REGEXP_MAP_RESULT,
            &[array(vec![Some("BB=1,Aa=2,BB=3,missing"), Some(""), None])],
            &[],
            &row,
        )
        .unwrap();
        let record = result.as_any().downcast_ref::<StructArray>().unwrap();
        let map = record
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap();
        assert_eq!(map.value_offsets(), &[0, 3, 3, 3]);
        assert_eq!(
            map.keys().as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec!["BB", "Aa", "missing"]),
        );
        assert_eq!(
            map.values().as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec![Some("3"), Some("2"), None]),
        );
        assert!(map.is_null(2));
    }
}
