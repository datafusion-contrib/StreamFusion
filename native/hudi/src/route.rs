// Licensed under the Apache License, Version 2.0.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Int32Array, Int8Array, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use hudi_core::config::HudiConfigs;
use serde::Deserialize;

use crate::Result;

pub(crate) const PARTITION: &str = "$hudi_partition$";
pub(crate) const BUCKET: &str = "$hudi_bucket$";
const KEY: &str = "_hoodie_record_key";
const DELETE: &str = "_hoodie_is_deleted";
const KIND: &str = "$row_kind$";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RouteRequest {
    options: HashMap<String, String>,
    index_keys: Vec<String>,
    buckets: u32,
    channels: u32,
    input_channel: u32,
    append: bool,
    delete_operation: bool,
    group_bytes: Option<usize>,
}

pub(crate) fn group(
    batch: RecordBatch,
    request: RouteRequest,
) -> Result<std::vec::IntoIter<(i32, RecordBatch)>> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new().into_iter());
    }
    let configs = HudiConfigs::new(request.options);
    let record_keys = hudi_core::keygen::record_key_column(&configs, &batch)?;
    let partitions = hudi_core::keygen::partition_path_column(&configs, &batch)?;
    let kinds = batch
        .column_by_name(KIND)
        .map(|array| {
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or("Invalid Hudi row kind")
        })
        .transpose()?;
    let mut selected = BTreeMap::<(String, u32), Vec<u32>>::new();
    let mut deletes = Vec::with_capacity(batch.num_rows());
    for index in 0..batch.num_rows() {
        let key = record_keys.value(index);
        let kind = if let Some(kinds) = kinds {
            if kinds.is_null(index) {
                return Err("Null Hudi row kind".into());
            }
            kinds.value(index)
        } else {
            0
        };
        if !(0..=3).contains(&kind) || request.append && kind != 0 {
            return Err(format!("Invalid Hudi row kind {kind}").into());
        }
        let bucket = if request.buckets == 0 {
            0
        } else {
            bucket_id(key, &request.index_keys, request.buckets)
        };
        selected
            .entry((partitions.value(index).to_owned(), bucket))
            .or_default()
            .push(index.try_into()?);
        deletes.push(request.delete_operation || kind == 1 || kind == 3);
    }

    let mut fields = batch.schema().fields().to_vec();
    let mut columns = batch.columns().to_vec();
    if let Some(index) = fields.iter().position(|field| field.name() == KIND) {
        fields.remove(index);
        columns.remove(index);
    }
    fields.push(Arc::new(Field::new(KEY, DataType::Utf8, false)));
    columns.push(Arc::new(record_keys));
    fields.push(Arc::new(Field::new(DELETE, DataType::Boolean, false)));
    columns.push(Arc::new(BooleanArray::from(deletes)));
    fields.push(Arc::new(Field::new(PARTITION, DataType::Utf8, false)));
    fields.push(Arc::new(Field::new(BUCKET, DataType::Int32, false)));
    let schema = Arc::new(Schema::new(fields));

    let max_group_rows = request.group_bytes.map_or(usize::MAX, |limit| {
        let bytes_per_row = batch
            .get_array_memory_size()
            .div_ceil(batch.num_rows())
            .max(1);
        (limit / bytes_per_row).max(1)
    });
    let mut groups = Vec::with_capacity(selected.len());
    for ((partition, bucket), indexes) in selected {
        let base = (java_hash(&partition) & 0x7fff_ffff) as u64 % u64::from(request.channels);
        let channel = if request.buckets == 0 {
            if partition.is_empty() {
                u64::from(request.input_channel % request.channels)
            } else {
                base
            }
        } else {
            (base * u64::from(request.buckets) + u64::from(bucket)) % u64::from(request.channels)
        };
        for indexes in indexes.chunks(max_group_rows) {
            let rows = indexes.len();
            let mut data = if rows == batch.num_rows() {
                columns.clone()
            } else {
                let indexes = UInt32Array::from(indexes.to_vec());
                columns
                    .iter()
                    .map(|array| arrow::compute::take(array, &indexes, None))
                    .collect::<std::result::Result<Vec<_>, _>>()?
            };
            data.push(Arc::new(StringArray::from_iter_values(
                std::iter::repeat_n(partition.as_str(), rows),
            )));
            data.push(Arc::new(Int32Array::from_value(bucket as i32, rows)));
            groups.push((channel as i32, RecordBatch::try_new(schema.clone(), data)?));
        }
    }
    Ok(groups.into_iter())
}

// Hoodie SIMPLE bucket index hashes Java's ordered list of selected key components.
fn bucket_id(key: &str, index_keys: &[String], count: u32) -> u32 {
    if !key.contains(',') || !key.contains(':') {
        return (31_i32.wrapping_add(java_hash(key)) & 0x7fff_ffff) as u32 % count;
    }
    let mut values = Vec::new();
    let mut remaining = key;
    while let Some((field, rest)) = remaining.split_once(':') {
        let mut colons = rest.match_indices(':');
        let delimiter = colons.find_map(|(index, _)| rest[..index].rfind(','));
        let value = delimiter.map_or(rest, |index| &rest[..index]);
        if index_keys.is_empty() || index_keys.iter().any(|name| name == field) {
            values.push(value);
        }
        match delimiter {
            Some(index) => remaining = &rest[index + 1..],
            None => break,
        }
    }
    if values.is_empty() {
        values.push(key);
    }
    let hash = values.into_iter().fold(1_i32, |hash, value| {
        let value = match value {
            "__null__" | "__empty__" => 0,
            _ => java_hash(value),
        };
        hash.wrapping_mul(31).wrapping_add(value)
    });
    (hash & 0x7fff_ffff) as u32 % count
}

fn java_hash(text: &str) -> i32 {
    text.encode_utf16().fold(0_i32, |hash, code| {
        hash.wrapping_mul(31).wrapping_add(i32::from(code))
    })
}

pub(crate) fn payload(mut batch: RecordBatch) -> RecordBatch {
    for name in [BUCKET, PARTITION] {
        if let Ok(index) = batch.schema().index_of(name) {
            batch.remove_column(index);
        }
    }
    batch
}

pub(crate) fn insert_rows(batch: RecordBatch) -> hudi_core::error::Result<RecordBatch> {
    let Some(deletes) = batch.column_by_name(DELETE) else {
        return Ok(batch);
    };
    let deletes = deletes
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("the Hudi router supplies a Boolean delete column");
    if deletes.true_count() == 0 {
        return Ok(batch);
    }
    let keep = arrow::compute::not(deletes)?;
    Ok(arrow::compute::filter_record_batch(&batch, &keep)?)
}
