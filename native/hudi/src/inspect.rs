// Licensed under the Apache License, Version 2.0.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::FutureExt;

use arrow::datatypes::{DataType, Schema};
use hudi_core::file_group::log_file::log_block::{BlockMetadataKey, BlockType};
use hudi_core::file_group::reader::FileGroupReader;
use object_store::path::Path;
use object_store::ObjectStoreExt;
use parquet::arrow::async_reader::MetadataFetch;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaDataReader;
use serde::Deserialize;

use crate::input::JavaStorage;
use crate::Result;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inspection {
    base_uri: String,
    options: HashMap<String, String>,
    base_files: Vec<String>,
    logs: Vec<String>,
    require_commit_metadata: bool,
    merged: bool,
}

struct Footer<'a> {
    store: &'a JavaStorage,
    path: Path,
}

impl MetadataFetch for Footer<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            self.store
                .get_range(&self.path, range)
                .await
                .map_err(|error| ParquetError::External(Box::new(error)))
        }
        .boxed()
    }
}

pub(crate) async fn validate(
    request: Inspection,
    schema: &Schema,
    store: Arc<JavaStorage>,
) -> Result<()> {
    for file in request.base_files {
        let path = Path::from_url_path(&file)?;
        let size = store.head(&path).await?.size;
        let metadata = ParquetMetaDataReader::new()
            .with_prefetch_hint(Some(32 * 1024))
            .load_and_finish(
                Footer {
                    store: &store,
                    path,
                },
                size,
            )
            .await?;
        let file = metadata.file_metadata();
        let stored = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())?;
        validate_projection(&stored, schema, request.merged)?;
        if request.require_commit_metadata
            && !stored
                .field_with_name("_hoodie_commit_time")
                .is_ok_and(|field| {
                    matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
                })
        {
            return Err("Incremental Hudi base-file reads require stored commit strings".into());
        }
    }

    if request.logs.is_empty() {
        return Ok(());
    }
    let reader = FileGroupReader::builder(request.base_uri)
        .with_object_store(store)
        .with_resolved_options(request.options)
        .build()?;
    for log in request.logs {
        for block in reader.read_log_blocks(&log).await? {
            match block.block_type {
                BlockType::ParquetData => {
                    if block
                        .header
                        .get(&BlockMetadataKey::IsPartial)
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
                    {
                        return Err("Partial MOR log records use stock Flink".into());
                    }
                    let avro = block
                        .header
                        .get(&BlockMetadataKey::Schema)
                        .ok_or("Hudi Parquet log block has no schema")?;
                    let stored = hudi_core::schema::resolver::avro_json_to_arrow_schema(avro)?;
                    validate_projection(&stored, schema, true)?;
                }
                BlockType::Command | BlockType::Delete => {}
                other => return Err(format!("MOR {other:?} log blocks use stock Flink").into()),
            }
        }
    }
    Ok(())
}

fn validate_projection(stored: &Schema, expected: &Schema, merged: bool) -> Result<()> {
    if merged && stored.field_with_name("_hoodie_operation").is_ok() {
        return Err("Stored MOR intermediate operations require the changelog reader".into());
    }
    for field in expected.fields() {
        let actual = stored.field_with_name(field.name())?;
        if !compatible(actual.data_type(), field.data_type()) {
            return Err(format!(
                "Hudi file column {} has type {} with expected {}",
                field.name(),
                actual.data_type(),
                field.data_type()
            )
            .into());
        }
    }
    Ok(())
}

fn compatible(actual: &DataType, requested: &DataType) -> bool {
    match (actual, requested) {
        (DataType::Struct(actual), DataType::Struct(requested)) => {
            actual.len() == requested.len()
                && actual
                    .iter()
                    .zip(requested)
                    .all(|(a, r)| a.name() == r.name() && compatible(a.data_type(), r.data_type()))
        }
        (DataType::List(a), DataType::List(r)) => compatible(a.data_type(), r.data_type()),
        (DataType::Map(a, _), DataType::Map(r, _)) => match (a.data_type(), r.data_type()) {
            (DataType::Struct(a), DataType::Struct(r)) => {
                a.len() == r.len()
                    && a.iter()
                        .zip(r)
                        .all(|(a, r)| compatible(a.data_type(), r.data_type()))
            }
            _ => false,
        },
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _))
        | (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Utf8)
        | (DataType::Binary | DataType::LargeBinary | DataType::BinaryView, DataType::Binary) => {
            true
        }
        _ => actual == requested,
    }
}
