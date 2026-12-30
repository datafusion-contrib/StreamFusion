// Licensed under the Apache License, Version 2.0.

mod input;
mod inspect;
mod route;

use std::collections::HashMap;
use std::ptr;
use std::sync::{Arc, OnceLock};

use arrow::array::{
    make_array, Array, ArrayRef, Int32Array, Int32Builder, Int64Array, Int64Builder, Int8Array,
    StructArray,
};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, TimeUnit};
use arrow::ffi::{from_ffi, to_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow::record_batch::RecordBatch;
use futures::{
    stream::{self, BoxStream},
    StreamExt, TryStreamExt,
};
use hudi_core::cdc::{CdcFileSplit, ChangelogBatch};
use hudi_core::file_group::file_slice::FileSlicePaths;
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::ReadOptions;
use hudi_core::write::{AppendHandle, CreateHandle, MergeHandle, WriteHandleBuilder};
use jni::objects::{JClass, JString};
use jni::sys::{jboolean, jint, jlong, jstring};
use jni::JNIEnv;
use serde::Deserialize;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

fn runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RUNTIME: OnceLock<std::io::Result<tokio::runtime::Runtime>> = OnceLock::new();
    RUNTIME
        .get_or_init(tokio::runtime::Runtime::new)
        .as_ref()
        .map_err(|error| error.to_string().into())
}

fn invoke<T: Default>(mut env: JNIEnv, f: impl FnOnce(&mut JNIEnv) -> Result<T>) -> T {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&mut env)));
    let message = match result {
        Ok(Ok(value)) => return value,
        Ok(Err(error)) => error.to_string(),
        Err(_) => "hudi-rs native operation panicked".to_owned(),
    };
    let _ = env.throw_new("java/io/IOException", message);
    T::default()
}

fn request<T: serde::de::DeserializeOwned>(env: &mut JNIEnv, json: JString) -> Result<T> {
    let json: String = env.get_string(&json)?.into();
    Ok(serde_json::from_str(&json)?)
}

fn schema(address: jlong) -> Result<Arc<Schema>> {
    Ok(Arc::new(Schema::try_from(unsafe {
        &*(address as *const FFI_ArrowSchema)
    })?))
}

fn batch(array: jlong, schema: jlong) -> Result<RecordBatch> {
    let array = unsafe { FFI_ArrowArray::from_raw(array as *mut FFI_ArrowArray) };
    let schema = unsafe { &*(schema as *const FFI_ArrowSchema) };
    let data = unsafe { from_ffi(array, schema) }?;
    let batch: RecordBatch = StructArray::from(data).into();
    let schema = write_schema(batch.schema());
    if batch.schema().as_ref() == schema.as_ref() {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(array, field)| write_column(array, field.data_type()))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn write_schema(schema: Arc<Schema>) -> Arc<Schema> {
    Arc::new(Schema::new(
        schema.fields().iter().map(write_field).collect::<Vec<_>>(),
    ))
}

fn write_field(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(children) => {
            let encoding = field.metadata().get("streamfusion:timestamp_unit");
            if encoding.is_some() || field.metadata().contains_key("streamfusion:parquet_int96") {
                let unit = if encoding.is_some_and(|unit| unit == "millis") {
                    TimeUnit::Millisecond
                } else {
                    TimeUnit::Microsecond
                };
                let timezone = children[0]
                    .metadata()
                    .get("streamfusion.timestamp.timezone")
                    .map(|value| Arc::from(value.as_str()));
                return Arc::new(Field::new(
                    field.name(),
                    DataType::Timestamp(unit, timezone),
                    field.is_nullable(),
                ));
            }
            DataType::Struct(children.iter().map(write_field).collect())
        }
        // Java's Arrow vectors can rename list elements and map entries during exchange.
        // Hudi's write handles require the same child names as the encoder schema.
        DataType::List(child) => DataType::List(Arc::new(
            write_field(child).as_ref().clone().with_name("element"),
        )),
        DataType::Map(child, sorted) => DataType::Map(
            Arc::new(write_field(child).as_ref().clone().with_name("items")),
            *sorted,
        ),
        _ => return field.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

fn container_columns(
    array: &ArrayRef,
    target: &DataType,
    convert: fn(&ArrayRef, &DataType) -> Result<ArrayRef>,
) -> Result<Option<ArrayRef>> {
    let fields: &[FieldRef] = match (array.data_type(), target) {
        (DataType::Struct(_), DataType::Struct(fields)) => fields,
        (DataType::List(_), DataType::List(field))
        | (DataType::Map(_, _), DataType::Map(field, _)) => std::slice::from_ref(field),
        _ => return Ok(None),
    };
    let data = array.to_data();
    let children = fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if let Some(child) = data.child_data().get(index) {
                convert(&make_array(child.clone()), field.data_type()).map(|child| child.to_data())
            } else if field
                .metadata()
                .contains_key("streamfusion.nested-row-kind")
            {
                Ok(Int8Array::from_value(0, data.len()).to_data())
            } else {
                Err(format!("Missing Hudi nested field {}", field.name()).into())
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let data = data
        .into_builder()
        .data_type(target.clone())
        .child_data(children)
        .build()?;
    Ok(Some(make_array(data)))
}

fn write_column(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target {
        return Ok(array.clone());
    }
    if let Some(container) = container_columns(array, target, write_column)? {
        return Ok(container);
    }
    let input = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or("StreamFusion timestamp must be a component array")?;
    let millis = input
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("StreamFusion timestamp millis must be Int64")?;
    let nanos = input
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("StreamFusion timestamp remainder must be Int32")?;
    let DataType::Timestamp(unit, _) = target else {
        return Err("expected an Arrow timestamp".into());
    };
    let mut values = Int64Builder::with_capacity(array.len());
    for row in 0..array.len() {
        if array.is_null(row) {
            values.append_null();
        } else if *unit == TimeUnit::Millisecond {
            values.append_value(millis.value(row));
        } else {
            let micros =
                i128::from(millis.value(row)) * 1_000 + i128::from(nanos.value(row)) / 1_000;
            values.append_value(i64::try_from(micros)?);
        }
    }
    Ok(arrow::compute::cast(&values.finish(), target)?)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WriteRequest {
    base_uri: String,
    options: HashMap<String, String>,
    instant: String,
    partition: String,
    file_id: String,
    token: String,
    task: u32,
    base_file: Option<String>,
    logs: Vec<String>,
    mode: String,
    version: i32,
    precombine: bool,
}

impl WriteRequest {
    fn configure<H>(
        &self,
        builder: WriteHandleBuilder<H>,
        schema: Arc<Schema>,
    ) -> WriteHandleBuilder<H> {
        builder
            .with_resolved_options(self.options.iter())
            .with_data_schema(schema)
            .with_instant_time(&self.instant)
            .with_partition_path(&self.partition)
            .with_file_id(&self.file_id)
            .with_write_token(&self.token)
            .with_task_partition_id(self.task)
    }
}

enum Writer {
    Create { handle: CreateHandle, wrote: bool },
    Merge(MergeHandle),
    Append(AppendHandle),
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_openWriter(
    env: JNIEnv,
    _: JClass,
    description: JString,
    data_schema: jlong,
    storage: jni::objects::JObject,
) -> jlong {
    invoke(env, |env| {
        let request: WriteRequest = request(env, description)?;
        let store = input::JavaStorage::new(env, storage)?;
        let schema = write_schema(schema(data_schema)?);
        let logs: Vec<&str> = request.logs.iter().map(String::as_str).collect();
        let writer = match request.mode.as_str() {
            "create" => Writer::Create {
                handle: request
                    .configure(
                        CreateHandle::builder(&request.base_uri).with_object_store(store.clone()),
                        schema,
                    )
                    .build()?,
                wrote: false,
            },
            "merge-empty" => Writer::Merge(
                request
                    .configure(
                        MergeHandle::builder(&request.base_uri).with_object_store(store.clone()),
                        schema,
                    )
                    .with_empty_file_group()
                    .build()?,
            ),
            "merge" => Writer::Merge(
                request
                    .configure(
                        MergeHandle::builder(&request.base_uri).with_object_store(store.clone()),
                        schema,
                    )
                    .with_file_slice(request.base_file.as_deref(), &logs)
                    .build()?,
            ),
            "append" => Writer::Append(
                request
                    .configure(
                        AppendHandle::builder(&request.base_uri).with_object_store(store.clone()),
                        schema,
                    )
                    .with_file_slice(request.base_file.as_deref(), &logs)
                    .with_log_version(request.version)
                    .with_precombine(request.precombine)
                    .build()?,
            ),
            mode => return Err(format!("unknown Hudi writer mode {mode}").into()),
        };
        Ok(Box::into_raw(Box::new(writer)) as jlong)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_writerCanWrite(
    env: JNIEnv,
    _: JClass,
    handle: jlong,
) -> jboolean {
    invoke(env, |_| {
        let writer = unsafe { &*(handle as *const Writer) };
        Ok(u8::from(match writer {
            Writer::Create { handle, .. } => handle.can_write(),
            Writer::Merge(_) => true,
            Writer::Append(writer) => writer.can_write(),
        }))
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_writerWrite(
    env: JNIEnv,
    _: JClass,
    handle: jlong,
    input: jlong,
    input_schema: jlong,
) {
    invoke(env, |_| {
        let batch = route::payload(batch(input, input_schema)?);
        let writer = unsafe { &mut *(handle as *mut Writer) };
        runtime()?.block_on(async {
            match writer {
                Writer::Create { handle, wrote } => {
                    let batch = route::insert_rows(batch)?;
                    if batch.num_rows() > 0 {
                        handle.write(&batch).await?;
                        *wrote = true;
                    }
                    Ok(())
                }
                Writer::Merge(writer) => writer.write(&batch).await,
                Writer::Append(writer) => writer.write(&batch).await,
            }
        })?;
        Ok(())
    });
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_finishWriter(
    env: JNIEnv,
    _: JClass,
    handle: jlong,
) -> jstring {
    invoke(env, |env| {
        let writer = unsafe { Box::from_raw(handle as *mut Writer) };
        let status = runtime()?.block_on(async {
            match *writer {
                Writer::Create {
                    handle,
                    wrote: true,
                } => handle.close().await.map(Some),
                Writer::Create { wrote: false, .. } => Ok(None),
                Writer::Merge(writer) => writer.close().await,
                Writer::Append(writer) => writer.close().await.map(Some),
            }
        })?;
        match status {
            Some(status) => Ok(env
                .new_string(serde_json::to_string(status.stat())?)?
                .into_raw()),
            None => Ok(ptr::null_mut()),
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_abortWriter(
    _: JNIEnv,
    _: JClass,
    handle: jlong,
) {
    unsafe { drop(Box::from_raw(handle as *mut Writer)) };
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadSlice {
    base_file: Option<String>,
    logs: Vec<String>,
}

impl From<ReadSlice> for FileSlicePaths {
    fn from(slice: ReadSlice) -> Self {
        Self {
            base_file: slice.base_file,
            log_files: slice.logs,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CdcSplit {
    instant: String,
    inference: String,
    files: Vec<String>,
    before: Option<ReadSlice>,
    after: Option<ReadSlice>,
}

impl CdcSplit {
    fn into_split(self) -> Result<(String, CdcFileSplit)> {
        let mut files = self.files;
        let single_path = || format!("CDC {} requires one file", self.inference);
        let split = match self.inference.as_str() {
            "AS_IS" => CdcFileSplit::AsIs {
                cdc_files: files,
                before_file_slice: self.before.map(Into::into),
                after_file_slice: self.after.map(Into::into),
            },
            "BASE_FILE_INSERT" if files.len() == 1 => {
                CdcFileSplit::BaseFileInsert(files.pop().ok_or_else(single_path)?)
            }
            "LOG_FILE" if files.len() == 1 => CdcFileSplit::LogFile {
                log_file: files.pop().ok_or_else(single_path)?,
                before_file_slice: self.before.map(Into::into).unwrap_or_default(),
            },
            "BASE_FILE_DELETE" | "REPLACE_COMMIT" => {
                let before = self
                    .before
                    .map(Into::into)
                    .ok_or_else(|| format!("CDC {} requires a before slice", self.inference))?;
                if self.inference == "BASE_FILE_DELETE" {
                    CdcFileSplit::BaseFileDelete(before)
                } else {
                    CdcFileSplit::ReplaceCommit(before)
                }
            }
            _ => return Err(format!("invalid Hudi CDC split {}", self.inference).into()),
        };
        Ok((self.instant, split))
    }
}

type GroupRoute = std::vec::IntoIter<(i32, RecordBatch)>;

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_beginWriteRoute(
    env: JNIEnv,
    _: JClass,
    options: JString,
    array: jlong,
    input_schema: jlong,
) -> jlong {
    invoke(env, |env| {
        let request = request(env, options)?;
        let grouped = route::group(batch(array, input_schema)?, request)?;
        Ok(Box::into_raw(Box::new(grouped)) as jlong)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_nextWriteGroup(
    env: JNIEnv,
    _: JClass,
    handle: jlong,
    array: jlong,
    schema: jlong,
) -> jint {
    invoke(env, |_| {
        let route = unsafe { &mut *(handle as *mut GroupRoute) };
        let Some((channel, batch)) = route.next() else {
            return Ok(-1);
        };
        let (ffi_array, ffi_schema) = to_ffi(&StructArray::from(batch).to_data())?;
        unsafe {
            ptr::write(array as *mut FFI_ArrowArray, ffi_array);
            ptr::write(schema as *mut FFI_ArrowSchema, ffi_schema);
        }
        Ok(channel)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_closeWriteRoute(
    env: JNIEnv,
    _: JClass,
    handle: jlong,
) {
    invoke(env, |_| {
        drop(unsafe { Box::from_raw(handle as *mut GroupRoute) });
        Ok(())
    });
}

fn with_row_kinds(
    batch: ChangelogBatch,
    post_images_as_inserts: bool,
) -> hudi_core::error::Result<RecordBatch> {
    // The hudi-rs operation codes and Flink RowKinds have the same byte representation.
    let operations = if post_images_as_inserts {
        // Flink's ordinary merged streaming source emits post-images as inserts.
        Int8Array::from_iter_values(batch.operations.values().iter().map(|kind| match kind {
            2 => 0,
            kind => *kind as i8,
        }))
    } else {
        Int8Array::new(
            ScalarBuffer::from(batch.operations.values().inner().clone()),
            batch.operations.nulls().cloned(),
        )
    };
    let mut fields = batch.rows.schema().fields().to_vec();
    let mut columns = batch.rows.columns().to_vec();
    fields.push(Arc::new(Field::new("$row_kind$", DataType::Int8, false)));
    columns.push(Arc::new(operations));
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadRequest {
    base_uri: String,
    options: HashMap<String, String>,
    base_file: String,
    logs: Vec<String>,
    instants: Option<Vec<String>>,
    projection: Vec<String>,
    rows: usize,
    read_optimized: bool,
    changelog_merge_type: Option<String>,
    cdc_splits: Option<Vec<CdcSplit>>,
}

struct Reader {
    stream: BoxStream<'static, hudi_core::error::Result<RecordBatch>>,
    pending: Option<RecordBatch>,
    result: Arc<Schema>,
    rows: usize,
}

impl Reader {
    fn next(&mut self) -> Result<Option<RecordBatch>> {
        let batch = match self.pending.take() {
            Some(batch) => batch,
            None => match runtime()?.block_on(self.stream.next()) {
                Some(batch) => batch?,
                None => return Ok(None),
            },
        };
        let batch = if batch.num_rows() > self.rows {
            self.pending = Some(batch.slice(self.rows, batch.num_rows() - self.rows));
            batch.slice(0, self.rows)
        } else {
            batch
        };
        Ok(Some(read_result(batch, &self.result)?))
    }
}

fn read_result(batch: RecordBatch, result: &Schema) -> Result<RecordBatch> {
    let mut fields = Vec::with_capacity(result.fields().len() + 1);
    let mut columns = Vec::with_capacity(fields.capacity());
    for field in result.fields() {
        let source = batch
            .column_by_name(field.name())
            .ok_or_else(|| format!("Missing Hudi result column {}", field.name()))?;
        let column = read_column(source, field.data_type())?;
        fields.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_nullable(field.is_nullable() || column.null_count() > 0),
        ));
        columns.push(column);
    }
    if let Some(kinds) = batch.column_by_name("$row_kind$") {
        fields.push(Arc::new(Field::new("$row_kind$", DataType::Int8, false)));
        columns.push(kinds.clone());
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

fn read_column(source: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if source.data_type() == target {
        return Ok(source.clone());
    }
    if let (DataType::Timestamp(unit, _), DataType::Struct(fields)) = (source.data_type(), target) {
        let values = arrow::compute::cast(source, &DataType::Int64)?;
        let values = values
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("invalid timestamp")?;
        let mut millis = Int64Builder::with_capacity(values.len());
        let mut nanos = Int32Builder::with_capacity(values.len());
        for value in values.iter() {
            let value = value.unwrap_or(0);
            let (ms, ns) = match unit {
                TimeUnit::Second => (value.checked_mul(1_000).ok_or("timestamp overflow")?, 0),
                TimeUnit::Millisecond => (value, 0),
                TimeUnit::Microsecond => (value.div_euclid(1_000), value.rem_euclid(1_000) * 1_000),
                TimeUnit::Nanosecond => (value.div_euclid(1_000_000), value.rem_euclid(1_000_000)),
            };
            millis.append_value(ms);
            nanos.append_value(ns as i32);
        }
        return Ok(Arc::new(StructArray::try_new(
            fields.clone(),
            vec![Arc::new(millis.finish()), Arc::new(nanos.finish())],
            source.nulls().cloned(),
        )?));
    }
    if let Some(container) = container_columns(source, target, read_column)? {
        return Ok(container);
    }
    Ok(arrow::compute::cast(source, target)?)
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_inspectFiles(
    env: JNIEnv,
    _: JClass,
    description: JString,
    data_schema: jlong,
    storage: jni::objects::JObject,
) {
    invoke(env, |env| {
        let request = request(env, description)?;
        let schema = write_schema(schema(data_schema)?);
        let store = input::JavaStorage::new(env, storage)?;
        runtime()?.block_on(inspect::validate(request, &schema, store))
    });
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_openReader(
    env: JNIEnv,
    _: JClass,
    description: JString,
    data_schema: jlong,
    result_schema: jlong,
    storage: jni::objects::JObject,
) -> jlong {
    invoke(env, |env| {
        let request: ReadRequest = request(env, description)?;
        let mut reader = FileGroupReader::builder(request.base_uri)
            .with_object_store(input::JavaStorage::new(env, storage)?)
            .with_resolved_options(request.options)
            .with_data_schema(write_schema(schema(data_schema)?))
            .build()?;
        if let Some(instants) = request.instants {
            reader = reader.with_incremental_instant_times(instants)?;
        }
        let options = ReadOptions::new()
            .with_projection(request.projection)
            .with_batch_size(request.rows)?
            .with_hudi_option(
                "hoodie.read.use.read_optimized.mode",
                request.read_optimized.to_string(),
            );
        let stream = if let Some(splits) = request.cdc_splits {
            let splits = splits
                .into_iter()
                .map(CdcSplit::into_split)
                .collect::<Result<Vec<_>>>()?;
            stream::iter(splits)
                .then(move |(instant, split)| {
                    let reader = reader.clone();
                    let options = options.clone();
                    async move {
                        reader
                            .read_cdc_file_split_stream(&instant, &split, &options)
                            .await
                    }
                })
                .try_flatten()
                .and_then(|batch| async move { with_row_kinds(batch, false) })
                .boxed()
        } else if let Some(merge_type) = request.changelog_merge_type {
            let post_images_as_inserts = merge_type == "payload_combine";
            let options = options.with_hudi_option("hoodie.datasource.merge.type", merge_type);
            let slice = FileSlicePaths {
                base_file: (!request.base_file.is_empty()).then_some(request.base_file),
                log_files: request.logs,
            };
            runtime()?
                .block_on(
                    reader
                        .with_emit_delete(true)
                        .read_changelog_stream(&slice, &options),
                )?
                .and_then(move |batch| async move { with_row_kinds(batch, post_images_as_inserts) })
                .boxed()
        } else {
            runtime()?.block_on(reader.read_file_slice_from_paths_stream(
                &request.base_file,
                request.logs,
                &options,
            ))?
        };
        Ok(Box::into_raw(Box::new(Reader {
            stream,
            pending: None,
            result: schema(result_schema)?,
            rows: request.rows,
        })) as jlong)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_readNext(
    env: JNIEnv,
    _: JClass,
    reader: jlong,
    array: jlong,
    schema: jlong,
) -> jboolean {
    invoke(env, |_| {
        let reader = unsafe { &mut *(reader as *mut Reader) };
        let Some(batch) = reader.next()? else {
            return Ok(0);
        };
        let (ffi_array, ffi_schema) = to_ffi(&StructArray::from(batch).to_data())?;
        unsafe {
            ptr::write(array as *mut FFI_ArrowArray, ffi_array);
            ptr::write(schema as *mut FFI_ArrowSchema, ffi_schema);
        }
        Ok(1)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_closeReader(
    _: JNIEnv,
    _: JClass,
    reader: jlong,
) {
    unsafe { drop(Box::from_raw(reader as *mut Reader)) };
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_hudi_HudiRs_nativeBuildVersion(
    env: JNIEnv,
    _: JClass,
) -> jstring {
    invoke(env, |env| {
        Ok(env.new_string(env!("CARGO_PKG_VERSION"))?.into_raw())
    })
}
