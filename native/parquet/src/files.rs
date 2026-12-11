use crate::*;
use jni::objects::JObject;

/// Writes one batch to a Parquet file at `path` with default settings for native test fixtures (the
/// sink writes through `ParquetEncoder`, never directly to a path).
#[cfg(test)]
pub(crate) fn write_parquet(batch: &RecordBatch, path: &str) {
    let file = std::fs::File::create(path).expect("failed to create parquet file");
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None)
        .expect("failed to create parquet writer");
    writer.write(batch).expect("failed to write batch");
    writer.close().expect("failed to close parquet writer");
}

/// In-memory landing zone used by encoder tests. Production writes use [`JniParquetOutput`].
#[derive(Clone, Default)]
#[cfg(test)]
pub(crate) struct SharedBuffer {
    inner: Arc<Mutex<DrainableBuffer>>,
}

#[derive(Default)]
#[cfg(test)]
struct DrainableBuffer {
    bytes: Vec<u8>,
    read: usize,
}

#[cfg(test)]
impl std::io::Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.lock().unwrap().bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
impl SharedBuffer {
    /// Copies up to `out.len()` buffered bytes into `out` and returns the count; 0 means drained.
    pub(crate) fn drain_into(&self, out: &mut [u8]) -> usize {
        let mut inner = self.inner.lock().unwrap();
        let n = (inner.bytes.len() - inner.read).min(out.len());
        let start = inner.read;
        out[..n].copy_from_slice(&inner.bytes[start..start + n]);
        inner.read += n;
        if inner.read == inner.bytes.len() {
            inner.bytes.clear();
            inner.read = 0;
        }
        n
    }
}

/// Bounded bridge from parquet-rs' synchronous [`Write`] API to a JVM-owned output stream.
///
/// This adapter forwards ArrowWriter's output through a reusable Java array as soon as one MiB is
/// available. It bounds JNI transfer buffering without taking ownership of filesystem behavior.
pub(crate) struct JniParquetOutput {
    vm: jni::JavaVM,
    output: jni::objects::GlobalRef,
    chunk: jni::objects::GlobalRef,
    buffered: Vec<u8>,
}

impl JniParquetOutput {
    const CHUNK_BYTES: usize = 1024 * 1024;

    pub(crate) fn new(
        env: &mut JNIEnv,
        output: JObject,
        chunk: JByteArray,
    ) -> jni::errors::Result<Self> {
        let vm = env.get_java_vm()?;
        let output = env.new_global_ref(output)?;
        let chunk = env.new_global_ref(JObject::from(chunk))?;
        Ok(Self {
            vm,
            output,
            chunk,
            buffered: Vec::with_capacity(Self::CHUNK_BYTES),
        })
    }

    fn emit(&mut self) -> std::io::Result<()> {
        if self.buffered.is_empty() {
            return Ok(());
        }
        let mut env = self
            .vm
            .get_env()
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        // JByteArray is repr(transparent) over JObject. Borrow the GlobalRef's object instead of
        // manufacturing a second owned wrapper for the same JNI reference.
        let array: &JByteArray = self.chunk.as_obj().into();
        let bytes = unsafe {
            std::slice::from_raw_parts(
                self.buffered.as_ptr() as *const jni::sys::jbyte,
                self.buffered.len(),
            )
        };
        env.set_byte_array_region(array, 0, bytes)
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        env.call_method(
            self.output.as_obj(),
            "write",
            "([BII)V",
            &[
                jni::objects::JValue::Object(array.as_ref()),
                jni::objects::JValue::Int(0),
                jni::objects::JValue::Int(self.buffered.len() as i32),
            ],
        )
        .map_err(|error| std::io::Error::other(error.to_string()))?;
        self.buffered.clear();
        Ok(())
    }
}

impl std::io::Write for JniParquetOutput {
    fn write(&mut self, mut bytes: &[u8]) -> std::io::Result<usize> {
        let written = bytes.len();
        while !bytes.is_empty() {
            let available = Self::CHUNK_BYTES - self.buffered.len();
            let take = available.min(bytes.len());
            self.buffered.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.buffered.len() == Self::CHUNK_BYTES {
                self.emit()?;
            }
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.emit()
    }
}

/// The writer settings the JVM's config translator resolved from the table DDL and cluster config.
/// Every value here is already effective — defaults applied, overrides resolved — so an unknown key
/// is a translator bug, not user input, and panics.
struct EncoderConfig {
    compression: parquet::basic::Compression,
    block_size: usize,
    page_size: usize,
    dictionary_page_size: usize,
    enable_dictionary: bool,
    writer_version: parquet::file::properties::WriterVersion,
    timestamp_unit: arrow::datatypes::TimeUnit,
    int96: bool,
    local_timestamps: bool,
    schema_shape: SchemaShape,
}

/// Which writer's Parquet descriptor the encoder reproduces. Both share Flink's leaf encodings; they
/// differ in the root group name and in how decimals are laid out (Paimon uses INT32/INT64 for
/// precisions up to 9 and 18 where Flink always writes a minimal FIXED_LEN_BYTE_ARRAY).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SchemaShape {
    Flink,
    Flink118,
    Paimon,
}

/// Arrow field metadata that selects a per-column INT64 unit, overriding `timestamp.unit`. Set by
/// hosts whose precision is a per-column property (Paimon writes MILLIS up to precision 3 and
/// MICROS up to 6).
pub(crate) const TIMESTAMP_UNIT_META_KEY: &str = "streamfusion:timestamp_unit";

impl EncoderConfig {
    fn parse(keys: &[String], values: &[String]) -> EncoderConfig {
        use parquet::basic::{Compression, GzipLevel, ZstdLevel};
        use parquet::file::properties::WriterVersion;

        let mut compression = "SNAPPY".to_string();
        // Flink-effective codec levels: parquet-mr's ZstandardCodec defaults to 3 (parquet-rs to 1)
        // and gzip inherits zlib's default 6.
        let mut zstd_level = 3i32;
        let mut gzip_level = 6u32;
        let mut config = EncoderConfig {
            compression: Compression::SNAPPY,
            block_size: 128 * 1024 * 1024,
            page_size: 1024 * 1024,
            dictionary_page_size: 1024 * 1024,
            enable_dictionary: true,
            writer_version: WriterVersion::PARQUET_1_0,
            timestamp_unit: arrow::datatypes::TimeUnit::Microsecond,
            int96: false,
            local_timestamps: false,
            schema_shape: SchemaShape::Flink,
        };
        for (key, value) in keys.iter().zip(values) {
            match key.as_str() {
                "compression" => compression = value.clone(),
                "compression.zstd.level" => zstd_level = value.parse().expect("invalid zstd level"),
                "compression.gzip.level" => gzip_level = value.parse().expect("invalid gzip level"),
                "block.size" => config.block_size = value.parse().expect("invalid block size"),
                "page.size" => config.page_size = value.parse().expect("invalid page size"),
                "dictionary.page.size" => {
                    config.dictionary_page_size =
                        value.parse().expect("invalid dictionary page size")
                }
                "enable.dictionary" => {
                    config.enable_dictionary = value.parse().expect("invalid dictionary flag")
                }
                "writer.version" => {
                    config.writer_version = match value.as_str() {
                        "1" => WriterVersion::PARQUET_1_0,
                        "2" => WriterVersion::PARQUET_2_0,
                        other => panic!("unsupported parquet writer version {other}"),
                    }
                }
                "timestamp.local" => {
                    config.local_timestamps = value.parse().expect("invalid local timestamp flag")
                }
                "timestamp.int96" => config.int96 = value.parse().expect("invalid INT96 flag"),
                "timestamp.unit" => config.timestamp_unit = parse_timestamp_unit(value),
                "schema.shape" => {
                    config.schema_shape = match value.as_str() {
                        "flink" => SchemaShape::Flink,
                        "flink1.18" => SchemaShape::Flink118,
                        "paimon" => SchemaShape::Paimon,
                        other => panic!("unsupported parquet schema shape {other}"),
                    }
                }
                other => panic!("unknown parquet encoder option {other}"),
            }
        }
        config.compression = match compression.as_str() {
            "UNCOMPRESSED" => Compression::UNCOMPRESSED,
            "SNAPPY" => Compression::SNAPPY,
            "GZIP" => {
                Compression::GZIP(GzipLevel::try_new(gzip_level).expect("invalid gzip level"))
            }
            "ZSTD" => {
                Compression::ZSTD(ZstdLevel::try_new(zstd_level).expect("invalid zstd level"))
            }
            other => panic!("unsupported parquet compression {other}"),
        };
        config
    }

    fn writer_properties(&self) -> parquet::file::properties::WriterProperties {
        parquet::file::properties::WriterProperties::builder()
            .set_compression(self.compression)
            .set_writer_version(self.writer_version)
            .set_data_page_size_limit(self.page_size)
            .set_dictionary_page_size_limit(self.dictionary_page_size)
            .set_dictionary_enabled(self.enable_dictionary)
            // parquet-mr row groups are bounded by bytes only (parquet.block.size); parquet-rs
            // defaults to a 1M-row cap with no byte bound, so swap the two.
            .set_max_row_group_row_count(None)
            .set_max_row_group_bytes(Some(self.block_size))
            // parquet-mr does not truncate chunk-level min/max statistics; parquet-rs defaults to 64.
            .set_statistics_truncate_length(None)
            .build()
    }
}

fn parse_timestamp_unit(value: &str) -> arrow::datatypes::TimeUnit {
    match value {
        "millis" => arrow::datatypes::TimeUnit::Millisecond,
        "micros" => arrow::datatypes::TimeUnit::Microsecond,
        "nanos" => arrow::datatypes::TimeUnit::Nanosecond,
        other => panic!("unsupported parquet timestamp unit {other}"),
    }
}

pub(crate) const INT96_META_KEY: &str = "streamfusion:parquet_int96";

fn int96_field(field: &Field) -> Field {
    let mut metadata = field.metadata().clone();
    let data_type = match field.data_type() {
        data_type if streamfusion_bridge::timestamp::is_timestamp(data_type) => {
            metadata.insert(INT96_META_KEY.into(), "true".into());
            DataType::FixedSizeBinary(12)
        }
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|f| Arc::new(int96_field(f))).collect())
        }
        DataType::List(field) => DataType::List(Arc::new(int96_field(field))),
        DataType::Map(field, sorted) => DataType::Map(Arc::new(int96_field(field)), *sorted),
        other => other.clone(),
    };
    field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata)
}

/// The type a written column takes on: timestamps land in INT96 when marked per field, otherwise
/// INT64 at the configured unit (or the field's own [`TIMESTAMP_UNIT_META_KEY`]), retaining
/// whether they represent an instant (Arrow timezone set, Parquet adjusted-to-UTC) or a local
/// timestamp. TIME narrows to millisecond
/// INT32. Fixed-size binary uses BYTE_ARRAY, as both host converters require. Field
/// metadata is preserved so nested field ids and units survive into the descriptor.
fn write_field(
    source: &Field,
    timestamp_unit: arrow::datatypes::TimeUnit,
    shape: SchemaShape,
) -> Field {
    use arrow::datatypes::TimeUnit;
    let nested = |field: &Arc<Field>| Arc::new(write_field(field, timestamp_unit, shape));
    let data_type = match source.data_type() {
        data_type if streamfusion_bridge::timestamp::is_timestamp(data_type) => {
            if source
                .metadata()
                .get(INT96_META_KEY)
                .is_some_and(|v| v == "true")
            {
                return source.clone().with_data_type(DataType::FixedSizeBinary(12));
            }
            let unit = source
                .metadata()
                .get(TIMESTAMP_UNIT_META_KEY)
                .map(|value| parse_timestamp_unit(value))
                .unwrap_or(timestamp_unit);
            DataType::Timestamp(
                unit,
                streamfusion_bridge::timestamp::timestamp_timezone(data_type).map(Into::into),
            )
        }
        DataType::Time32(_) | DataType::Time64(_) => DataType::Time32(TimeUnit::Millisecond),
        DataType::FixedSizeBinary(_) => DataType::Binary,
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(nested).collect()),
        DataType::List(field) => DataType::List(nested(field)),
        DataType::Map(field, sorted) => {
            let entries = nested(field);
            if shape == SchemaShape::Flink118 && nullable_map_key(source) {
                let DataType::Struct(fields) = entries.data_type() else {
                    panic!("map entries were not a struct");
                };
                let fields = vec![
                    Arc::new(fields[0].as_ref().clone().with_nullable(true)),
                    fields[1].clone(),
                ];
                DataType::Map(
                    Arc::new(
                        entries
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(fields.into())),
                    ),
                    *sorted,
                )
            } else {
                DataType::Map(entries, *sorted)
            }
        }
        other => other.clone(),
    };
    source.clone().with_data_type(data_type)
}

struct LocalTimestampEncoder {
    vm: jni::JavaVM,
    class: jni::objects::GlobalRef,
}

impl LocalTimestampEncoder {
    fn encode(&self, source: &streamfusion_bridge::timestamp::TimestampColumn) -> Vec<u8> {
        let mut env = self
            .vm
            .get_env()
            .expect("Parquet writer must run on a JVM thread");
        env.with_local_frame(4, |env| -> jni::errors::Result<Vec<u8>> {
            let mut parts = vec![0_i64; source.len() * 2];
            for row in 0..source.len() {
                if !source.is_null(row) {
                    let value = source.value(row).unwrap();
                    parts[row * 2] = value.millis();
                    parts[row * 2 + 1] = i64::from(value.nano_of_milli());
                }
            }
            let input =
                env.new_long_array(parts.len().try_into().expect("timestamp column too large"))?;
            env.set_long_array_region(&input, 0, &parts)?;
            let class: &jni::objects::JClass = self.class.as_obj().into();
            let output = env
                .call_static_method(
                    class,
                    "localInt96",
                    "([J)[B",
                    &[jni::objects::JValue::Object(input.as_ref())],
                )?
                .l()?;
            env.convert_byte_array(jni::objects::JByteArray::from(output))
        })
        .expect("Flink local INT96 conversion failed")
    }
}

/// Converts one column to its write type. Unit narrowing floors the value (Flink's TimestampData
/// keeps a non-negative sub-millisecond part, so its arithmetic floors too); a plain `/` would
/// round pre-1970 values toward zero and diverge from the host by one unit.
fn convert_column_with_timestamp(
    column: &ArrayRef,
    target: &DataType,
    local: Option<&LocalTimestampEncoder>,
) -> ArrayRef {
    use arrow::array::{
        ListArray, MapArray, StructArray, Time32SecondArray, Time64MicrosecondArray,
        Time64NanosecondArray,
    };
    use arrow::compute::kernels::arity::unary;
    use arrow::datatypes::{Time32MillisecondType, TimeUnit};

    if column.data_type() == target {
        return column.clone();
    }
    match (column.data_type(), target) {
        (source, DataType::FixedSizeBinary(12))
            if streamfusion_bridge::timestamp::is_timestamp(source) =>
        {
            let source =
                streamfusion_bridge::timestamp::TimestampColumn::try_new(column.as_ref()).unwrap();
            let mut builder = arrow::array::FixedSizeBinaryBuilder::with_capacity(source.len(), 12);
            let local_bytes = local.map(|encoder| encoder.encode(&source));
            for row in 0..source.len() {
                if source.is_null(row) {
                    builder.append_null();
                    continue;
                }
                if let Some(bytes) = &local_bytes {
                    builder
                        .append_value(&bytes[row * 12..(row + 1) * 12])
                        .unwrap();
                    continue;
                }
                let value = source.value(row).unwrap();
                // Java division/remainder truncate toward zero, including dates before 1970.
                let julian = (value.millis() / 86_400_000 + 2_440_588) as i32;
                let nanos =
                    (value.millis() % 86_400_000) * 1_000_000 + i64::from(value.nano_of_milli());
                let mut bytes = [0; 12];
                bytes[..8].copy_from_slice(&nanos.to_le_bytes());
                bytes[8..].copy_from_slice(&julian.to_le_bytes());
                builder.append_value(bytes).unwrap();
            }
            Arc::new(builder.finish())
        }
        (DataType::FixedSizeBinary(_), DataType::Binary) => {
            arrow::compute::cast(column, target).expect("failed to convert fixed-size binary")
        }
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            let source = column
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("struct column had the wrong Arrow representation");
            let children = source
                .columns()
                .iter()
                .zip(target_fields.iter())
                .map(|(child, field)| {
                    convert_column_with_timestamp(child, field.data_type(), local)
                })
                .collect();
            Arc::new(StructArray::new(
                target_fields.clone(),
                children,
                source.nulls().cloned(),
            ))
        }
        (DataType::List(_), DataType::List(target_field)) => {
            let source = column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("list column had the wrong Arrow representation");
            Arc::new(ListArray::new(
                target_field.clone(),
                source.offsets().clone(),
                convert_column_with_timestamp(source.values(), target_field.data_type(), local),
                source.nulls().cloned(),
            ))
        }
        (DataType::Map(_, _), DataType::Map(target_field, sorted)) => {
            let source = column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("map column had the wrong Arrow representation");
            let target_entries = match target_field.data_type() {
                DataType::Struct(fields) => fields,
                other => panic!("map entry field was not a struct: {other:?}"),
            };
            let entries = convert_column_with_timestamp(
                &(Arc::new(source.entries().clone()) as ArrayRef),
                target_field.data_type(),
                local,
            );
            let entries = entries
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("converted map entries were not a struct")
                .clone();
            debug_assert_eq!(entries.fields(), target_entries);
            Arc::new(MapArray::new(
                target_field.clone(),
                source.offsets().clone(),
                entries,
                source.nulls().cloned(),
                *sorted,
            ))
        }
        (source, target)
            if streamfusion_bridge::timestamp::is_timestamp(source)
                && streamfusion_bridge::timestamp::is_timestamp(target) =>
        {
            // Flink's ParquetRowDataWriter floors fractions and uses Java long arithmetic.
            // Overflow belongs to this physical INT64 format boundary, never the engine layout.
            use arrow::array::{
                TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
            };
            use streamfusion_bridge::timestamp::TimestampColumn;
            let source = TimestampColumn::try_new(column.as_ref()).unwrap();
            let DataType::Timestamp(unit, timezone) = target else {
                unreachable!("Parquet timestamp output must have a physical unit")
            };
            let values = (0..source.len()).map(|row| {
                (!source.is_null(row)).then(|| {
                    let value = source.value(row).unwrap();
                    match unit {
                        TimeUnit::Millisecond => value.millis(),
                        TimeUnit::Microsecond => value
                            .millis()
                            .wrapping_mul(1_000)
                            .wrapping_add(i64::from(value.nano_of_milli() / 1_000)),
                        TimeUnit::Nanosecond => value
                            .millis()
                            .wrapping_mul(1_000_000)
                            .wrapping_add(i64::from(value.nano_of_milli())),
                        other => panic!("unsupported Parquet timestamp unit {other:?}"),
                    }
                })
            });
            match unit {
                TimeUnit::Millisecond => Arc::new(
                    TimestampMillisecondArray::from_iter(values)
                        .with_timezone_opt(timezone.clone()),
                ),
                TimeUnit::Microsecond => Arc::new(
                    TimestampMicrosecondArray::from_iter(values)
                        .with_timezone_opt(timezone.clone()),
                ),
                TimeUnit::Nanosecond => Arc::new(
                    TimestampNanosecondArray::from_iter(values).with_timezone_opt(timezone.clone()),
                ),
                _ => unreachable!(),
            }
        }
        (DataType::Time32(TimeUnit::Second), DataType::Time32(TimeUnit::Millisecond)) => {
            let seconds = column
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .expect("time column was not second");
            Arc::new(unary::<_, _, Time32MillisecondType>(seconds, |v| v * 1_000))
        }
        (DataType::Time64(TimeUnit::Microsecond), DataType::Time32(TimeUnit::Millisecond)) => {
            let micros = column
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("time column was not microsecond");
            Arc::new(unary::<_, _, Time32MillisecondType>(micros, |v| {
                v.div_euclid(1_000) as i32
            }))
        }
        (DataType::Time64(TimeUnit::Nanosecond), DataType::Time32(TimeUnit::Millisecond)) => {
            let nanos = column
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .expect("time column was not nanosecond");
            Arc::new(unary::<_, _, Time32MillisecondType>(nanos, |v| {
                v.div_euclid(1_000_000) as i32
            }))
        }
        (source, target) => panic!("no write conversion from {source:?} to {target:?}"),
    }
}

/// The smallest byte width whose signed range covers `precision` decimal digits — Flink's
/// `computeMinBytesForDecimalPrecision`, mirrored with the same floating-point comparison so the
/// FIXED_LEN_BYTE_ARRAY lengths agree digit for digit.
fn decimal_min_bytes(precision: i32) -> i32 {
    let mut num_bytes = 1;
    while 2f64.powi(8 * num_bytes - 1) < 10f64.powi(precision) {
        num_bytes += 1;
    }
    num_bytes
}

/// The Parquet type the host's schema converter produces for a write-typed field. This is forced
/// onto the `ArrowWriter` as an explicit descriptor because the arrow-rs converter disagrees with
/// Flink on decimals (INT32/INT64 for small precision where Flink always writes
/// FIXED_LEN_BYTE_ARRAY) and on TIME's UTC-adjustment flag. A field carrying
/// `PARQUET:field_id` metadata keeps that id, as Paimon's converter does for every column.
fn host_parquet_type(field: &Field, shape: SchemaShape) -> parquet::schema::types::Type {
    use parquet::basic::{
        LogicalType, Repetition, TimeUnit as ParquetTimeUnit, Type as PhysicalType,
    };
    use parquet::schema::types::Type as ParquetType;

    let data_type = match field.data_type() {
        DataType::Dictionary(_, value) => value.as_ref(),
        data_type => data_type,
    };
    let repetition = if field.is_nullable() {
        Repetition::OPTIONAL
    } else {
        Repetition::REQUIRED
    };
    let builder = match data_type {
        DataType::FixedSizeBinary(12) if field.metadata().contains_key(INT96_META_KEY) => {
            ParquetType::primitive_type_builder(field.name(), PhysicalType::INT96)
        }
        DataType::Boolean => {
            ParquetType::primitive_type_builder(field.name(), PhysicalType::BOOLEAN)
        }
        DataType::Int8 => ParquetType::primitive_type_builder(field.name(), PhysicalType::INT32)
            .with_logical_type(Some(LogicalType::Integer {
                bit_width: 8,
                is_signed: true,
            })),
        DataType::Int16 => ParquetType::primitive_type_builder(field.name(), PhysicalType::INT32)
            .with_logical_type(Some(LogicalType::Integer {
                bit_width: 16,
                is_signed: true,
            })),
        DataType::Int32 => ParquetType::primitive_type_builder(field.name(), PhysicalType::INT32),
        DataType::Int64 => ParquetType::primitive_type_builder(field.name(), PhysicalType::INT64),
        DataType::Float32 => ParquetType::primitive_type_builder(field.name(), PhysicalType::FLOAT),
        DataType::Float64 => {
            ParquetType::primitive_type_builder(field.name(), PhysicalType::DOUBLE)
        }
        DataType::Utf8 => {
            ParquetType::primitive_type_builder(field.name(), PhysicalType::BYTE_ARRAY)
                .with_logical_type(Some(LogicalType::String))
        }
        DataType::Binary
            if field
                .metadata()
                .get("streamfusion.logical_string")
                .is_some_and(|value| value == "1") =>
        {
            // Flink stores arbitrary STRING bytes; only Arrow's physical representation is Binary.
            ParquetType::primitive_type_builder(field.name(), PhysicalType::BYTE_ARRAY)
                .with_logical_type(Some(LogicalType::String))
        }
        DataType::Binary => {
            ParquetType::primitive_type_builder(field.name(), PhysicalType::BYTE_ARRAY)
        }
        DataType::Date32 => ParquetType::primitive_type_builder(field.name(), PhysicalType::INT32)
            .with_logical_type(Some(LogicalType::Date)),
        // Flink writes TIME through the legacy TIME_MILLIS converted type, whose logical
        // equivalent carries isAdjustedToUTC=true.
        DataType::Time32(arrow::datatypes::TimeUnit::Millisecond) => {
            ParquetType::primitive_type_builder(field.name(), PhysicalType::INT32)
                .with_logical_type(Some(LogicalType::Time {
                    is_adjusted_to_u_t_c: true,
                    unit: ParquetTimeUnit::MILLIS,
                }))
        }
        DataType::Timestamp(unit, timezone) => {
            ParquetType::primitive_type_builder(field.name(), PhysicalType::INT64)
                .with_logical_type(Some(LogicalType::Timestamp {
                    is_adjusted_to_u_t_c: timezone.is_some(),
                    unit: match unit {
                        arrow::datatypes::TimeUnit::Millisecond => ParquetTimeUnit::MILLIS,
                        arrow::datatypes::TimeUnit::Microsecond => ParquetTimeUnit::MICROS,
                        arrow::datatypes::TimeUnit::Nanosecond => ParquetTimeUnit::NANOS,
                        other => panic!("unsupported timestamp write unit {other:?}"),
                    },
                }))
        }
        DataType::Decimal128(precision, scale) => {
            let precision = *precision as i32;
            let physical = match shape {
                SchemaShape::Paimon if precision <= 9 => PhysicalType::INT32,
                SchemaShape::Paimon if precision <= 18 => PhysicalType::INT64,
                _ => PhysicalType::FIXED_LEN_BYTE_ARRAY,
            };
            let builder = ParquetType::primitive_type_builder(field.name(), physical)
                .with_logical_type(Some(LogicalType::Decimal {
                    precision,
                    scale: *scale as i32,
                }))
                .with_precision(precision)
                .with_scale(*scale as i32);
            if physical == PhysicalType::FIXED_LEN_BYTE_ARRAY {
                builder.with_length(decimal_min_bytes(precision))
            } else {
                builder
            }
        }
        DataType::Struct(fields) => {
            return with_field_id(
                ParquetType::group_type_builder(field.name())
                    .with_repetition(repetition)
                    .with_fields(
                        fields
                            .iter()
                            .map(|child| Arc::new(host_parquet_type(child, shape)))
                            .collect(),
                    )
                    .build()
                    .expect("failed to build parquet struct"),
                field,
            );
        }
        DataType::List(element) => {
            let element = element.as_ref().clone().with_name("element");
            let repeated = ParquetType::group_type_builder("list")
                .with_repetition(Repetition::REPEATED)
                .with_fields(vec![Arc::new(host_parquet_type(&element, shape))])
                .build()
                .expect("failed to build parquet list entries");
            return with_field_id(
                ParquetType::group_type_builder(field.name())
                    .with_repetition(repetition)
                    .with_logical_type(Some(LogicalType::List))
                    .with_fields(vec![Arc::new(repeated)])
                    .build()
                    .expect("failed to build parquet list"),
                field,
            );
        }
        DataType::Map(entries, _) => {
            let fields = match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => fields,
                other => panic!("map entries were not a key/value struct: {other:?}"),
            };
            let key = fields[0]
                .as_ref()
                .clone()
                .with_name("key")
                .with_nullable(shape == SchemaShape::Flink118 && nullable_map_key(field));
            let value = fields[1].as_ref().clone().with_name("value");
            // Both Flink and Paimon use parquet-mr's ConversionPatterns.mapType, which stamps
            // the legacy MAP_KEY_VALUE converted type on the repeated group.
            let repeated = ParquetType::group_type_builder("key_value")
                .with_repetition(Repetition::REPEATED)
                .with_converted_type(parquet::basic::ConvertedType::MAP_KEY_VALUE)
                .with_fields(vec![
                    Arc::new(host_parquet_type(&key, shape)),
                    Arc::new(host_parquet_type(&value, shape)),
                ])
                .build()
                .expect("failed to build parquet map entries");
            return with_field_id(
                ParquetType::group_type_builder(field.name())
                    .with_repetition(repetition)
                    .with_logical_type(Some(LogicalType::Map))
                    .with_fields(vec![Arc::new(repeated)])
                    .build()
                    .expect("failed to build parquet map"),
                field,
            );
        }
        other => panic!("type {other:?} has no host parquet mapping"),
    };
    let builder = match field_id(field) {
        Some(id) => builder.with_id(Some(id)),
        None => builder,
    };
    builder
        .with_repetition(repetition)
        .build()
        .expect("failed to build parquet leaf")
}

fn nullable_map_key(field: &Field) -> bool {
    field
        .metadata()
        .get("streamfusion:parquet_nullable_map_key")
        .is_some_and(|value| value == "true")
}

fn field_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(parquet::arrow::PARQUET_FIELD_ID_META_KEY)
        .map(|id| id.parse().expect("invalid parquet field id"))
}

fn with_field_id(
    group: parquet::schema::types::Type,
    field: &Field,
) -> parquet::schema::types::Type {
    match (group, field_id(field)) {
        (parquet::schema::types::Type::GroupType { basic_info, fields }, Some(id)) => {
            parquet::schema::types::Type::group_type_builder(basic_info.name())
                .with_repetition(basic_info.repetition())
                .with_logical_type(basic_info.logical_type_ref().cloned())
                .with_fields(fields)
                .with_id(Some(id))
                .build()
                .expect("failed to rebuild parquet group")
        }
        (group, _) => group,
    }
}

enum EncoderWriter<W: std::io::Write + Send> {
    Arrow(parquet::arrow::ArrowWriter<W>),
    Int96(crate::int96_writer::Int96Writer<W>),
}

impl<W: std::io::Write + Send> EncoderWriter<W> {
    fn write(&mut self, batch: &RecordBatch) -> parquet::errors::Result<()> {
        match self {
            Self::Arrow(w) => w.write(batch),
            Self::Int96(w) => w.write(batch),
        }
    }
    fn bytes_written(&self) -> usize {
        match self {
            Self::Arrow(w) => w.bytes_written(),
            Self::Int96(w) => w.bytes_written(),
        }
    }
    fn in_progress_size(&self) -> usize {
        match self {
            Self::Arrow(w) => w.in_progress_size(),
            Self::Int96(w) => w.in_progress_size(),
        }
    }
    fn memory_size(&self) -> usize {
        match self {
            Self::Arrow(w) => w.memory_size(),
            Self::Int96(w) => w.memory_size(),
        }
    }
    fn finish(&mut self) -> parquet::errors::Result<()> {
        match self {
            Self::Arrow(w) => w.finish().map(|_| ()),
            Self::Int96(w) => w.finish(),
        }
    }
    fn inner_mut(&mut self) -> &mut W {
        match self {
            Self::Arrow(w) => w.inner_mut(),
            Self::Int96(w) => w.inner_mut(),
        }
    }
}

/// Encodes Arrow batches through parquet-rs' Arrow or INT96 column writers. Output belongs to
/// Flink: production supplies a [`JniParquetOutput`] backed by the current Java-owned part file.
pub(crate) struct ParquetEncoder<W: std::io::Write + Send> {
    writer: Option<EncoderWriter<W>>,
    local_timestamps: bool,
    timestamp_converter: Option<LocalTimestampEncoder>,
    input_schema: SchemaRef,
    changelog_input_schema: Option<SchemaRef>,
    write_schema: SchemaRef,
    /// Indices of the written (non-partition) columns in the incoming full-row batches; partition
    /// values live in the directory path, so their columns are projected out (zero-copy).
    projection: Vec<usize>,
    changelog: bool,
    changelog_values: Option<ArrayRef>,
}

impl<W: std::io::Write + Send> ParquetEncoder<W> {
    pub(crate) fn new(
        output: W,
        full_schema: SchemaRef,
        partition_columns: &[usize],
        config_keys: &[String],
        config_values: &[String],
        changelog: bool,
    ) -> ParquetEncoder<W> {
        let config = EncoderConfig::parse(config_keys, config_values);
        let projection: Vec<usize> = (0..full_schema.fields().len())
            .filter(|index| !partition_columns.contains(index))
            .collect();
        let data_fields = projection
            .iter()
            .map(|&index| {
                let field = write_field(
                    full_schema.field(index),
                    config.timestamp_unit,
                    config.schema_shape,
                );
                if config.int96 {
                    int96_field(&field)
                } else {
                    field
                }
            })
            .collect::<Vec<_>>();
        let write_fields: Vec<Field> = if changelog {
            std::iter::once(Field::new(
                "_row_kind",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                false,
            ))
            .chain(data_fields)
            .collect()
        } else {
            data_fields
        };
        let write_schema = Arc::new(Schema::new(write_fields));
        // The encoder is configured from the logical table schema, but a changelog batch carries
        // one additional trailing system column. Cached-schema C Data imports must describe the
        // physical array exactly even though that column is not part of the table projection.
        let changelog_input_schema = changelog.then(|| {
            Arc::new(Schema::new(
                full_schema
                    .fields()
                    .iter()
                    .cloned()
                    .chain(std::iter::once(Arc::new(Field::new(
                        crate::changelog::ROW_KIND_COLUMN,
                        DataType::Int8,
                        false,
                    ))))
                    .collect::<Vec<_>>(),
            ))
        });
        let input_schema = full_schema.clone();

        let root_name = match config.schema_shape {
            SchemaShape::Flink | SchemaShape::Flink118 => "flink_schema",
            SchemaShape::Paimon => "paimon_schema",
        };
        let root = parquet::schema::types::Type::group_type_builder(root_name)
            .with_fields(
                write_schema
                    .fields()
                    .iter()
                    .map(|field| Arc::new(host_parquet_type(field, config.schema_shape)))
                    .collect(),
            )
            .build()
            .expect("failed to build parquet schema");
        let root = Arc::new(root);
        let has_int96 = parquet::schema::types::SchemaDescriptor::new(root.clone())
            .columns()
            .iter()
            .any(|column| column.physical_type() == parquet::basic::Type::INT96);
        let writer = if has_int96 {
            EncoderWriter::Int96(
                crate::int96_writer::Int96Writer::new(
                    output,
                    write_schema.clone(),
                    root,
                    config.writer_properties(),
                    config.block_size,
                )
                .expect("failed to create INT96 encoder"),
            )
        } else {
            let descriptor = parquet::schema::types::SchemaDescriptor::new(root);
            let options = parquet::arrow::arrow_writer::ArrowWriterOptions::new()
                .with_properties(config.writer_properties())
                .with_parquet_schema(descriptor)
                .with_skip_arrow_metadata(true);
            EncoderWriter::Arrow(
                parquet::arrow::ArrowWriter::try_new_with_options(
                    output,
                    write_schema.clone(),
                    options,
                )
                .expect("failed to create parquet encoder"),
            )
        };
        ParquetEncoder {
            writer: Some(writer),
            local_timestamps: config.local_timestamps,
            timestamp_converter: None,
            input_schema,
            changelog_input_schema,
            write_schema,
            projection,
            changelog,
            changelog_values: changelog
                .then(|| Arc::new(StringArray::from(vec!["+I", "-U", "+U", "-D"])) as ArrayRef),
        }
    }

    fn input_schema_for_columns(&self, columns: usize) -> &SchemaRef {
        if columns == self.input_schema.fields().len() {
            return &self.input_schema;
        }
        if let Some(changelog_schema) = &self.changelog_input_schema {
            if columns == changelog_schema.fields().len() {
                return changelog_schema;
            }
        }
        panic!(
            "Parquet input has {columns} columns; expected {}{}",
            self.input_schema.fields().len(),
            self.changelog_input_schema
                .as_ref()
                .map(|schema| format!(" or {} with row kind", schema.fields().len()))
                .unwrap_or_default()
        );
    }

    pub(crate) fn write(&mut self, batch: &RecordBatch) {
        assert!(
            !self.local_timestamps || self.timestamp_converter.is_some(),
            "local INT96 requires the host converter"
        );
        let mut columns = Vec::with_capacity(self.write_schema.fields().len());
        if self.changelog {
            columns.push(parquet_row_kinds(
                batch,
                self.changelog_values.as_ref().unwrap(),
            ));
        }
        columns.extend(
            self.projection
                .iter()
                .zip(
                    self.write_schema
                        .fields()
                        .iter()
                        .skip(usize::from(self.changelog)),
                )
                .map(|(&index, field)| {
                    convert_column_with_timestamp(
                        batch.column(index),
                        field.data_type(),
                        self.timestamp_converter.as_ref(),
                    )
                }),
        );
        let batch = RecordBatch::try_new(self.write_schema.clone(), columns)
            .expect("write batch did not match the write schema");
        self.writer
            .as_mut()
            .expect("parquet encoder already finished")
            .write(&batch)
            .expect("failed to write Arrow batch to parquet");
    }

    pub(crate) fn write_selected(&mut self, batch: &RecordBatch, selected_rows: &[usize]) {
        if selected_rows.is_empty() {
            self.write(batch);
            return;
        }
        let indices = UInt32Array::from(
            selected_rows
                .iter()
                .map(|&index| u32::try_from(index).expect("selected Arrow row exceeded u32"))
                .collect::<Vec<_>>(),
        );
        let columns = batch
            .columns()
            .iter()
            .map(|column| {
                take(column.as_ref(), &indices, None).expect("failed to gather Delta rows")
            })
            .collect();
        let selected = RecordBatch::try_new(batch.schema(), columns)
            .expect("selected Delta rows did not match the input schema");
        self.write(&selected);
    }

    pub(crate) fn write_with_variable_binary_schema(
        &mut self,
        batch: &RecordBatch,
        selected_rows: &[usize],
        row_offset: usize,
        row_count: Option<usize>,
    ) {
        let declared = self.input_schema_for_columns(batch.num_columns());
        for (field, column) in declared.fields().iter().zip(batch.columns()) {
            assert!(
                field.data_type() == column.data_type()
                    || matches!(
                        (field.data_type(), column.data_type()),
                        (DataType::FixedSizeBinary(_), DataType::Binary),
                    ),
                "unexpected Parquet input type for {}: {}",
                field.name(),
                column.data_type(),
            );
        }
        self.write_selected_range(batch, selected_rows, row_offset, row_count);
    }

    fn write_selected_range(
        &mut self,
        batch: &RecordBatch,
        selected_rows: &[usize],
        row_offset: usize,
        row_count: Option<usize>,
    ) {
        if !selected_rows.is_empty() {
            assert_eq!(
                row_offset, 0,
                "selected Parquet writes cannot also carry an offset"
            );
            assert!(
                row_count.is_none_or(|count| count == selected_rows.len()),
                "selected Parquet row count did not match the selection"
            );
            self.write_selected(batch, selected_rows);
            return;
        }
        let count = row_count.unwrap_or_else(|| batch.num_rows() - row_offset);
        assert!(
            row_offset + count <= batch.num_rows(),
            "Parquet row range exceeded the Arrow batch"
        );
        if row_offset == 0 && count == batch.num_rows() {
            self.write(batch);
        } else {
            self.write(&batch.slice(row_offset, count));
        }
    }

    fn estimated_bytes(&self) -> usize {
        let writer = self
            .writer
            .as_ref()
            .expect("parquet encoder already finished");
        writer.bytes_written() + writer.in_progress_size()
    }

    fn buffered_bytes(&self) -> usize {
        self.writer.as_ref().map_or(0, |writer| {
            writer.memory_size() + JniParquetOutput::CHUNK_BYTES
        })
    }

    /// Flushes the last row group and writes the footer into Flink's output stream.
    pub(crate) fn finish(&mut self) {
        let mut writer = self
            .writer
            .take()
            .expect("parquet encoder already finished");
        writer.finish().expect("failed to finish parquet file");
        // Keep the bridge flush explicit so sub-MiB files do not depend on ArrowWriter's internal
        // buffering details to emit their final JNI chunk.
        std::io::Write::flush(writer.inner_mut()).expect("failed to flush finished parquet output");
    }
}

/// Materializes the four-value Flink changelog tag as the first Parquet column. The native stream
/// carries it as a compact trailing i8 system column; an insert-only edge omits it entirely.
fn parquet_row_kinds(batch: &RecordBatch, values: &ArrayRef) -> ArrayRef {
    let keys = crate::changelog::row_kind_column(batch)
        .cloned()
        .unwrap_or_else(|| Int8Array::from(vec![0; batch.num_rows()]));
    assert!(
        keys.iter().flatten().all(|kind| (0..=3).contains(&kind)),
        "unsupported Flink row kind"
    );
    Arc::new(DictionaryArray::<Int8Type>::new(keys, values.clone()))
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_nativeBuildVersion<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jstring {
    crate::bridge::version_probe(env)
}

/// Creates a Parquet encoder for the sink: `schemaAddress` carries the full row schema through the
/// C Data Interface, `partitionColumns` the indices written to the path instead of the file, and
/// the key/value arrays the resolved writer settings. Returns an opaque handle.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_createParquetEncoder<'local>(
    env: JNIEnv<'local>,
    class: JClass<'local>,
    schema_address: jlong,
    partition_columns: JIntArray<'local>,
    config_keys: JObjectArray<'local>,
    config_values: JObjectArray<'local>,
    changelog: jboolean,
    output: JObject<'local>,
    chunk: JByteArray<'local>,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let schema = import_schema(schema_address);
        let partition_columns = read_columns(&env, &partition_columns);
        let keys = required_strings(&mut env, &config_keys);
        let values = required_strings(&mut env, &config_values);
        let output = JniParquetOutput::new(&mut env, output, chunk)
            .expect("failed to create parquet output bridge");
        let mut encoder = ParquetEncoder::new(
            output,
            schema,
            &partition_columns,
            &keys,
            &values,
            changelog != 0,
        );
        if encoder.local_timestamps {
            encoder.timestamp_converter = Some(LocalTimestampEncoder {
                vm: env.get_java_vm().expect("JVM"),
                class: env.new_global_ref(class).expect("Parquet defining class"),
            });
        }
        into_handle(encoder)
    })
}

fn required_strings(env: &mut JNIEnv, values: &JObjectArray) -> Vec<String> {
    read_strings(env, values)
        .into_iter()
        .map(|value| value.expect("config entry was null"))
        .collect()
}

/// Encodes an Arrow batch the JVM exported into the open Parquet stream behind `handle`.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_parquetEncoderWrite<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    selected_rows: JIntArray<'local>,
    row_offset: jint,
    row_count: jint,
) {
    crate::bridge::jni_guard(env, move |env| {
        let encoder = unsafe { &mut *(handle as *mut ParquetEncoder<JniParquetOutput>) };
        let columns = crate::bridge::record_batch_column_count(in_array_address);
        let batch = import_record_batch_with_schema(
            in_array_address,
            encoder.input_schema_for_columns(columns),
        );
        let selected_rows = read_columns(&env, &selected_rows);
        let row_offset = usize::try_from(row_offset).expect("negative Parquet row offset");
        let row_count = (row_count >= 0)
            .then(|| usize::try_from(row_count).expect("invalid Parquet row count"));
        encoder.write_selected_range(&batch, &selected_rows, row_offset, row_count);
    })
}

/// Imports the actual input layout when a declared fixed-width binary field carries raw bytes.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_parquetEncoderWriteWithSchema<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
    selected_rows: JIntArray<'local>,
    row_offset: jint,
    row_count: jint,
) {
    crate::bridge::jni_guard(env, move |env| {
        let encoder = unsafe { &mut *(handle as *mut ParquetEncoder<JniParquetOutput>) };
        let batch = crate::bridge::import_record_batch(in_array_address, in_schema_address);
        let selected_rows = read_columns(&env, &selected_rows);
        let row_offset = usize::try_from(row_offset).expect("negative Parquet row offset");
        let row_count = (row_count >= 0)
            .then(|| usize::try_from(row_count).expect("invalid Parquet row count"));
        encoder.write_with_variable_binary_schema(&batch, &selected_rows, row_offset, row_count);
    })
}

/// Returns the encoded bytes already written plus parquet-rs' estimate for the open row group.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_parquetEncoderEstimatedBytes<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let encoder = unsafe { &*(handle as *const ParquetEncoder<JniParquetOutput>) };
        jlong::try_from(encoder.estimated_bytes()).expect("Parquet byte estimate exceeded jlong")
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_parquetEncoderBufferedBytes(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, |_| {
        let encoder = unsafe { &*(handle as *const ParquetEncoder<JniParquetOutput>) };
        jlong::try_from(encoder.buffered_bytes()).expect("Parquet memory exceeded jlong")
    })
}

/// Flushes the last row group and writes the Parquet footer.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_parquetEncoderFinish<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let encoder = unsafe { &mut *(handle as *mut ParquetEncoder<JniParquetOutput>) };
        encoder.finish();
    })
}

/// Releases a Parquet encoder handle; also the abort path for a part file that never finished.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_closeParquetEncoder<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<ParquetEncoder<JniParquetOutput>>(handle));
    })
}

use streamfusion_bridge::partition::split_by_partition_columns;

/// Splits an Arrow batch the JVM exported by its partition-key columns and returns a handle to the
/// resulting groups, pulled one at a time with `nextPartitionSlice` and released with
/// `closePartitionSplit`.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_splitByPartitionColumns<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    partition_columns: JIntArray<'local>,
) -> jlong {
    crate::bridge::jni_guard(env, move |env| {
        let batch = import_record_batch(in_array_address, in_schema_address);
        let partition_columns = read_columns(&env, &partition_columns);
        let slices = split_by_partition_columns(&batch, &partition_columns);
        into_handle(PartitionSplit {
            slices: slices.into_iter().rev().collect(),
        })
    })
}

/// Per-partition groups awaiting export, in reverse so the JVM pulls them in first-seen order.
pub(crate) struct PartitionSplit {
    slices: Vec<RecordBatch>,
}

/// Exports the next partition group into the consumer-allocated C structs, returning false once
/// every group has been pulled.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_nextPartitionSlice<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) -> jboolean {
    crate::bridge::jni_guard(env, move |_env| {
        let split = unsafe { &mut *(handle as *mut PartitionSplit) };
        match split.slices.pop() {
            Some(slice) => {
                export_record_batch(slice, out_array_address, out_schema_address);
                1
            }
            None => 0,
        }
    })
}

/// Releases a partition split handle, dropping any groups the JVM did not pull.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_parquet_NativeParquet_closePartitionSplit<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<PartitionSplit>(handle));
    })
}

#[cfg(test)]
mod parquet_encoder_tests {
    use super::*;
    use arrow::array::{Date32Array, Time64MicrosecondArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::{ConvertedType, LogicalType, Repetition, Type as PhysicalType};

    /// Runs batches through an encoder and returns the complete encoded file.
    fn encode(
        schema: SchemaRef,
        partition_columns: &[usize],
        config: &[(&str, &str)],
        batches: &[RecordBatch],
    ) -> Vec<u8> {
        let keys: Vec<String> = config.iter().map(|(k, _)| k.to_string()).collect();
        let values: Vec<String> = config.iter().map(|(_, v)| v.to_string()).collect();
        let output = SharedBuffer::default();
        let mut encoder = ParquetEncoder::new(
            output.clone(),
            schema,
            partition_columns,
            &keys,
            &values,
            false,
        );
        for batch in batches {
            encoder.write(batch);
        }
        encoder.finish();
        let mut file = Vec::new();
        let mut chunk = [0u8; 61];
        loop {
            let n = output.drain_into(&mut chunk);
            if n == 0 {
                break;
            }
            file.extend_from_slice(&chunk[..n]);
        }
        file
    }

    #[test]
    fn byte_backed_strings_keep_the_host_logical_schema_and_raw_values() {
        use arrow::array::{BinaryArray, TimestampNanosecondArray};
        use parquet::column::reader::ColumnReader;
        use parquet::file::reader::FileReader;
        use parquet::file::serialized_reader::SerializedFileReader;

        let values: Vec<Option<&[u8]>> = vec![
            Some(&[0xff]),
            None,
            Some(&[]),
            Some(&[0xc3]),
            Some(&[0xc3, 0xa9]),
            Some(&[0, 0x41]),
        ];
        for int96 in [false, true] {
            let mut fields = vec![
                Field::new("text", DataType::Binary, true).with_metadata(
                    [
                        ("streamfusion.logical_string".into(), "1".into()),
                        ("PARQUET:field_id".into(), "7".into()),
                    ]
                    .into(),
                ),
                Field::new("bytes", DataType::Binary, true)
                    .with_metadata([("PARQUET:field_id".into(), "8".into())].into()),
            ];
            let mut columns = vec![
                Arc::new(BinaryArray::from(values.clone())) as ArrayRef,
                Arc::new(BinaryArray::from(values.clone())) as ArrayRef,
            ];
            if int96 {
                fields.push(
                    Field::new(
                        "ts",
                        DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                        true,
                    )
                    .with_metadata([(INT96_META_KEY.into(), "true".into())].into()),
                );
                columns.push(Arc::new(TimestampNanosecondArray::from(vec![
                    Some(-1);
                    values.len()
                ])));
            }
            let schema = Arc::new(Schema::new(fields));
            let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
            let bytes = encode(schema, &[], &[("schema.shape", "paimon")], &[batch]);
            let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
            let descriptor = reader.metadata().file_metadata().schema_descr();
            assert_eq!(
                descriptor.column(0).logical_type(),
                Some(LogicalType::String)
            );
            assert_eq!(descriptor.column(1).logical_type(), None);
            assert_eq!(descriptor.column(0).self_type().get_basic_info().id(), 7);
            assert_eq!(descriptor.column(1).self_type().get_basic_info().id(), 8);
            let group = reader.get_row_group(0).unwrap();
            for index in 0..2 {
                let ColumnReader::ByteArrayColumnReader(mut column) =
                    group.get_column_reader(index).unwrap()
                else {
                    panic!("expected BYTE_ARRAY")
                };
                let mut definitions = Vec::new();
                let mut actual = Vec::new();
                let (records, _, _) = column
                    .read_records(values.len(), Some(&mut definitions), None, &mut actual)
                    .unwrap();
                assert_eq!(records, values.len());
                assert_eq!(definitions, vec![1, 0, 1, 1, 1, 1]);
                assert_eq!(
                    actual.iter().map(|v| v.data()).collect::<Vec<_>>(),
                    values.iter().flatten().copied().collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn paimon_selects_int96_per_timestamp_leaf() {
        use arrow::array::{StructArray, TimestampMicrosecondArray, TimestampNanosecondArray};
        use arrow::datatypes::TimeUnit;
        let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            Some(-1),
            None,
            Some(123),
        ]));
        let nested = Field::new("ts9", nanos.data_type().clone(), true).with_metadata(
            [
                (INT96_META_KEY.into(), "true".into()),
                ("PARQUET:field_id".into(), "7".into()),
            ]
            .into(),
        );
        let row: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::new(nested)].into(),
            vec![nanos],
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts6",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("row", row.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(-1),
                    None,
                    Some(123),
                ])),
                row,
            ],
        )
        .unwrap();
        let (batches, metadata) = read_back(encode(
            schema,
            &[],
            &[("schema.shape", "paimon")],
            &[batch.clone()],
        ));
        let descriptor = metadata.file_metadata().schema_descr();
        assert_eq!(descriptor.column(0).physical_type(), PhysicalType::INT64);
        assert_eq!(descriptor.column(1).physical_type(), PhysicalType::INT96);
        assert_eq!(descriptor.column(1).self_type().get_basic_info().id(), 7);
        assert_eq!(batches[0].column(0), batch.column(0));
        let nested_values = |batch: &RecordBatch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .column(0)
                .clone()
        };
        assert_eq!(
            nested_values(&batches[0]).as_ref(),
            nested_values(&batch).as_ref()
        );
    }

    #[test]
    fn int96_mixed_columns_preserve_nested_levels_and_multiple_row_groups() {
        use arrow::array::{ListArray, StructArray, TimestampNanosecondArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        let ts = Arc::new(Field::new(
            "element",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
            true,
        ));
        let list_field = Arc::new(Field::new("times", DataType::List(ts.clone()), true));
        let timestamps: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            Some(123456789),
            None,
            Some(-1),
        ]));
        let list: ArrayRef = Arc::new(ListArray::new(
            ts,
            OffsetBuffer::new(vec![0, 0, 0, 3].into()),
            timestamps,
            Some(NullBuffer::from(vec![false, true, true])),
        ));
        let fields = vec![list_field].into();
        let column: ArrayRef = Arc::new(StructArray::new(fields, vec![list], None));
        let schema = Arc::new(Schema::new(vec![
            Field::new("nested", column.data_type().clone(), true),
            Field::new("id", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![column, Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let (actual, metadata) = read_back(encode(
            schema,
            &[],
            &[("timestamp.int96", "true"), ("block.size", "1")],
            &[batch.clone(), batch.clone()],
        ));
        assert_eq!(metadata.num_row_groups(), 2);
        assert_eq!(
            metadata
                .file_metadata()
                .schema_descr()
                .column(0)
                .physical_type(),
            PhysicalType::INT96
        );
        assert_eq!(actual.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
        let expected =
            arrow::compute::concat_batches(&batch.schema(), &[batch.clone(), batch]).unwrap();
        let actual = arrow::compute::concat_batches(&expected.schema(), &actual).unwrap();
        assert_eq!(actual, expected);
    }

    fn read_back(file: Vec<u8>) -> (Vec<RecordBatch>, parquet::file::metadata::ParquetMetaData) {
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file))
            .expect("encoder output was not a readable parquet file");
        let metadata = builder.metadata().as_ref().clone();
        let batches = builder
            .build()
            .expect("failed to build reader")
            .collect::<Result<Vec<_>, _>>()
            .expect("failed to read batches back");
        (batches, metadata)
    }

    #[test]
    fn arrow_writer_accepts_ranges_and_reports_rolling_metrics() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![10, 20, 30, 40]))],
        )
        .unwrap();
        let output = SharedBuffer::default();
        let mut encoder = ParquetEncoder::new(output.clone(), schema, &[], &[], &[], false);

        encoder.write_selected_range(&batch, &[], 1, Some(2));
        encoder.write_selected_range(&batch, &[], 0, None);

        assert!(encoder.estimated_bytes() > 0);
        encoder.finish();
        let mut file = Vec::new();
        let mut chunk = [0u8; 61];
        loop {
            let n = output.drain_into(&mut chunk);
            if n == 0 {
                break;
            }
            file.extend_from_slice(&chunk[..n]);
        }
        let (batches, _) = read_back(file);
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[20, 30, 10, 20, 30, 40]);
    }

    #[test]
    fn changelog_encoder_prepends_flink_row_kinds() {
        let data_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch_schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new(crate::changelog::ROW_KIND_COLUMN, DataType::Int8, false),
        ]));
        let batch = RecordBatch::try_new(
            batch_schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
                Arc::new(Int8Array::from(vec![0, 1, 2, 3])),
            ],
        )
        .unwrap();
        let output = SharedBuffer::default();
        let mut encoder = ParquetEncoder::new(output.clone(), data_schema, &[], &[], &[], true);
        assert_eq!(encoder.input_schema_for_columns(2), &batch.schema());
        encoder.write(&batch);
        encoder.finish();
        let mut file = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = output.drain_into(&mut chunk);
            if n == 0 {
                break;
            }
            file.extend_from_slice(&chunk[..n]);
        }

        let (batches, _) = read_back(file);
        assert_eq!(batches[0].schema().field(0).name(), "_row_kind");
        let kinds = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            kinds.iter().collect::<Vec<_>>(),
            vec![Some("+I"), Some("-U"), Some("+U"), Some("-D"),]
        );
    }

    #[test]
    fn changelog_encoder_accepts_insert_only_physical_batches() {
        let data_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            data_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![10, 20]))],
        )
        .unwrap();
        let output = SharedBuffer::default();
        let mut encoder = ParquetEncoder::new(output.clone(), data_schema, &[], &[], &[], true);
        assert_eq!(encoder.input_schema_for_columns(1), &batch.schema());
        encoder.write(&batch);
        encoder.finish();
        let mut file = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = output.drain_into(&mut chunk);
            if n == 0 {
                break;
            }
            file.extend_from_slice(&chunk[..n]);
        }

        let (batches, _) = read_back(file);
        let kinds = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            kinds.iter().collect::<Vec<_>>(),
            vec![Some("+I"), Some("+I")]
        );
    }

    #[test]
    fn selected_rows_are_gathered_once_in_native_order() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![10, 20, 30]))],
        )
        .unwrap();
        let output = SharedBuffer::default();
        let mut encoder = ParquetEncoder::new(output.clone(), schema, &[], &[], &[], false);
        encoder.write_selected(&batch, &[2, 0, 2]);
        encoder.finish();
        let mut file = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = output.drain_into(&mut chunk);
            if n == 0 {
                break;
            }
            file.extend_from_slice(&chunk[..n]);
        }

        let (batches, _) = read_back(file);
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[30, 10, 30]);
    }

    #[test]
    fn schema_descriptor_matches_flink_shape() {
        let mut map = arrow::array::MapBuilder::new(
            None,
            arrow::array::StringBuilder::new(),
            arrow::array::Int64Builder::new(),
        );
        map.keys().append_value("x");
        map.values().append_value(10);
        map.append(true).unwrap();
        let map = map.finish();
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i8", DataType::Int8, true),
            Field::new("i16", DataType::Int16, false),
            Field::new("small_dec", DataType::Decimal128(5, 2), true),
            Field::new("large_dec", DataType::Decimal128(38, 10), true),
            Field::new("d", DataType::Date32, true),
            Field::new(
                "t",
                DataType::Time64(arrow::datatypes::TimeUnit::Microsecond),
                true,
            ),
            Field::new(
                "ts",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                true,
            ),
            Field::new("attrs", map.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BooleanArray::from(vec![Some(true)])),
                Arc::new(Int8Array::from(vec![Some(1i8)])),
                Arc::new(Int16Array::from(vec![2i16])),
                Arc::new(
                    Decimal128Array::from(vec![Some(12345i128)])
                        .with_precision_and_scale(5, 2)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from(vec![Some(1i128 << 100)])
                        .with_precision_and_scale(38, 10)
                        .unwrap(),
                ),
                Arc::new(Date32Array::from(vec![Some(19000)])),
                Arc::new(Time64MicrosecondArray::from(vec![Some(1_500i64)])),
                Arc::new(TimestampNanosecondArray::from(vec![Some(1_000_000_000i64)])),
                Arc::new(map),
            ],
        )
        .unwrap();
        let file = encode(schema, &[], &[], &[batch]);
        let (_, metadata) = read_back(file);

        let descriptor = metadata.file_metadata().schema_descr();
        assert_eq!(descriptor.root_schema().name(), "flink_schema");
        // No embedded Arrow schema: the forced descriptor is the only source of truth, as in Flink.
        assert!(metadata.file_metadata().key_value_metadata().is_none());

        let leaf = |index: usize| descriptor.column(index).self_type_ptr();
        assert_eq!(leaf(0).get_physical_type(), PhysicalType::BOOLEAN);
        assert_eq!(
            leaf(1).get_basic_info().converted_type(),
            ConvertedType::INT_8
        );
        assert_eq!(leaf(2).get_basic_info().repetition(), Repetition::REQUIRED);
        // Flink writes every decimal as minimal-length FIXED_LEN_BYTE_ARRAY, never INT32/INT64.
        let small_dec = leaf(3);
        assert_eq!(
            small_dec.get_physical_type(),
            PhysicalType::FIXED_LEN_BYTE_ARRAY
        );
        match small_dec.as_ref() {
            parquet::schema::types::Type::PrimitiveType { type_length, .. } => {
                assert_eq!(*type_length, 3)
            }
            _ => panic!("expected primitive"),
        }
        let large_dec = leaf(4);
        assert_eq!(
            large_dec.get_physical_type(),
            PhysicalType::FIXED_LEN_BYTE_ARRAY
        );
        match large_dec.as_ref() {
            parquet::schema::types::Type::PrimitiveType { type_length, .. } => {
                assert_eq!(*type_length, 16)
            }
            _ => panic!("expected primitive"),
        }
        assert_eq!(
            leaf(5).get_basic_info().logical_type_ref(),
            Some(&LogicalType::Date)
        );
        assert_eq!(
            leaf(6).get_basic_info().logical_type_ref(),
            Some(&LogicalType::Time {
                is_adjusted_to_u_t_c: true,
                unit: parquet::basic::TimeUnit::MILLIS
            })
        );
        assert_eq!(leaf(6).get_physical_type(), PhysicalType::INT32);
        assert_eq!(
            leaf(7).get_basic_info().logical_type_ref(),
            Some(&LogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: parquet::basic::TimeUnit::MICROS
            })
        );
        let attrs = &descriptor.root_schema().get_fields()[8];
        assert_eq!(
            attrs.get_basic_info().logical_type_ref(),
            Some(&LogicalType::Map)
        );
        let entries = &attrs.get_fields()[0];
        assert_eq!(entries.name(), "key_value");
        assert_eq!(entries.get_basic_info().repetition(), Repetition::REPEATED);
        assert_eq!(
            entries.get_basic_info().converted_type(),
            ConvertedType::MAP_KEY_VALUE
        );
        assert_eq!(leaf(8).name(), "key");
        assert_eq!(leaf(8).get_basic_info().repetition(), Repetition::REQUIRED);
        assert_eq!(leaf(9).name(), "value");
        assert_eq!(leaf(9).get_basic_info().repetition(), Repetition::OPTIONAL);
    }

    #[test]
    fn schema_descriptor_matches_paimon_shape() {
        let with_meta = |field: Field, pairs: &[(&str, &str)]| {
            field.with_metadata(
                pairs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            )
        };
        let element = with_meta(
            Field::new("item", DataType::Int32, true),
            &[(parquet::arrow::PARQUET_FIELD_ID_META_KEY, "536871936")],
        );
        let schema = Arc::new(Schema::new(vec![
            with_meta(
                Field::new("small_dec", DataType::Decimal128(5, 2), true),
                &[(parquet::arrow::PARQUET_FIELD_ID_META_KEY, "0")],
            ),
            with_meta(
                Field::new("mid_dec", DataType::Decimal128(15, 4), true),
                &[(parquet::arrow::PARQUET_FIELD_ID_META_KEY, "1")],
            ),
            with_meta(
                Field::new("large_dec", DataType::Decimal128(38, 10), true),
                &[(parquet::arrow::PARQUET_FIELD_ID_META_KEY, "2")],
            ),
            with_meta(
                Field::new(
                    "ts3",
                    DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                    true,
                ),
                &[
                    (parquet::arrow::PARQUET_FIELD_ID_META_KEY, "3"),
                    (TIMESTAMP_UNIT_META_KEY, "millis"),
                ],
            ),
            with_meta(
                Field::new(
                    "ts6",
                    DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                    true,
                ),
                &[
                    (parquet::arrow::PARQUET_FIELD_ID_META_KEY, "4"),
                    (TIMESTAMP_UNIT_META_KEY, "micros"),
                ],
            ),
            with_meta(
                Field::new("arr", DataType::List(Arc::new(element.clone())), true),
                &[(parquet::arrow::PARQUET_FIELD_ID_META_KEY, "5")],
            ),
        ]));
        let list = {
            let mut builder = arrow::array::ListBuilder::new(arrow::array::Int32Builder::new())
                .with_field(Arc::new(element));
            builder.values().append_value(7);
            builder.append(true);
            builder.finish()
        };
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(
                    Decimal128Array::from(vec![Some(12345i128)])
                        .with_precision_and_scale(5, 2)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from(vec![Some(123_456_789_012_345i128)])
                        .with_precision_and_scale(15, 4)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from(vec![Some(1i128 << 100)])
                        .with_precision_and_scale(38, 10)
                        .unwrap(),
                ),
                Arc::new(TimestampNanosecondArray::from(vec![Some(1_500_000_000i64)])),
                Arc::new(TimestampNanosecondArray::from(vec![Some(1_500_000_000i64)])),
                Arc::new(list),
            ],
        )
        .unwrap();
        use arrow::array::AsArray;
        let file = encode(schema, &[], &[("schema.shape", "paimon")], &[batch]);
        let (batches, metadata) = read_back(file);

        let descriptor = metadata.file_metadata().schema_descr();
        assert_eq!(descriptor.root_schema().name(), "paimon_schema");
        let leaf = |index: usize| descriptor.column(index).self_type_ptr();
        // Paimon lays decimals out by precision instead of Flink's always-FIXED rule.
        assert_eq!(leaf(0).get_physical_type(), PhysicalType::INT32);
        assert_eq!(leaf(1).get_physical_type(), PhysicalType::INT64);
        assert_eq!(
            leaf(2).get_physical_type(),
            PhysicalType::FIXED_LEN_BYTE_ARRAY
        );
        assert_eq!(leaf(0).get_basic_info().id(), 0);
        assert_eq!(leaf(2).get_basic_info().id(), 2);
        // Per-column INT64 units follow the field's own precision metadata, not one global unit.
        assert_eq!(
            leaf(3).get_basic_info().logical_type_ref(),
            Some(&LogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: parquet::basic::TimeUnit::MILLIS
            })
        );
        assert_eq!(
            leaf(4).get_basic_info().logical_type_ref(),
            Some(&LogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: parquet::basic::TimeUnit::MICROS
            })
        );
        let ts3 = batches[0]
            .column(3)
            .as_primitive::<arrow::datatypes::TimestampMillisecondType>();
        let ts6 = batches[0]
            .column(4)
            .as_primitive::<arrow::datatypes::TimestampMicrosecondType>();
        assert_eq!(ts3.value(0), 1_500);
        assert_eq!(ts6.value(0), 1_500_000);
        // Nested ids: the list group keeps the column id and the element carries Paimon's
        // derived structured-type id.
        let arr = descriptor.root_schema().get_fields()[5].clone();
        assert_eq!(arr.get_basic_info().id(), 5);
        assert_eq!(leaf(5).name(), "element");
        assert_eq!(leaf(5).get_basic_info().id(), 536_871_936);
    }

    #[test]
    fn flink118_map_key_nullability_survives_nested_roundtrips() {
        for nullable_keys in [false, true] {
            for nested in [false, true] {
                let mut map = arrow::array::MapBuilder::new(
                    None,
                    arrow::array::StringBuilder::new(),
                    arrow::array::Int64Builder::new(),
                );
                map.keys().append_value("x");
                map.values().append_value(10);
                map.keys().append_value("y");
                map.values().append_null();
                map.append(true).unwrap();
                map.append(true).unwrap();
                map.append(false).unwrap();
                let map = map.finish();
                let field = Field::new("attrs", map.data_type().clone(), true).with_metadata(
                    std::collections::HashMap::from([(
                        "streamfusion:parquet_nullable_map_key".into(),
                        nullable_keys.to_string(),
                    )]),
                );
                let (field, column): (Field, ArrayRef) = if nested {
                    let fields: Fields = vec![Arc::new(field)].into();
                    let array =
                        arrow::array::StructArray::new(fields.clone(), vec![Arc::new(map)], None);
                    (
                        Field::new("outer", DataType::Struct(fields), true),
                        Arc::new(array),
                    )
                } else {
                    (field, Arc::new(map))
                };
                let schema = Arc::new(Schema::new(vec![field]));
                let batch = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
                let bytes = encode(schema, &[], &[("schema.shape", "flink1.18")], &[batch]);
                let reader =
                    ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
                assert_eq!(
                    reader
                        .metadata()
                        .file_metadata()
                        .schema_descr()
                        .column(0)
                        .self_type()
                        .get_basic_info()
                        .repetition(),
                    if nullable_keys {
                        Repetition::OPTIONAL
                    } else {
                        Repetition::REQUIRED
                    }
                );
                let batches = reader
                    .build()
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
                let column = if nested {
                    batches[0]
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::StructArray>()
                        .unwrap()
                        .column(0)
                } else {
                    batches[0].column(0)
                };
                let map = column
                    .as_any()
                    .downcast_ref::<arrow::array::MapArray>()
                    .unwrap();
                let keys = map
                    .keys()
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .unwrap();
                assert_eq!(keys.null_count(), 0);
                assert_eq!(keys.value(0), "x");
                assert_eq!(keys.value(1), "y");
                assert!(map.values().is_null(1));
                assert_eq!(map.value_length(1), 0);
                assert!(map.is_null(2));
            }
        }
    }

    #[test]
    fn host_map_groups_carry_the_legacy_map_key_value_annotation() {
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Int64, true)),
                ]
                .into(),
            ),
            false,
        ));
        let field = Field::new("attrs", DataType::Map(entries, false), true);
        let repeated_of = |shape: SchemaShape| {
            host_parquet_type(&field, shape).get_fields()[0]
                .get_basic_info()
                .converted_type()
        };
        assert_eq!(
            repeated_of(SchemaShape::Paimon),
            ConvertedType::MAP_KEY_VALUE
        );
        assert_eq!(
            repeated_of(SchemaShape::Flink),
            ConvertedType::MAP_KEY_VALUE
        );
    }

    #[test]
    fn fixed_binary_uses_host_byte_arrays_with_nested_nulls_and_slices() {
        use arrow::array::{BinaryArray, FixedSizeBinaryArray, StructArray};
        let field = Arc::new(Field::new("bin", DataType::FixedSizeBinary(2), true));
        let binary: ArrayRef = Arc::new(FixedSizeBinaryArray::from(vec![
            Some(&[1u8, 2][..]),
            Some(&[128u8, 255][..]),
            None,
            Some(&[0u8, 255][..]),
        ]));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(field.clone(), binary.clone())]));
        let schema = Arc::new(Schema::new(vec![
            field.as_ref().clone(),
            Field::new("nested", nested.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![binary, nested])
            .unwrap()
            .slice(1, 3);
        for shape in ["flink", "paimon"] {
            let (batches, metadata) = read_back(encode(
                schema.clone(),
                &[],
                &[("schema.shape", shape)],
                &[batch.clone()],
            ));
            for leaf in metadata.file_metadata().schema_descr().columns() {
                assert_eq!(leaf.physical_type(), PhysicalType::BYTE_ARRAY);
            }
            let nested = batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            for column in [batches[0].column(0), nested.column(0)] {
                let binary = column.as_any().downcast_ref::<BinaryArray>().unwrap();
                assert_eq!(
                    binary.iter().collect::<Vec<_>>(),
                    vec![Some(&[128u8, 255][..]), None, Some(&[0u8, 255][..])]
                );
            }
        }
    }

    #[test]
    fn timestamp_timezone_controls_parquet_utc_adjustment() {
        let instant = host_parquet_type(
            &Field::new(
                "instant",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            SchemaShape::Flink,
        );
        let local = host_parquet_type(
            &Field::new(
                "local",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                true,
            ),
            SchemaShape::Flink,
        );
        assert_eq!(
            instant.get_basic_info().logical_type_ref(),
            Some(&LogicalType::Timestamp {
                is_adjusted_to_u_t_c: true,
                unit: parquet::basic::TimeUnit::MICROS,
            })
        );
        assert_eq!(
            local.get_basic_info().logical_type_ref(),
            Some(&LogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: parquet::basic::TimeUnit::MICROS,
            })
        );
    }

    #[test]
    fn nested_struct_list_and_map_roundtrip_with_flink_schema() {
        use arrow::array::{ListArray, MapArray, StructArray};

        let timestamp = DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None);
        let struct_fields = vec![
            Arc::new(Field::new("name", DataType::Utf8, true)),
            Arc::new(Field::new("created", timestamp.clone(), true)),
        ];
        let list_element = Arc::new(Field::new("element", DataType::Int32, true));
        let map_entry_fields = vec![
            Arc::new(Field::new("key", DataType::Utf8, false)),
            Arc::new(Field::new("value", timestamp.clone(), true)),
        ];
        let map_entry = Arc::new(Field::new(
            "entries",
            DataType::Struct(map_entry_fields.clone().into()),
            false,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "details",
                DataType::Struct(struct_fields.clone().into()),
                true,
            ),
            Field::new("values", DataType::List(list_element.clone()), true),
            Field::new("times", DataType::Map(map_entry.clone(), false), true),
        ]));

        let details = StructArray::new(
            struct_fields.into(),
            vec![
                Arc::new(StringArray::from(vec![Some("first"), None])) as ArrayRef,
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(-1_500),
                    Some(2_500),
                ])) as ArrayRef,
            ],
            None,
        );
        let values = ListArray::new(
            list_element,
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
            None,
        );
        let entries = StructArray::new(
            map_entry_fields.into(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(-1_500),
                    Some(2_500),
                ])) as ArrayRef,
            ],
            None,
        );
        let times = MapArray::new(
            map_entry,
            OffsetBuffer::new(vec![0, 1, 2].into()),
            entries,
            None,
            false,
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(details), Arc::new(values), Arc::new(times)],
        )
        .unwrap();

        let file = encode(schema, &[], &[("timestamp.unit", "micros")], &[batch]);
        let (read, metadata) = read_back(file);
        let descriptor = metadata.file_metadata().schema_descr();
        assert_eq!(descriptor.num_columns(), 5);
        assert_eq!(descriptor.column(0).path().string(), "details.name");
        assert_eq!(descriptor.column(1).path().string(), "details.created");
        assert_eq!(descriptor.column(2).path().string(), "values.list.element");
        assert_eq!(descriptor.column(3).path().string(), "times.key_value.key");
        assert_eq!(
            descriptor.column(4).path().string(),
            "times.key_value.value"
        );

        let details = read[0]
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let created = details
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(created.values(), &[-2, 2]);
    }

    #[test]
    fn timestamp_units_floor_pre_epoch_values() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
            true,
        )]));
        // -1.5ms before the epoch: Flink's TimestampData(millis=-2, nanoOfMilli=500_000) floors to
        // -2ms and -1500us; truncation toward zero would give -1 and -1500 respectively.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(TimestampNanosecondArray::from(vec![Some(
                -1_500_000i64,
            )]))],
        )
        .unwrap();

        let (batches, _) = read_back(encode(
            schema.clone(),
            &[],
            &[("timestamp.unit", "millis")],
            &[batch.clone()],
        ));
        let millis = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(millis.value(0), -2);

        let (batches, _) = read_back(encode(
            schema.clone(),
            &[],
            &[("timestamp.unit", "micros")],
            &[batch.clone()],
        ));
        let micros = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(micros.value(0), -1_500);

        let (batches, _) = read_back(encode(
            schema,
            &[],
            &[("timestamp.unit", "nanos")],
            &[batch],
        ));
        let nanos = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(nanos.value(0), -1_500_000);
    }

    #[test]
    fn decimal_values_roundtrip_through_flba() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("small", DataType::Decimal128(5, 2), true),
            Field::new("large", DataType::Decimal128(20, 0), true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(
                    Decimal128Array::from(vec![Some(-12345i128), None, Some(99999i128)])
                        .with_precision_and_scale(5, 2)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from(vec![Some(-(1i128 << 64)), Some(1i128 << 64), None])
                        .with_precision_and_scale(20, 0)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let (batches, _) = read_back(encode(schema, &[], &[], &[batch]));
        let small = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(small.value(0), -12345);
        assert!(small.is_null(1));
        assert_eq!(small.value(2), 99999);
        let large = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(large.value(0), -(1i128 << 64));
        assert_eq!(large.value(1), 1i128 << 64);
        assert!(large.is_null(2));
    }

    #[test]
    fn time_narrows_to_millis_int32() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Time64(arrow::datatypes::TimeUnit::Microsecond),
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Time64MicrosecondArray::from(vec![
                Some(1_999i64),
                None,
            ]))],
        )
        .unwrap();
        let (batches, _) = read_back(encode(schema, &[], &[], &[batch]));
        let times = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Time32MillisecondArray>()
            .unwrap();
        assert_eq!(times.value(0), 1);
        assert!(times.is_null(1));
    }

    #[test]
    fn compression_defaults_snappy_and_honors_zstd_level() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from((0..1000).collect::<Vec<i64>>()))],
        )
        .unwrap();

        let (_, metadata) = read_back(encode(schema.clone(), &[], &[], &[batch.clone()]));
        assert_eq!(
            metadata.row_group(0).column(0).compression(),
            parquet::basic::Compression::SNAPPY
        );

        let (_, metadata) = read_back(encode(
            schema,
            &[],
            &[("compression", "ZSTD"), ("compression.zstd.level", "7")],
            &[batch],
        ));
        // The footer records only the codec; levels are asserted on the parsed config below.
        assert!(matches!(
            metadata.row_group(0).column(0).compression(),
            parquet::basic::Compression::ZSTD(_)
        ));

        let config = EncoderConfig::parse(
            &["compression".into(), "compression.zstd.level".into()],
            &["ZSTD".into(), "7".into()],
        );
        assert_eq!(
            config.compression,
            parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::try_new(7).unwrap())
        );
        // Unset levels resolve to the Flink-effective defaults (zstd 3, gzip 6), not parquet-rs's.
        let config = EncoderConfig::parse(&["compression".into()], &["ZSTD".into()]);
        assert_eq!(
            config.compression,
            parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::try_new(3).unwrap())
        );
        let config = EncoderConfig::parse(&["compression".into()], &["GZIP".into()]);
        assert_eq!(
            config.compression,
            parquet::basic::Compression::GZIP(parquet::basic::GzipLevel::try_new(6).unwrap())
        );
    }

    #[test]
    fn row_groups_split_by_bytes_not_rows() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
        // The byte limit engages once buffered rows exist to estimate row width from, i.e. from the
        // second batch onward — the streaming sink always feeds a stream of batches, so split the
        // rows the way the operator would.
        let batches: Vec<RecordBatch> = (0..20)
            .map(|chunk| {
                let values: Vec<String> = (chunk * 1000..(chunk + 1) * 1000)
                    .map(|i| format!("row-{i}-padding-padding"))
                    .collect();
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(StringArray::from(
                        values.iter().map(String::as_str).collect::<Vec<_>>(),
                    ))],
                )
                .unwrap()
            })
            .collect();
        // A tiny block size must split; the parquet-rs default 1M-row cap must not be the trigger.
        let (read, metadata) = read_back(encode(
            schema.clone(),
            &[],
            &[("block.size", "65536"), ("enable.dictionary", "false")],
            &batches,
        ));
        assert!(
            metadata.num_row_groups() > 1,
            "expected byte-driven row group splits"
        );
        assert_eq!(
            read.iter().map(RecordBatch::num_rows).sum::<usize>(),
            20_000
        );

        let (_, metadata) = read_back(encode(schema, &[], &[], &batches));
        assert_eq!(metadata.num_row_groups(), 1);
    }

    #[test]
    fn partition_columns_are_projected_out() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("p", DataType::Utf8, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(1)])),
                Arc::new(StringArray::from(vec![Some("part")])),
                Arc::new(Int64Array::from(vec![Some(2i64)])),
            ],
        )
        .unwrap();
        let (batches, metadata) = read_back(encode(schema, &[1], &[], &[batch]));
        assert_eq!(metadata.file_metadata().schema_descr().num_columns(), 2);
        assert_eq!(batches[0].schema().field(0).name(), "a");
        assert_eq!(batches[0].schema().field(1).name(), "b");
    }

    #[test]
    fn empty_file_is_valid_parquet() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, true)]));
        let (batches, metadata) = read_back(encode(schema, &[], &[], &[]));
        assert!(batches.is_empty());
        assert_eq!(metadata.file_metadata().num_rows(), 0);
    }

    #[test]
    fn statistics_match_parquet_mr_defaults() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let long_value = "x".repeat(200);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                Some(long_value.as_str()),
                Some("a"),
            ]))],
        )
        .unwrap();
        let (_, metadata) = read_back(encode(schema, &[], &[], &[batch]));
        let column = metadata.row_group(0).column(0);
        let statistics = column.statistics().expect("chunk statistics missing");
        // parquet-mr leaves chunk-level min/max untruncated; parquet-rs would truncate to 64 bytes
        // by default, so the 200-byte max must have survived intact.
        assert_eq!(statistics.max_bytes_opt().expect("max missing").len(), 200);
    }
}

#[cfg(test)]
mod partition_split_tests {
    use super::*;

    fn batch(keys: Vec<Option<&str>>, values: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, true),
                Field::new("v", DataType::Int32, false),
            ])),
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .unwrap()
    }

    fn key_of(slice: &RecordBatch, row: usize) -> Option<String> {
        let keys = slice
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        if keys.is_null(row) {
            None
        } else {
            Some(keys.value(row).to_string())
        }
    }

    #[test]
    fn groups_in_first_seen_order_with_null_key_group() {
        let batch = batch(
            vec![Some("b"), None, Some("a"), Some("b"), None, Some("b")],
            vec![1, 2, 3, 4, 5, 6],
        );
        let slices = split_by_partition_columns(&batch, &[0]);
        assert_eq!(slices.len(), 3);

        assert_eq!(key_of(&slices[0], 0), Some("b".to_string()));
        let values = slices[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.values(), &[1, 4, 6]);

        assert_eq!(key_of(&slices[1], 0), None);
        let values = slices[1]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.values(), &[2, 5]);

        assert_eq!(key_of(&slices[2], 0), Some("a".to_string()));
        let values = slices[2]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.values(), &[3]);

        // Every group is single-keyed: the JVM routes each slice by its row 0.
        for slice in &slices {
            for row in 1..slice.num_rows() {
                assert_eq!(key_of(slice, row), key_of(slice, 0));
            }
        }
    }

    #[test]
    fn multi_column_keys_group_together() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k1", DataType::Utf8, true),
                Field::new("k2", DataType::Int32, false),
                Field::new("v", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("x"),
                    Some("x"),
                    Some("y"),
                    Some("x"),
                ])),
                Arc::new(Int32Array::from(vec![1, 2, 1, 1])),
                Arc::new(Int64Array::from(vec![10i64, 20, 30, 40])),
            ],
        )
        .unwrap();
        let slices = split_by_partition_columns(&batch, &[0, 1]);
        assert_eq!(slices.len(), 3);
        let values = slices[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[10, 40]); // (x, 1)
        let values = slices[1]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[20]); // (x, 2)
        let values = slices[2]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[30]); // (y, 1)
    }

    #[test]
    fn single_key_batch_passes_through_unpermuted() {
        let source = batch(vec![Some("only"), Some("only")], vec![1, 2]);
        let slices = split_by_partition_columns(&source, &[0]);
        assert_eq!(slices.len(), 1);
        // The fast path must hand back the same underlying buffers, not a permuted copy.
        assert_eq!(
            source.column(1).to_data().buffers()[0].as_ptr(),
            slices[0].column(1).to_data().buffers()[0].as_ptr()
        );
        assert_eq!(slices[0].num_rows(), 2);
    }

    #[test]
    fn sliced_groups_encode_correctly() {
        // A permuted group is a sliced batch (nonzero offset); it must encode into a parquet file
        // whose rows are exactly the group's, proving the slice survives the encoder path.
        let source = batch(vec![Some("b"), Some("a"), Some("b")], vec![1, 2, 3]);
        let slices = split_by_partition_columns(&source, &[0]);
        let output = SharedBuffer::default();
        let mut encoder =
            ParquetEncoder::new(output.clone(), source.schema(), &[0], &[], &[], false);
        encoder.write(&slices[1]);
        encoder.finish();
        let mut file = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = output.drain_into(&mut chunk);
            if n == 0 {
                break;
            }
            file.extend_from_slice(&chunk[..n]);
        }
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            bytes::Bytes::from(file),
        )
        .unwrap()
        .build()
        .unwrap();
        let read: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
        assert_eq!(read[0].num_columns(), 1);
        let values = read[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.values(), &[2]);
    }
}
