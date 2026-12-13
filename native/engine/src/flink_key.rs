use crate::*;
use arrow::array::{
    BinaryArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Int8Array, LargeBinaryArray,
    LargeListArray, LargeStringArray, ListArray, MapArray, StringArray, StructArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
};
use arrow::datatypes::TimeUnit;
use streamfusion_bridge::nested_row_kind_index;
use streamfusion_bridge::timestamp::{is_timestamp, TimestampColumn, TimestampValue};

const DEFAULT_SEED: u32 = 42;
const MAX_INLINE_BYTES: usize = 7;
const STOCK_KEY_PROJECTION: i32 = i32::MIN;

pub(crate) fn binary_row_payload(data_type: &DataType) -> bool {
    let field = |field: &Field| {
        field
            .metadata()
            .get("streamfusion.nested-row-binary")
            .is_some_and(|value| value == "1")
            || binary_row_payload(field.data_type())
    };
    match data_type {
        DataType::Struct(fields) => fields.iter().any(|child| field(child)),
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => field(child),
        _ => false,
    }
}

pub(crate) fn represented_string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Struct(fields)
        if (2..=3).contains(&fields.len())
            && fields[0].name() == "utf8" && fields[0].data_type() == &DataType::Utf8
            && fields[0].metadata().get("streamfusion.nested-string").is_some_and(|v| v == "1")
            && fields[1].name() == "java" && matches!(fields[1].data_type(), DataType::List(_)))
}

/// A decodable Arrow key must not distinguish optional transports for the same stock ROW bytes.
pub(crate) fn stock_row_key_columns(
    batch: &RecordBatch,
    key_columns: &[usize],
    timestamp_precisions: &[i32],
) -> Option<Vec<ArrayRef>> {
    if timestamp_precisions.first() != Some(&STOCK_KEY_PROJECTION)
        || !key_columns
            .iter()
            .any(|&column| row_binary_field(batch.column(column).data_type()).is_some())
    {
        return None;
    }
    let encoder = BinaryRowBatchEncoder::new(batch, key_columns, timestamp_precisions);
    Some(
        encoder
            .columns
            .iter()
            .zip(&encoder.schemas)
            .map(|(&column, schema)| {
                let Some(binary) = row_binary_field(column.data_type()) else {
                    return column.clone();
                };
                let row = column
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("represented ROW key");
                let existing = row
                    .column(binary)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                let missing = existing.null_count() != 0
                    && (0..row.len()).any(|index| !row.is_null(index) && existing.is_null(index));
                let owned = if missing {
                    Arc::new(BinaryArray::from_iter((0..row.len()).map(|index| {
                        (!row.is_null(index)).then(|| encode_struct(row, index, schema))
                    }))) as ArrayRef
                } else {
                    row.column(binary).clone()
                };
                let mut normalized = clear_row_transports(row);
                normalized[binary] = owned;
                canonical_row_transport_fields(&represented_row(row, column, normalized))
            })
            .collect(),
    )
}

pub(crate) fn stock_row_key_types(schema: &Schema, key_columns: &[usize]) -> Vec<DataType> {
    key_columns
        .iter()
        .map(|&index| {
            let data_type = schema.field(index).data_type();
            if row_binary_field(data_type).is_some() {
                canonical_row_transport_fields(&new_empty_array(data_type))
                    .data_type()
                    .clone()
            } else {
                data_type.clone()
            }
        })
        .collect()
}

fn represented_row(row: &StructArray, original: &ArrayRef, columns: Vec<ArrayRef>) -> ArrayRef {
    if columns
        .iter()
        .zip(row.columns())
        .all(|(left, right)| Arc::ptr_eq(left, right))
    {
        original.clone()
    } else {
        Arc::new(StructArray::new(
            row.fields().clone(),
            columns,
            row.nulls().cloned(),
        ))
    }
}

fn row_binary_field(data_type: &DataType) -> Option<usize> {
    let DataType::Struct(fields) = data_type else {
        return None;
    };
    fields.iter().position(|field| {
        field
            .metadata()
            .get("streamfusion.nested-row-binary")
            .is_some_and(|value| value == "1")
    })
}

// The outer owned ROW retains these bytes; nested transports must not create another key.
fn clear_row_transports(row: &StructArray) -> Vec<ArrayRef> {
    let string = represented_string(row.data_type());
    row.fields()
        .iter()
        .zip(row.columns())
        .enumerate()
        .map(|(index, (field, column))| {
            if string && index > 0
                || field
                    .metadata()
                    .get("streamfusion.nested-row-binary")
                    .is_some_and(|value| value == "1")
            {
                if column.null_count() == row.len() {
                    column.clone()
                } else {
                    new_null_array(field.data_type(), row.len())
                }
            } else if field
                .metadata()
                .get("streamfusion.nested-row-kind")
                .is_some_and(|value| value == "1")
            {
                let kinds = column.as_any().downcast_ref::<Int8Array>().unwrap();
                if kinds.iter().flatten().any(|kind| kind & !3 != 0) {
                    Arc::new(Int8Array::from_iter(
                        kinds.iter().map(|kind| kind.map(|kind| kind & 3)),
                    )) as ArrayRef
                } else {
                    column.clone()
                }
            } else if let Some(child) = column.as_any().downcast_ref::<StructArray>() {
                if represented_string(child.data_type())
                    || row_binary_field(child.data_type()).is_some()
                {
                    represented_row(child, column, clear_row_transports(child))
                } else {
                    column.clone()
                }
            } else {
                column.clone()
            }
        })
        .collect()
}

pub(crate) fn represented_element(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Struct(fields)
        if fields.len() == 2 && fields[0].name() == "value"
            && fields[1].metadata().get("streamfusion.array-element").is_some_and(|v| v == "1"))
}

/// The logical shape of one key field. Arrow supplies the physical type tree; the parallel
/// precision stream supplies the one detail Arrow loses: Flink timestamp precision.
struct KeyTypeSchema {
    timestamp_precision: i32,
    projected: bool,
    children: Vec<KeyTypeSchema>,
    row_kind: Option<usize>,
    map_list: bool,
}

fn key_type_schema(field: &Field, precisions: &[i32], cursor: &mut usize) -> KeyTypeSchema {
    let data_type = field.data_type();
    let map_list = field
        .metadata()
        .get("streamfusion.map-list")
        .is_some_and(|s| s == "1")
        || matches!(data_type, DataType::List(child) | DataType::LargeList(child) if child.metadata().get("streamfusion.map-list").is_some_and(|s| s == "1"));
    if represented_element(data_type) {
        let DataType::Struct(fields) = data_type else {
            unreachable!()
        };
        return key_type_schema(&fields[0], precisions, cursor);
    }
    let row_kind = match data_type {
        DataType::Struct(fields) => nested_row_kind_index(fields),
        _ => None,
    };
    let timestamp_precision = *precisions
        .get(*cursor)
        .expect("missing Flink key type descriptor");
    *cursor += 1;
    let children = match data_type {
        _ if is_timestamp(data_type) || represented_string(data_type) => Vec::new(),
        DataType::List(field) | DataType::LargeList(field) => {
            if map_list {
                let DataType::Struct(fields) = field.data_type() else {
                    panic!("map-list entries")
                };
                fields
                    .iter()
                    .map(|f| key_type_schema(f, precisions, cursor))
                    .collect()
            } else {
                vec![key_type_schema(field, precisions, cursor)]
            }
        }
        DataType::Struct(fields) => fields
            .iter()
            .take(row_kind.unwrap_or(fields.len()))
            .filter(|field| {
                !field
                    .metadata()
                    .get("streamfusion.nested-row-binary")
                    .is_some_and(|s| s == "1")
            })
            .map(|field| key_type_schema(field, precisions, cursor))
            .collect(),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) => fields
                .iter()
                .map(|field| key_type_schema(field, precisions, cursor))
                .collect(),
            other => panic!("Arrow map entries must be a struct, got {other:?}"),
        },
        _ => Vec::new(),
    };
    KeyTypeSchema {
        timestamp_precision,
        projected: false,
        children,
        row_kind,
        map_list,
    }
}

/// The byte layout written by Flink's `BinaryRowWriter`, for the part of a row that affects
/// `BinaryRowData.hashCode()`. The format is intentionally local: this module is the native port of
/// the writer/hash pair, not a second general-purpose RowData representation.
struct BinaryRowWriter {
    bytes: Vec<u8>,
    null_bits_size: usize,
    fixed_size: usize,
    cursor: usize,
}

impl BinaryRowWriter {
    fn new(arity: usize) -> Self {
        let null_bits_size = ((arity + 63 + 8) / 64) * 8;
        let fixed_size = null_bits_size + 8 * arity;
        Self {
            bytes: vec![0; fixed_size],
            null_bits_size,
            fixed_size,
            cursor: fixed_size,
        }
    }

    /// Rewinds for the next row, keeping the allocation. The fixed section must be re-zeroed:
    /// null bits are OR-ed in and short values assume zeroed slot padding.
    fn reset(&mut self) {
        self.bytes.truncate(self.fixed_size);
        self.bytes.fill(0);
        self.cursor = self.fixed_size;
    }

    /// The finished row without consuming the writer; every write keeps `bytes` exactly
    /// `cursor` long, so the whole buffer is the row.
    fn row_bytes(&self) -> &[u8] {
        debug_assert_eq!(self.bytes.len(), self.cursor);
        &self.bytes
    }

    fn field_offset(&self, pos: usize) -> usize {
        self.null_bits_size + 8 * pos
    }

    fn set_null(&mut self, pos: usize) {
        let bit = pos + 8; // BinaryRowData.HEADER_SIZE_IN_BITS
        self.bytes[bit / 8] |= 1 << (bit % 8);
    }

    fn write_fixed(&mut self, pos: usize, value: &[u8]) {
        let offset = self.field_offset(pos);
        self.bytes[offset..offset + value.len()].copy_from_slice(value);
    }

    fn write_i32(&mut self, pos: usize, value: i32) {
        self.write_fixed(pos, &value.to_ne_bytes());
    }

    fn write_i64(&mut self, pos: usize, value: i64) {
        self.write_fixed(pos, &value.to_ne_bytes());
    }

    fn write_bytes(&mut self, pos: usize, value: &[u8]) {
        if value.len() <= MAX_INLINE_BYTES {
            let offset = self.field_offset(pos);
            self.bytes[offset..offset + 8].fill(0);
            if cfg!(target_endian = "little") {
                self.bytes[offset..offset + value.len()].copy_from_slice(value);
                self.bytes[offset + 7] = (value.len() as u8) | 0x80;
            } else {
                self.bytes[offset + 1..offset + 1 + value.len()].copy_from_slice(value);
                self.bytes[offset] = (value.len() as u8) | 0x80;
            }
            return;
        }
        self.write_variable(pos, value, round_to_word(value.len()));
    }

    fn write_variable(&mut self, pos: usize, value: &[u8], reserved: usize) {
        let offset = self.cursor;
        self.bytes.resize(offset + reserved, 0);
        self.bytes[offset..offset + value.len()].copy_from_slice(value);
        let offset_and_size = ((offset as u64) << 32) | value.len() as u64;
        self.write_i64(pos, offset_and_size as i64);
        self.cursor += reserved;
    }

    fn write_decimal(&mut self, pos: usize, value: i128, precision: u8) {
        if precision <= 18 {
            self.write_i64(pos, value as i64);
            return;
        }
        let bytes = unscaled_decimal_bytes(value);
        // Flink reserves a fixed 16-byte variable section for non-compact decimals.
        self.write_variable(pos, &bytes, 16);
    }

    fn write_timestamp(&mut self, pos: usize, value: TimestampValue, precision: i32) {
        let millis = value.millis();
        if precision <= 3 {
            self.write_i64(pos, millis);
            return;
        }
        let nanos_of_milli = value.nano_of_milli();
        let offset = self.cursor;
        self.bytes.resize(offset + 8, 0);
        self.bytes[offset..offset + 8].copy_from_slice(&millis.to_ne_bytes());
        let offset_and_nanos = ((offset as u64) << 32) | nanos_of_milli as u64;
        self.write_i64(pos, offset_and_nanos as i64);
        self.cursor += 8;
    }

    fn finish(mut self) -> Vec<u8> {
        self.bytes.truncate(self.cursor);
        self.bytes
    }
}

/// Flink's `BinaryArrayData` layout: size, null bits aligned to four bytes, fixed-width values,
/// then a word-aligned variable section. Composite values are carried in the variable section.
struct BinaryArrayWriter {
    bytes: Vec<u8>,
    element_offset: usize,
    element_size: usize,
    cursor: usize,
}

impl BinaryArrayWriter {
    fn new(len: usize, element_size: usize) -> Self {
        let header = 4 + ((len + 31) / 32) * 4;
        let fixed_size = round_to_word(header + len * element_size);
        let mut bytes = vec![0; fixed_size];
        bytes[..4].copy_from_slice(&(len as i32).to_ne_bytes());
        Self {
            bytes,
            element_offset: header,
            element_size,
            cursor: fixed_size,
        }
    }

    fn element_offset(&self, pos: usize) -> usize {
        self.element_offset + pos * self.element_size
    }

    fn set_null(&mut self, pos: usize) {
        let bit = pos;
        let byte = 4 + bit / 8;
        self.bytes[byte] |= 1 << (bit % 8);
    }

    fn write_fixed(&mut self, pos: usize, value: &[u8]) {
        let offset = self.element_offset(pos);
        self.bytes[offset..offset + value.len()].copy_from_slice(value);
    }

    fn write_bytes(&mut self, pos: usize, value: &[u8]) {
        if value.len() <= MAX_INLINE_BYTES {
            let offset = self.element_offset(pos);
            self.bytes[offset..offset + 8].fill(0);
            if cfg!(target_endian = "little") {
                self.bytes[offset..offset + value.len()].copy_from_slice(value);
                self.bytes[offset + 7] = (value.len() as u8) | 0x80;
            } else {
                self.bytes[offset + 1..offset + 1 + value.len()].copy_from_slice(value);
                self.bytes[offset] = (value.len() as u8) | 0x80;
            }
            return;
        }
        self.write_variable(pos, value, round_to_word(value.len()));
    }

    fn write_variable(&mut self, pos: usize, value: &[u8], reserved: usize) {
        let offset = self.cursor;
        self.bytes.resize(offset + reserved, 0);
        self.bytes[offset..offset + value.len()].copy_from_slice(value);
        let offset_and_size = ((offset as u64) << 32) | value.len() as u64;
        self.write_fixed(pos, &(offset_and_size as i64).to_ne_bytes());
        self.cursor += reserved;
    }

    fn finish(mut self) -> Vec<u8> {
        self.bytes.truncate(self.cursor);
        self.bytes
    }
}

fn round_to_word(size: usize) -> usize {
    (size + 7) & !7
}

fn unscaled_decimal_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let sign = if value < 0 { 0xff } else { 0 };
    let mut first = 0;
    while first < bytes.len() - 1
        && bytes[first] == sign
        && (bytes[first + 1] & 0x80 == 0) == (sign == 0)
    {
        first += 1;
    }
    bytes[first..].to_vec()
}

fn timestamp_value(array: &ArrayRef, row: usize) -> TimestampValue {
    TimestampColumn::try_new(array.as_ref())
        .expect("timestamp key column")
        .value(row)
        .expect("timestamp key in Flink's millisecond range")
}

fn time_millis(array: &ArrayRef, row: usize) -> i32 {
    match array.data_type() {
        DataType::Time32(TimeUnit::Second) => {
            array
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .expect("time second")
                .value(row)
                * 1_000
        }
        DataType::Time32(TimeUnit::Millisecond) => array
            .as_any()
            .downcast_ref::<Time32MillisecondArray>()
            .expect("time millisecond")
            .value(row),
        DataType::Time64(TimeUnit::Microsecond) => {
            (array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("time microsecond")
                .value(row)
                / 1_000) as i32
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            (array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .expect("time nanosecond")
                .value(row)
                / 1_000_000) as i32
        }
        other => panic!("not a time: {other:?}"),
    }
}

fn array_element_size(data_type: &DataType) -> usize {
    if represented_element(data_type) {
        let DataType::Struct(fields) = data_type else {
            unreachable!()
        };
        return array_element_size(fields[0].data_type());
    }
    match data_type {
        DataType::Boolean | DataType::Int8 => 1,
        DataType::Int16 => 2,
        DataType::Int32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Float32 => 4,
        _ => 8,
    }
}

fn encode_array(array: &ArrayRef, schema: &KeyTypeSchema) -> Vec<u8> {
    let mut writer = BinaryArrayWriter::new(array.len(), array_element_size(array.data_type()));
    for row in 0..array.len() {
        write_array_value(&mut writer, row, array, row, schema);
    }
    writer.finish()
}

fn encode_struct(array: &StructArray, row: usize, schema: &KeyTypeSchema) -> Vec<u8> {
    let kind = schema.row_kind;
    let binary = array.fields().iter().position(|field| {
        field
            .metadata()
            .get("streamfusion.nested-row-binary")
            .is_some_and(|s| s == "1")
    });
    if let Some(index) = binary {
        let bytes = array
            .column(index)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        if !bytes.is_null(row) {
            return bytes.value(row).to_vec();
        }
    }
    assert_eq!(
        array.num_columns(),
        schema.children.len() + usize::from(kind.is_some()) + usize::from(binary.is_some())
    );
    let mut writer = BinaryRowWriter::new(schema.children.len());
    if let Some(index) = kind {
        let kinds = array
            .column(index)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        let value = if kinds.is_null(row) {
            0
        } else {
            kinds.value(row) as u8
        };
        writer.bytes[0] = value & 3;
    }
    for (pos, child_schema) in schema.children.iter().enumerate() {
        write_value(&mut writer, pos, array.column(pos), row, child_schema);
    }
    writer.finish()
}

fn encode_map(array: &MapArray, row: usize, schema: &KeyTypeSchema) -> Vec<u8> {
    assert_eq!(schema.children.len(), 2);
    let entries = array.value(row);
    encode_map_entries(&entries, schema)
}

fn encode_map_entries(entries: &StructArray, schema: &KeyTypeSchema) -> Vec<u8> {
    let keys = encode_array(entries.column(0), &schema.children[0]);
    let values = encode_array(entries.column(1), &schema.children[1]);
    let mut bytes = Vec::with_capacity(4 + keys.len() + values.len());
    bytes.extend_from_slice(&(keys.len() as i32).to_ne_bytes());
    bytes.extend_from_slice(&keys);
    bytes.extend_from_slice(&values);
    bytes
}

fn encode_map_list(array: &ArrayRef, row: usize, schema: &KeyTypeSchema) -> Vec<u8> {
    let entries = match array.data_type() {
        DataType::List(_) => array
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .value(row),
        DataType::LargeList(_) => array
            .as_any()
            .downcast_ref::<LargeListArray>()
            .unwrap()
            .value(row),
        _ => unreachable!(),
    };
    encode_map_entries(
        entries
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("map-list entries"),
        schema,
    )
}

fn write_array_value(
    writer: &mut BinaryArrayWriter,
    pos: usize,
    array: &ArrayRef,
    row: usize,
    schema: &KeyTypeSchema,
) {
    if array.is_null(row) {
        writer.set_null(pos);
        return;
    }
    if represented_element(array.data_type()) || represented_string(array.data_type()) {
        let array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("represented key");
        if represented_element(array.data_type()) {
            let flags = array
                .column(1)
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            if !flags.is_null(row) && flags.value(row) != 0 && !array.column(0).is_null(row) {
                match array.column(0).data_type() {
                    DataType::Float32 => {
                        let value = array
                            .column(0)
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .unwrap()
                            .value(row);
                        writer.write_fixed(pos, &value.to_ne_bytes());
                        return;
                    }
                    DataType::Float64 => {
                        let value = array
                            .column(0)
                            .as_any()
                            .downcast_ref::<arrow::array::Float64Array>()
                            .unwrap()
                            .value(row);
                        writer.write_fixed(pos, &value.to_ne_bytes());
                        return;
                    }
                    _ => {}
                }
            }
        }
        write_array_value(writer, pos, array.column(0), row, schema);
        return;
    }
    match array.data_type() {
        DataType::Boolean => writer.write_fixed(
            pos,
            &[array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("boolean")
                .value(row) as u8],
        ),
        DataType::Int8 => writer.write_fixed(
            pos,
            &[array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("int8")
                .value(row) as u8],
        ),
        DataType::Int16 => writer.write_fixed(
            pos,
            &array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("int16")
                .value(row)
                .to_ne_bytes(),
        ),
        DataType::Int32 | DataType::Date32 => {
            let value = if matches!(array.data_type(), DataType::Date32) {
                array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .expect("date32")
                    .value(row)
            } else {
                array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("int32")
                    .value(row)
            };
            writer.write_fixed(pos, &value.to_ne_bytes());
        }
        DataType::Int64 => writer.write_fixed(
            pos,
            &array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(row)
                .to_ne_bytes(),
        ),
        DataType::Float32 => writer.write_fixed(
            pos,
            &crate::flink_float::canonical_f32(
                array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .expect("float32")
                    .value(row),
            )
            .to_ne_bytes(),
        ),
        DataType::Float64 => writer.write_fixed(
            pos,
            &crate::flink_float::canonical_f64(
                array
                    .as_any()
                    .downcast_ref::<arrow::array::Float64Array>()
                    .expect("float64")
                    .value(row),
            )
            .to_ne_bytes(),
        ),
        DataType::Time32(_) | DataType::Time64(_) => {
            writer.write_fixed(pos, &time_millis(array, row).to_ne_bytes())
        }
        DataType::Utf8 => writer.write_bytes(
            pos,
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .value(row)
                .as_bytes(),
        ),
        DataType::LargeUtf8 => writer.write_bytes(
            pos,
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("large utf8")
                .value(row)
                .as_bytes(),
        ),
        DataType::Binary => {
            let value = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("binary")
                .value(row);
            writer.write_bytes(pos, value);
        }
        DataType::LargeBinary => {
            let value = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("large binary")
                .value(row);
            writer.write_bytes(pos, value);
        }
        DataType::FixedSizeBinary(_) => {
            let value = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("fixed binary")
                .value(row);
            writer.write_bytes(pos, value);
        }
        DataType::Decimal128(precision, _) => {
            let value = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("decimal128")
                .value(row);
            if *precision <= 18 {
                writer.write_fixed(pos, &(value as i64).to_ne_bytes());
            } else {
                writer.write_variable(pos, &unscaled_decimal_bytes(value), 16);
            }
        }
        data_type if is_timestamp(data_type) => {
            let value = timestamp_value(array, row);
            let millis = value.millis();
            if schema.timestamp_precision <= 3 {
                writer.write_fixed(pos, &millis.to_ne_bytes());
            } else {
                let nanos_of_milli = value.nano_of_milli();
                let offset = writer.cursor;
                writer.bytes.resize(offset + 8, 0);
                writer.bytes[offset..offset + 8].copy_from_slice(&millis.to_ne_bytes());
                let offset_and_nanos = ((offset as u64) << 32) | nanos_of_milli as u64;
                writer.write_fixed(pos, &(offset_and_nanos as i64).to_ne_bytes());
                writer.cursor += 8;
            }
        }
        DataType::List(_) | DataType::LargeList(_) if schema.map_list => {
            let bytes = encode_map_list(array, row, schema);
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::List(_) => {
            let value = array
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("list")
                .value(row);
            let bytes = encode_array(&value, &schema.children[0]);
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::LargeList(_) => {
            let value = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .expect("large list")
                .value(row);
            let bytes = encode_array(&value, &schema.children[0]);
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::Map(_, _) => {
            let bytes = encode_map(
                array.as_any().downcast_ref::<MapArray>().expect("map"),
                row,
                schema,
            );
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::Struct(_) => {
            let bytes = encode_struct(
                array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("struct"),
                row,
                schema,
            );
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::Null => writer.set_null(pos),
        other => panic!("Flink BinaryRow array encoding is not implemented for {other:?}"),
    }
}

fn write_value(
    writer: &mut BinaryRowWriter,
    pos: usize,
    array: &ArrayRef,
    row: usize,
    schema: &KeyTypeSchema,
) {
    if array.is_null(row) {
        writer.set_null(pos);
        if schema.projected {
            // Generated projections reserve mutable variable slots even for NULL fields.
            // RowDataSerializer instead writes only the null bit; legacy keys retain that layout.
            match array.data_type() {
                DataType::Decimal128(precision, _) if *precision > 18 => {
                    writer.write_variable(pos, &[], 16);
                }
                data_type if is_timestamp(data_type) && schema.timestamp_precision > 3 => {
                    writer.write_variable(pos, &[], 8);
                }
                _ => {}
            }
        }
        return;
    }
    if represented_element(array.data_type()) || represented_string(array.data_type()) {
        let array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("represented key");
        write_value(writer, pos, array.column(0), row, schema);
        return;
    }
    match array.data_type() {
        DataType::Boolean => writer.write_fixed(
            pos,
            &[array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("boolean")
                .value(row) as u8],
        ),
        DataType::Int8 => writer.write_fixed(
            pos,
            &[array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("int8")
                .value(row) as u8],
        ),
        DataType::Int16 => writer.write_fixed(
            pos,
            &array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("int16")
                .value(row)
                .to_ne_bytes(),
        ),
        DataType::Int32 | DataType::Date32 => {
            let value = if matches!(array.data_type(), DataType::Date32) {
                array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .expect("date32")
                    .value(row)
            } else {
                array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("int32")
                    .value(row)
            };
            writer.write_i32(pos, value);
        }
        DataType::Int64 => writer.write_i64(
            pos,
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(row),
        ),
        DataType::Float32 => writer.write_fixed(
            pos,
            &array
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("float32")
                .value(row)
                .to_ne_bytes(),
        ),
        DataType::Float64 => writer.write_fixed(
            pos,
            &array
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .expect("float64")
                .value(row)
                .to_ne_bytes(),
        ),
        DataType::Utf8 => writer.write_bytes(
            pos,
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .value(row)
                .as_bytes(),
        ),
        DataType::LargeUtf8 => writer.write_bytes(
            pos,
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("large utf8")
                .value(row)
                .as_bytes(),
        ),
        DataType::Binary => writer.write_bytes(
            pos,
            array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("binary")
                .value(row),
        ),
        DataType::LargeBinary => writer.write_bytes(
            pos,
            array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("large binary")
                .value(row),
        ),
        DataType::FixedSizeBinary(_) => writer.write_bytes(
            pos,
            array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("fixed binary")
                .value(row),
        ),
        DataType::Decimal128(precision, _) => writer.write_decimal(
            pos,
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("decimal128")
                .value(row),
            *precision,
        ),
        DataType::Time32(_) | DataType::Time64(_) => writer.write_i32(pos, time_millis(array, row)),
        data_type if is_timestamp(data_type) => {
            writer.write_timestamp(pos, timestamp_value(array, row), schema.timestamp_precision)
        }
        DataType::List(_) | DataType::LargeList(_) if schema.map_list => {
            let bytes = encode_map_list(array, row, schema);
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::List(_) => {
            let value = array
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("list")
                .value(row);
            let bytes = encode_array(&value, &schema.children[0]);
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::LargeList(_) => {
            let value = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .expect("large list")
                .value(row);
            let bytes = encode_array(&value, &schema.children[0]);
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::Map(_, _) => {
            let bytes = encode_map(
                array.as_any().downcast_ref::<MapArray>().expect("map"),
                row,
                schema,
            );
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::Struct(_) => {
            let bytes = encode_struct(
                array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("struct"),
                row,
                schema,
            );
            writer.write_variable(pos, &bytes, round_to_word(bytes.len()));
        }
        DataType::Null => writer.set_null(pos),
        other => panic!("Flink BinaryRow key encoding is not implemented for {other:?}"),
    }
}

/// Encodes one batch's rows, projected to the given key columns, as Flink `BinaryRowData` bytes.
/// `timestamp_precisions` is a pre-order logical-type stream (one entry per type node); `-1` means
/// the node is not a timestamp. Arrow does not retain Flink timestamp precision, including inside a
/// nested key, so the JVM supplies this compact schema sidecar. A leading i32::MIN selects
/// generated-projection key layout at the root; unprefixed descriptors retain serializer layout.
///
/// The schema walk, column handles, and row buffer are set up once per batch and every row is
/// written into the same reused buffer: the per-row variant of this path was almost entirely
/// allocator traffic (a q17 profile put it at ~12% of the whole job before batching).
pub(crate) struct BinaryRowBatchEncoder<'a> {
    columns: Vec<&'a ArrayRef>,
    schemas: Vec<KeyTypeSchema>,
    writer: BinaryRowWriter,
    projected_keys: bool,
}

impl<'a> BinaryRowBatchEncoder<'a> {
    pub(crate) fn new(
        batch: &'a RecordBatch,
        key_columns: &[usize],
        timestamp_precisions: &[i32],
    ) -> Self {
        let projected = timestamp_precisions.first() == Some(&STOCK_KEY_PROJECTION);
        let timestamp_precisions = if projected {
            &timestamp_precisions[1..]
        } else {
            timestamp_precisions
        };
        let mut cursor = 0;
        let schema = batch.schema_ref();
        let schemas: Vec<KeyTypeSchema> = key_columns
            .iter()
            .map(|&column| {
                let mut schema =
                    key_type_schema(schema.field(column), timestamp_precisions, &mut cursor);
                schema.projected = projected;
                schema
            })
            .collect();
        assert_eq!(
            cursor,
            timestamp_precisions.len(),
            "extra Flink key type descriptors"
        );
        Self {
            columns: key_columns
                .iter()
                .map(|&column| batch.column(column))
                .collect(),
            schemas,
            writer: BinaryRowWriter::new(key_columns.len()),
            projected_keys: false,
        }
    }

    /// Generated JVM key projections retain NULL decimal and timestamp variable slots.
    /// Native keyed state continues to use the existing serializer layout.
    pub(crate) fn projected(mut self) -> Self {
        self.projected_keys = true;
        self
    }

    /// The encoded key of one row, valid until the next call.
    pub(crate) fn encode(&mut self, row: usize) -> &[u8] {
        self.writer.reset();
        for (pos, (column, schema)) in self.columns.iter().zip(&self.schemas).enumerate() {
            if self.projected_keys && column.is_null(row) {
                if matches!(column.data_type(), DataType::Decimal128(precision, _) if *precision > 18)
                {
                    self.writer.set_null(pos);
                    self.writer.write_variable(pos, &[], 16);
                    continue;
                }
                if is_timestamp(column.data_type()) && schema.timestamp_precision > 3 {
                    self.writer.set_null(pos);
                    self.writer.write_variable(pos, &[], 8);
                    continue;
                }
            }
            write_value(&mut self.writer, pos, column, row, schema);
        }
        self.writer.row_bytes()
    }

    /// `BinaryRowData.hashCode()` of one row's key.
    pub(crate) fn hash(&mut self, row: usize) -> i32 {
        hash_bytes_by_words(self.encode(row))
    }
}

/// One-row convenience over the batch encoder, for the checkpoint-time key-group routing paths
/// where per-row setup is not hot. Per-row processing paths should hold an encoder instead.
pub(crate) fn binary_row_hash(
    batch: &RecordBatch,
    key_columns: &[usize],
    row: usize,
    timestamp_precisions: &[i32],
) -> i32 {
    BinaryRowBatchEncoder::new(batch, key_columns, timestamp_precisions).hash(row)
}

pub(crate) fn string_distinct_map_hash(value: Option<&str>, separator: Option<&str>) -> i32 {
    let hash = if let Some(separator) = separator {
        let mut writer = BinaryRowWriter::new(2);
        if let Some(value) = value {
            writer.write_bytes(0, value.as_bytes());
        } else {
            writer.set_null(0);
        }
        writer.write_bytes(1, separator.as_bytes());
        hash_bytes_by_words(writer.row_bytes()) as u32
    } else {
        let Some(value) = value else { return 0 };
        hash_string_bytes(value.as_bytes()) as u32
    };
    (hash ^ (hash >> 16)) as i32
}

/// Flink BinaryStringData hash, without the final hash-map bucket spread.
pub(crate) fn hash_string_bytes(bytes: &[u8]) -> i32 {
    let mix = |hash: u32, key: u32| {
        let key = key
            .wrapping_mul(0xcc9e2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b873593);
        (hash ^ key)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe6546b64)
    };
    let mut hash = DEFAULT_SEED;
    let mut words = bytes.chunks_exact(4);
    for word in &mut words {
        hash = mix(hash, u32::from_ne_bytes(word.try_into().unwrap()));
    }
    for &byte in words.remainder() {
        hash = mix(hash, (byte as i8 as i32) as u32);
    }
    hash ^= bytes.len() as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85ebca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2ae35);
    (hash ^ (hash >> 16)) as i32
}

/// Flink's `MurmurHashUtils.hashBytesByWords`: BinaryRow byte lengths are always word-aligned.
pub(crate) fn hash_bytes_by_words(bytes: &[u8]) -> i32 {
    assert_eq!(bytes.len() % 4, 0, "BinaryRow bytes must be word aligned");
    let mut hash = DEFAULT_SEED;
    for word in bytes.chunks_exact(4) {
        let mut key = u32::from_ne_bytes(word.try_into().expect("word"));
        key = key
            .wrapping_mul(0xcc9e2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b873593);
        hash ^= key;
        hash = hash
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe6546b64);
    }
    hash ^= bytes.len() as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85ebca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2ae35);
    (hash ^ (hash >> 16)) as i32
}

/// Flink's `MathUtils.murmurHash(int)`, including its non-negative result normalization. This is
/// deliberately separate from the BinaryRow byte hash above: Flink hashes the serialized key first,
/// then mixes that resulting `hashCode()` to choose the key group.
pub(crate) fn flink_murmur_hash(code: i32) -> i32 {
    let mut mixed = (code as u32)
        .wrapping_mul(0xcc9e2d51)
        .rotate_left(15)
        .wrapping_mul(0x1b873593);
    mixed = mixed
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe6546b64);
    mixed ^= 4;
    mixed ^= mixed >> 16;
    mixed = mixed.wrapping_mul(0x85ebca6b);
    mixed ^= mixed >> 13;
    mixed = mixed.wrapping_mul(0xc2b2ae35);
    mixed ^= mixed >> 16;
    let mixed = mixed as i32;
    if mixed >= 0 {
        mixed
    } else if mixed == i32::MIN {
        0
    } else {
        -mixed
    }
}

/// Flink's `KeyGroupRangeAssignment.computeKeyGroupForKeyHash` for a BinaryRow key.
pub(crate) fn flink_key_group(binary_row_hash: i32, max_parallelism: usize) -> usize {
    assert!(max_parallelism > 0, "max parallelism must be positive");
    flink_murmur_hash(binary_row_hash) as usize % max_parallelism
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flinkBinaryRowHashes<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    key_columns: JIntArray<'local>,
    timestamp_precisions: JIntArray<'local>,
) -> jni::sys::jintArray {
    crate::bridge::jni_guard(env, move |env| {
        let batch = import_record_batch(in_array_address, in_schema_address);
        let columns: Vec<usize> = read_int_array(&env, &key_columns)
            .into_iter()
            .map(|index| index as usize)
            .collect();
        let precisions = read_i32_array(&env, &timestamp_precisions);
        let mut encoder = BinaryRowBatchEncoder::new(&batch, &columns, &precisions);
        let hashes: Vec<jint> = (0..batch.num_rows()).map(|row| encoder.hash(row)).collect();
        let output = env
            .new_int_array(hashes.len() as i32)
            .expect("allocate BinaryRow hash result");
        env.set_int_array_region(&output, 0, &hashes)
            .expect("write BinaryRow hash result");
        output.into_raw()
    })
}

/// The `BinaryRowData` bytes of the requested rows projected to the key columns, one byte array per
/// row, for callers that need a few encoded keys (a file's first and last key) rather than hashes.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flinkBinaryRows<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    key_columns: JIntArray<'local>,
    timestamp_precisions: JIntArray<'local>,
    rows: JIntArray<'local>,
) -> jni::sys::jobjectArray {
    crate::bridge::jni_guard(env, move |env| {
        let batch = import_record_batch(in_array_address, in_schema_address);
        let columns = read_columns(env, &key_columns);
        let precisions = read_i32_array(env, &timestamp_precisions);
        let rows = read_i32_array(env, &rows);
        let mut encoder = BinaryRowBatchEncoder::new(&batch, &columns, &precisions);
        let output = env
            .new_object_array(rows.len() as i32, "[B", jni::objects::JObject::null())
            .expect("allocate BinaryRow result");
        for (index, row) in rows.iter().enumerate() {
            let bytes = env
                .byte_array_from_slice(encoder.encode(*row as usize))
                .expect("allocate BinaryRow bytes");
            env.set_object_array_element(&output, index as i32, bytes)
                .expect("store BinaryRow bytes");
        }
        output.into_raw()
    })
}

/// Canonicalize the decodable transport around authoritative ROW bytes before a state key codec.
pub(crate) fn canonical_stock_row_key_batch(
    batch: RecordBatch,
    key_columns: &[usize],
    precisions: &[i32],
) -> Result<RecordBatch, DataFusionError> {
    let Some(keys) = stock_row_key_columns(&batch, key_columns, precisions) else {
        return Ok(batch);
    };
    let mut columns = batch.columns().to_vec();
    for (&index, key) in key_columns.iter().zip(keys) {
        columns[index] = key;
    }
    if columns
        .iter()
        .zip(batch.columns())
        .all(|(left, right)| Arc::ptr_eq(left, right))
    {
        return Ok(batch);
    }
    let fields = batch
        .schema()
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| {
            field
                .as_ref()
                .clone()
                .with_data_type(column.data_type().clone())
        })
        .collect::<Vec<_>>();
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields).with_metadata(batch.schema().metadata().clone())),
        columns,
    )?)
}

fn canonical_row_transport_fields(column: &ArrayRef) -> ArrayRef {
    let Some(row) = column.as_any().downcast_ref::<StructArray>() else {
        return column.clone();
    };
    let string = represented_string(row.data_type());
    let columns = row
        .columns()
        .iter()
        .enumerate()
        .map(|(index, child)| {
            if string && index == 1 {
                // Arrow Java can rename list children at an exchange. This cache is already NULL;
                // use the writer's fixed schema so a restored key has the same Arrow row type.
                let data_type =
                    DataType::List(Arc::new(Field::new("unit", DataType::UInt16, false)));
                if child.data_type() == &data_type {
                    child.clone()
                } else {
                    new_null_array(&data_type, child.len())
                }
            } else {
                canonical_row_transport_fields(child)
            }
        })
        .collect::<Vec<_>>();
    if columns
        .iter()
        .zip(row.columns())
        .all(|(left, right)| Arc::ptr_eq(left, right))
    {
        return column.clone();
    }
    let fields = row
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| {
            field
                .as_ref()
                .clone()
                .with_data_type(column.data_type().clone())
        })
        .collect::<Vec<_>>();
    Arc::new(StructArray::new(
        fields.into(),
        columns,
        row.nulls().cloned(),
    ))
}

#[cfg(test)]
pub(crate) fn row_key_fixture_with_list_label(batch: RecordBatch, label: &str) -> RecordBatch {
    fn renamed(data_type: &DataType, label: &str) -> DataType {
        match data_type {
            DataType::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|field| {
                        Arc::new(
                            field
                                .as_ref()
                                .clone()
                                .with_data_type(renamed(field.data_type(), label)),
                        )
                    })
                    .collect(),
            ),
            DataType::List(field) if field.data_type() == &DataType::UInt16 => {
                DataType::List(Arc::new(field.as_ref().clone().with_name(label)))
            }
            _ => data_type.clone(),
        }
    }
    let mut columns = batch.columns().to_vec();
    columns[0] = streamfusion_bridge::timestamp::cast_array(
        &columns[0],
        &renamed(columns[0].data_type(), label),
    )
    .unwrap();
    let mut fields = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields[0] = fields[0]
        .clone()
        .with_data_type(columns[0].data_type().clone());
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[cfg(test)]
pub(crate) fn represented_row_key_fixture(count: usize, binary: bool, time: i64) -> RecordBatch {
    use arrow::array::{BinaryArray, Int8Array, ListArray, StructArray};
    use arrow::datatypes::UInt16Type;
    let java = ListArray::from_iter_primitive::<UInt16Type, _, _>(
        (0..count).map(|_| (!binary).then_some(vec![Some(0x03bbu16)])),
    );
    let java = ListArray::new(
        Arc::new(Field::new("unit", DataType::UInt16, false)),
        java.offsets().clone(),
        java.values().clone(),
        java.nulls().cloned(),
    );
    let string_fields = vec![
        Arc::new(Field::new("utf8", DataType::Utf8, true).with_metadata(
            std::collections::HashMap::from([("streamfusion.nested-string".into(), "1".into())]),
        )),
        Arc::new(Field::new("java", java.data_type().clone(), true)),
        Arc::new(Field::new("array_copy_class", DataType::Int8, true)),
    ];
    let strings = Arc::new(StructArray::new(
        string_fields.into(),
        vec![
            Arc::new(StringArray::from(vec!["λ"; count])),
            Arc::new(java),
            Arc::new(Int8Array::from(vec![(!binary).then_some(0); count])),
        ],
        None,
    ));
    let bytes = (0..count)
        .map(|key| {
            let mut row = vec![0u8; 24];
            row[0] = 2;
            row[8..16].copy_from_slice(&(key as i64).to_ne_bytes());
            if cfg!(target_endian = "little") {
                row[16..18].copy_from_slice("λ".as_bytes());
                row[23] = 0x82;
            } else {
                row[16] = 0x82;
                row[17..19].copy_from_slice("λ".as_bytes());
            }
            binary.then_some(row)
        })
        .collect::<Vec<_>>();
    let fields = vec![
        Arc::new(Field::new("id", DataType::Int64, true)),
        Arc::new(Field::new("s", strings.data_type().clone(), true)),
        Arc::new(Field::new("owned", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([(
                "streamfusion.nested-row-binary".into(),
                "1".into(),
            )]),
        )),
        Arc::new(Field::new("kind", DataType::Int8, true).with_metadata(
            std::collections::HashMap::from([("streamfusion.nested-row-kind".into(), "1".into())]),
        )),
    ];
    let keys = Arc::new(StructArray::new(
        fields.into(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..count as i64)),
            strings,
            Arc::new(BinaryArray::from_iter(bytes)),
            Arc::new(Int8Array::from(vec![if binary { 6 } else { 2 }; count])),
        ],
        None,
    ));
    RecordBatch::try_from_iter(vec![
        ("k", keys as ArrayRef),
        ("rt", Arc::new(Int64Array::from(vec![time; count]))),
        ("v", Arc::new(Int64Array::from_iter_values(0..count as i64))),
    ])
    .unwrap()
}

#[cfg(test)]
mod row_transport_tests {
    use super::*;

    #[test]
    fn row_runtime_classes_do_not_split_stock_binary_keys() {
        let descriptor = [i32::MIN, -1, -1, -1];
        let logical = canonical_stock_row_key_batch(
            represented_row_key_fixture(3, false, 0),
            &[0],
            &descriptor,
        )
        .unwrap();
        let converter = key_row_converter(&[logical.column(0)]);
        let expected = converter
            .convert_columns(&[logical.column(0).clone()])
            .unwrap();
        for transport in [0, 4, 8, 16, 24] {
            let input = represented_row_key_fixture(3, true, 0);
            let row = input
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let mut children = row.columns().to_vec();
            let kind = nested_row_kind_index(row.fields()).unwrap();
            children[kind] = Arc::new(Int8Array::from(vec![2 | transport; 3]));
            let mut columns = input.columns().to_vec();
            columns[0] = Arc::new(StructArray::new(row.fields().clone(), children, None));
            let input = RecordBatch::try_new(input.schema(), columns).unwrap();
            let canonical = canonical_stock_row_key_batch(input, &[0], &descriptor).unwrap();
            let actual = converter
                .convert_columns(&[canonical.column(0).clone()])
                .unwrap();
            for index in 0..3 {
                assert_eq!(expected.row(index).data(), actual.row(index).data());
            }
            let mut keys = BinaryRowBatchEncoder::new(&canonical, &[0], &descriptor);
            let mut original = BinaryRowBatchEncoder::new(&logical, &[0], &descriptor);
            for index in 0..3 {
                assert_eq!(original.encode(index), keys.encode(index));
            }
        }
    }
}
