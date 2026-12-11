//! Flink 2.2 stores JSON as the unshredded Parquet Variant value and metadata pair.

use super::json_path::unescape_utf16;
use ahash::HashMap;
use arrow::array::{
    Array, ArrayRef, BinaryBuilder, BooleanArray, NullBufferBuilder, StringArray, StructArray,
};
use arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::{exec_err, DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::borrow::Cow;
use std::sync::Arc;
use streamfusion_bridge::bridge::FlinkException;

const SIZE_LIMIT: usize = 1 << 24;

pub(super) fn function(try_parse: bool, arity: usize) -> ScalarUDF {
    ScalarUDF::new_from_impl(ParseVariant {
        try_parse,
        signature: Signature::any(arity, Volatility::Immutable),
    })
}

fn fields() -> Fields {
    Fields::from(vec![
        Field::new("value", DataType::Binary, false),
        Field::new("metadata", DataType::Binary, false),
    ])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ParseVariant {
    try_parse: bool,
    signature: Signature,
}

impl ScalarUDFImpl for ParseVariant {
    fn name(&self) -> &str {
        if self.try_parse {
            "flink_try_parse_json"
        } else {
            "flink_parse_json"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, inputs: &[DataType]) -> Result<DataType> {
        match inputs {
            [DataType::Utf8] | [DataType::Utf8, DataType::Boolean] => {
                Ok(DataType::Struct(fields()))
            }
            _ => exec_err!("PARSE_JSON expects a string and an optional Boolean"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions::utils::make_scalar_function(
            |arguments| self.parse_batch(arguments),
            vec![],
        )(&args.args)
    }
}

impl ParseVariant {
    fn parse_batch(&self, arguments: &[ArrayRef]) -> Result<ArrayRef> {
        let documents = datafusion::common::cast::as_string_array(&arguments[0])?;
        let allow_duplicates = arguments.get(1).map(|argument| {
            argument
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("validated duplicate-key argument")
        });
        let mut values =
            BinaryBuilder::with_capacity(documents.len(), documents.value_data().len());
        let mut metadata = BinaryBuilder::with_capacity(documents.len(), documents.len() * 3);
        let mut validity = NullBufferBuilder::new(documents.len());
        let mut encoder = Encoder::default();
        for (index, text) in documents.iter().enumerate() {
            // Both released functions take a primitive boolean. The generated
            // call unboxes the optional argument before it can inspect the text.
            let duplicates = match allow_duplicates {
                Some(flags) if flags.is_null(index) => {
                    return Err(DataFusionError::External(Box::new(
                        FlinkException::null_pointer(
                            "Cannot invoke \"java.lang.Boolean.booleanValue()\"".to_owned(),
                        ),
                    )));
                }
                Some(flags) => flags.value(index),
                None => false,
            };
            if let Some(text) = text {
                match encoder.encode(text, duplicates) {
                    Ok(bytes) => {
                        values.append_value(&encoder.value);
                        metadata.append_value(bytes);
                        validity.append_non_null();
                        continue;
                    }
                    Err(InvalidJson) if !self.try_parse => {
                        return Err(DataFusionError::External(Box::new(
                            FlinkException::table_runtime(format!(
                                "Failed to parse json string: {text}"
                            )),
                        )));
                    }
                    Err(InvalidJson) => {}
                }
            }
            values.append_null();
            metadata.append_null();
            validity.append_null();
        }
        Ok(Arc::new(StructArray::try_new(
            fields(),
            vec![Arc::new(values.finish()), Arc::new(metadata.finish())],
            validity.finish(),
        )?))
    }
}

#[derive(Debug)]
struct InvalidJson;

#[derive(Default)]
struct Encoder {
    value: Vec<u8>,
    keys: Vec<Vec<u16>>,
    ids: HashMap<Vec<u16>, usize>,
}

#[derive(Clone, Copy)]
struct Member {
    id: usize,
    start: usize,
    end: usize,
}

fn width(value: usize) -> usize {
    match value {
        0..=0xff => 1,
        0x100..=0xffff => 2,
        _ => 3,
    }
}

fn push_uint(buffer: &mut Vec<u8>, value: usize, width: usize) {
    buffer.extend_from_slice(&value.to_le_bytes()[..width]);
}

fn java_utf8(units: &[u16]) -> String {
    char::decode_utf16(units.iter().copied())
        .map(|unit| unit.unwrap_or('?'))
        .collect()
}

impl Encoder {
    fn encode(&mut self, input: &str, duplicates: bool) -> Result<Vec<u8>, InvalidJson> {
        self.value.clear();
        self.ids.clear();
        self.keys.clear();
        let mut document = Document {
            input,
            pos: 0,
            duplicates,
        };
        // The released parser reads the first JSON value. Subsequent tokens are left unread.
        document.value(self, 0)?;
        self.metadata()
    }

    fn metadata(&self) -> Result<Vec<u8>, InvalidJson> {
        let keys: Vec<_> = self.keys.iter().map(|key| java_utf8(key)).collect();
        let total: usize = keys.iter().map(String::len).sum();
        if total >= SIZE_LIMIT || keys.len() >= SIZE_LIMIT {
            return Err(InvalidJson);
        }
        let size = width(total.max(keys.len()));
        let length = 1 + size * (keys.len() + 2) + total;
        if length > SIZE_LIMIT {
            return Err(InvalidJson);
        }
        let mut bytes = Vec::with_capacity(length);
        bytes.push(1 | ((size - 1) << 6) as u8);
        push_uint(&mut bytes, keys.len(), size);
        let mut offset = 0;
        for key in &keys {
            push_uint(&mut bytes, offset, size);
            offset += key.len();
        }
        push_uint(&mut bytes, offset, size);
        for key in keys {
            bytes.extend_from_slice(key.as_bytes());
        }
        Ok(bytes)
    }

    fn field_id(&mut self, raw: &str) -> usize {
        let key = unescape_utf16(raw);
        *self.ids.entry(key).or_insert_with_key(|key| {
            self.keys.push(key.clone());
            self.keys.len() - 1
        })
    }

    fn string(&mut self, raw: &str) {
        let string = if raw.contains('\\') {
            Cow::Owned(java_utf8(&unescape_utf16(raw)))
        } else {
            Cow::Borrowed(raw)
        };
        let length = string.len();
        if length <= 63 {
            self.value.push(((length << 2) | 1) as u8);
        } else {
            self.value.push(16 << 2);
            push_uint(&mut self.value, length, 4);
        }
        self.value.extend_from_slice(string.as_bytes());
    }

    fn number(&mut self, raw: &str) -> Result<(), InvalidJson> {
        if !raw.contains(['.', 'e', 'E']) {
            if let Ok(value) = raw.parse::<i64>() {
                let (kind, size) = if i8::try_from(value).is_ok() {
                    (3, 1)
                } else if i16::try_from(value).is_ok() {
                    (4, 2)
                } else if i32::try_from(value).is_ok() {
                    (5, 4)
                } else {
                    (6, 8)
                };
                self.value.push(kind << 2);
                self.value.extend_from_slice(&value.to_le_bytes()[..size]);
                return Ok(());
            }
        }
        if !raw.contains(['e', 'E']) {
            let scale = raw
                .split_once('.')
                .map_or(0, |(_, fraction)| fraction.len());
            let mut precision = 0;
            let mut coefficient = 0i128;
            for byte in raw.bytes().filter(u8::is_ascii_digit) {
                if byte != b'0' || precision != 0 {
                    precision += 1;
                    if precision > 38 {
                        break;
                    }
                    coefficient = coefficient * 10 + i128::from(byte - b'0');
                }
            }
            let (kind, size) = match scale.max(precision) {
                0..=9 => (8, 4),
                10..=18 => (9, 8),
                19..=38 => (10, 16),
                _ => return self.double(raw),
            };
            if raw.starts_with('-') {
                coefficient = -coefficient;
            }
            self.value.extend([kind << 2, scale as u8]);
            self.value
                .extend_from_slice(&coefficient.to_le_bytes()[..size]);
            return Ok(());
        }
        self.double(raw)
    }

    fn double(&mut self, raw: &str) -> Result<(), InvalidJson> {
        let value = raw.parse::<f64>().map_err(|_| InvalidJson)?;
        self.value.push(7 << 2);
        self.value.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn prepend(&mut self, start: usize, header: &[u8]) -> Result<(), InvalidJson> {
        let end = self.value.len();
        let length = end + header.len();
        if length > SIZE_LIMIT {
            return Err(InvalidJson);
        }
        self.value.resize(length, 0);
        self.value.copy_within(start..end, start + header.len());
        self.value[start..start + header.len()].copy_from_slice(header);
        Ok(())
    }

    fn array(&mut self, start: usize, offsets: Vec<usize>) -> Result<(), InvalidJson> {
        let size = offsets.len();
        let end = self.value.len() - start;
        let offset_bytes = width(end);
        let large = size > u8::MAX as usize;
        let mut header = vec![3 | ((offset_bytes - 1) << 2) as u8 | (u8::from(large) << 4)];
        push_uint(&mut header, size, if large { 4 } else { 1 });
        for offset in offsets.into_iter().chain([end]) {
            push_uint(&mut header, offset, offset_bytes);
        }
        self.prepend(start, &header)
    }

    fn object(
        &mut self,
        start: usize,
        mut members: Vec<Member>,
        duplicates: bool,
    ) -> Result<(), InvalidJson> {
        members.sort_unstable_by(|a, b| {
            self.keys[a.id]
                .cmp(&self.keys[b.id])
                .then_with(|| b.start.cmp(&a.start))
        });
        let size = members.len();
        members.dedup_by_key(|member| member.id);
        if size != members.len() {
            if !duplicates {
                return Err(InvalidJson);
            }
            // Keep the last occurrence, but preserve encounter order in the value payload.
            members.sort_unstable_by_key(|member| member.start);
            let mut offset = start;
            for member in &mut members {
                self.value.copy_within(member.start..member.end, offset);
                let length = member.end - member.start;
                member.start = offset;
                offset += length;
            }
            self.value.truncate(offset);
            members.sort_unstable_by(|a, b| self.keys[a.id].cmp(&self.keys[b.id]));
        }
        let size = members.len();
        let end = self.value.len() - start;
        let offset_bytes = width(end);
        let id_bytes = width(members.iter().map(|member| member.id).max().unwrap_or(0));
        let large = size > u8::MAX as usize;
        let mut header = vec![
            2 | ((offset_bytes - 1) << 2) as u8
                | ((id_bytes - 1) << 4) as u8
                | (u8::from(large) << 6),
        ];
        push_uint(&mut header, size, if large { 4 } else { 1 });
        for member in &members {
            push_uint(&mut header, member.id, id_bytes);
        }
        for member in members {
            push_uint(&mut header, member.start - start, offset_bytes);
        }
        push_uint(&mut header, end, offset_bytes);
        self.prepend(start, &header)
    }
}

struct Document<'a> {
    input: &'a str,
    pos: usize,
    duplicates: bool,
}

impl<'a> Document<'a> {
    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.pos).copied()
    }

    fn take(&mut self, byte: u8) -> bool {
        if self.peek() != Some(byte) {
            return false;
        }
        self.pos += 1;
        true
    }

    fn whitespace(&mut self) {
        while self.peek().is_some_and(is_space) {
            self.pos += 1;
        }
    }

    fn string(&mut self, limit: usize) -> Result<&'a str, InvalidJson> {
        if self.peek() != Some(b'"') {
            return Err(InvalidJson);
        }
        let start = self.pos + 1;
        // This scanner validates escapes without requiring escaped surrogates to be paired.
        let mut token = serde_json::Deserializer::from_str(&self.input[self.pos..])
            .into_iter::<serde::de::IgnoredAny>();
        token.next().ok_or(InvalidJson)?.map_err(|_| InvalidJson)?;
        self.pos += token.byte_offset();
        let raw = &self.input[start..self.pos - 1];
        if raw.len() > limit && unescape_utf16(raw).len() > limit {
            return Err(InvalidJson);
        }
        Ok(raw)
    }

    fn literal(&mut self, literal: &str) -> Result<(), InvalidJson> {
        let rest = self.input[self.pos..]
            .strip_prefix(literal)
            .ok_or(InvalidJson)?;
        if rest
            .chars()
            .next()
            .is_some_and(|c| c <= '\u{ffff}' && (c.is_alphanumeric() || c == '_'))
        {
            return Err(InvalidJson);
        }
        self.pos += literal.len();
        Ok(())
    }

    fn digits(&mut self) -> usize {
        let start = self.pos;
        while self.peek().is_some_and(|digit| digit.is_ascii_digit()) {
            self.pos += 1;
        }
        self.pos - start
    }

    fn number(&mut self, root: bool) -> Result<&'a str, InvalidJson> {
        let start = self.pos;
        self.take(b'-');
        let integer = if self.take(b'0') { 1 } else { self.digits() };
        if integer == 0 {
            return Err(InvalidJson);
        }
        let mut digits = integer;
        if self.take(b'.') {
            let fraction = self.digits();
            if fraction == 0 {
                return Err(InvalidJson);
            }
            digits += fraction;
        }
        if self.take(b'e') || self.take(b'E') {
            if !self.take(b'-') {
                self.take(b'+');
            }
            let exponent = self.digits();
            if exponent == 0 {
                return Err(InvalidJson);
            }
            digits += exponent;
        }
        if digits > 1000 || root && self.peek().is_some_and(|byte| !is_space(byte)) {
            return Err(InvalidJson);
        }
        Ok(&self.input[start..self.pos])
    }

    fn value(&mut self, encoder: &mut Encoder, depth: usize) -> Result<(), InvalidJson> {
        self.whitespace();
        match self.peek().ok_or(InvalidJson)? {
            b'{' | b'[' if depth < 1000 => {
                // Keep nested documents off the JVM task thread's small native stack.
                stacker::maybe_grow(64 * 1024, 1024 * 1024, || {
                    self.container(encoder, depth + 1)
                })?;
            }
            b'"' => encoder.string(self.string(20_000_000)?),
            b't' => {
                self.literal("true")?;
                encoder.value.push(1 << 2);
            }
            b'f' => {
                self.literal("false")?;
                encoder.value.push(2 << 2);
            }
            b'n' => {
                self.literal("null")?;
                encoder.value.push(0);
            }
            b'-' | b'0'..=b'9' => encoder.number(self.number(depth == 0)?)?,
            _ => return Err(InvalidJson),
        }
        if encoder.value.len() >= SIZE_LIMIT {
            return Err(InvalidJson);
        }
        Ok(())
    }

    fn container(&mut self, encoder: &mut Encoder, depth: usize) -> Result<(), InvalidJson> {
        let object = self.take(b'{');
        if !object {
            self.pos += 1;
        }
        let close = if object { b'}' } else { b']' };
        let start = encoder.value.len();
        let mut members = Vec::new();
        let mut offsets = Vec::new();
        self.whitespace();
        if !self.take(close) {
            loop {
                self.whitespace();
                let position = encoder.value.len();
                if object {
                    let id = encoder.field_id(self.string(50_000)?);
                    self.whitespace();
                    if !self.take(b':') {
                        return Err(InvalidJson);
                    }
                    self.value(encoder, depth)?;
                    members.push(Member {
                        id,
                        start: position,
                        end: encoder.value.len(),
                    });
                } else {
                    self.value(encoder, depth)?;
                    offsets.push(position - start);
                }
                self.whitespace();
                if self.take(close) {
                    break;
                }
                if !self.take(b',') {
                    return Err(InvalidJson);
                }
            }
        }
        if object {
            encoder.object(start, members, self.duplicates)
        } else {
            encoder.array(start, offsets)
        }
    }
}

fn is_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}
