use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BinaryBuilder, StringArray, StringBuilder};
use encoding_rs::{DecoderResult, EncoderResult, Encoding, GBK, WINDOWS_1252};

use super::super::{
    charset::Charset, check_string_capacity, decode::append_utf16, encode::write_utf16,
};

#[derive(Clone, Copy)]
enum Codec {
    Standard(Charset),
    Extended(&'static Encoding),
}

fn charset(name: &str) -> Option<Codec> {
    match name {
        "UTF-8" => return Some(Codec::Standard(Charset::Utf8)),
        "UTF-16LE" => return Some(Codec::Standard(Charset::Utf16Le)),
        "CP936" | "GBK" => return Some(Codec::Extended(GBK)),
        "windows-1252" => return Some(Codec::Extended(WINDOWS_1252)),
        _ => {}
    }
    let mut ascii = [0; 24];
    let key = ascii.get_mut(..name.len())?;
    for (byte, &original) in key.iter_mut().zip(name.as_bytes()) {
        *byte = original.to_ascii_uppercase();
    }
    let standard = match &*key {
        b"UTF-8" | b"UTF8" | b"UNICODE-1-1-UTF-8" => Charset::Utf8,
        b"US-ASCII" | b"ASCII" | b"646" | b"ANSI_X3.4-1968" | b"ANSI_X3.4-1986" | b"IBM367"
        | b"ISO646-US" | b"ISO_646.IRV:1991" | b"ASCII7" | b"CP367" | b"CSASCII" | b"DEFAULT"
        | b"ISO-IR-6" | b"ISO_646.IRV:1983" | b"US" => Charset::Ascii,
        b"ISO-8859-1" | b"819" | b"8859_1" | b"IBM-819" | b"IBM819" | b"ISO8859-1"
        | b"ISO8859_1" | b"ISO_8859-1" | b"ISO_8859-1:1987" | b"ISO_8859_1" | b"CP819"
        | b"CSISOLATIN1" | b"ISO-IR-100" | b"L1" | b"LATIN1" => Charset::Latin1,
        b"UTF-16" | b"UTF_16" | b"UNICODEBIG" | b"UNICODE" | b"UTF16" => Charset::Utf16,
        b"UTF-16BE" | b"ISO-10646-UCS-2" | b"UTF_16BE" | b"UNICODEBIGUNMARKED" | b"X-UTF-16BE" => {
            Charset::Utf16Be
        }
        b"UTF-16LE" | b"UTF_16LE" | b"UNICODELITTLEUNMARKED" | b"X-UTF-16LE" => Charset::Utf16Le,
        b"GBK" | b"CP936" | b"WINDOWS-936" => return Some(Codec::Extended(GBK)),
        b"WINDOWS-1252" | b"CP1252" | b"CP5348" | b"IBM-1252" | b"IBM1252" => {
            return Some(Codec::Extended(WINDOWS_1252));
        }
        _ => return None,
    };
    Some(Codec::Standard(standard))
}

fn verified_bytes(encoding: &'static Encoding, mut bytes: &[u8]) -> bool {
    if encoding == WINDOWS_1252 {
        return !bytes
            .iter()
            .any(|b| matches!(b, 0x81 | 0x8d | 0x8f | 0x90 | 0x9d));
    }
    // Java GBK and WHATWG GBK agree on ordinary mapped pairs. Exclude the
    // divergent assignments, the WHATWG single-byte Euro, and malformed input.
    while let Some((&lead, tail)) = bytes.split_first() {
        bytes = tail;
        if lead < 0x80 {
            continue;
        }
        let Some((&trail, tail)) = bytes.split_first() else {
            return false;
        };
        if !(0x81..=0xfe).contains(&lead)
            || !(0x40..=0xfe).contains(&trail)
            || trail == 0x7f
            || matches!(
                (lead, trail),
                (0xa3, 0xa0)
                    | (0xa6, 0xd9..=0xdf | 0xec | 0xed | 0xf3)
                    | (0xa8, 0x92 | 0xbc | 0xbf)
                    | (0xa9, 0x89..=0x95)
                    | (0xfe, 0x50..=0xa0)
            )
        {
            return false;
        }
        bytes = tail;
    }
    true
}

pub(super) fn encode(args: &[ArrayRef]) -> Option<ArrayRef> {
    let [input, names] = args else { return None };
    let input = input.as_any().downcast_ref::<StringArray>()?;
    let names = names.as_any().downcast_ref::<StringArray>()?;
    let mut output = BinaryBuilder::with_capacity(input.len(), input.values().len());
    let mut scratch = Vec::new();
    for (value, name) in input.iter().zip(names.iter()) {
        let (Some(value), Some(name)) = (value, name) else {
            output.append_null();
            continue;
        };
        scratch.clear();
        match charset(name)? {
            Codec::Standard(Charset::Utf8) => output.append_value(value.as_bytes()),
            Codec::Standard(standard @ (Charset::Ascii | Charset::Latin1)) => {
                let limit = if matches!(standard, Charset::Ascii) {
                    127
                } else {
                    255
                };
                scratch.extend(
                    value
                        .chars()
                        .map(|c| if c as u32 <= limit { c as u8 } else { b'?' }),
                );
                output.append_value(&scratch);
            }
            Codec::Standard(standard) => {
                write_utf16(value, standard, &mut output).ok()?;
                check_string_capacity(output.values_slice().len(), 0).ok()?;
                output.append_value([]);
            }
            Codec::Extended(encoding) => {
                let mut encoder = encoding.new_encoder();
                scratch
                    .reserve(encoder.max_buffer_length_from_utf8_without_replacement(value.len())?);
                let (result, _) =
                    encoder.encode_from_utf8_to_vec_without_replacement(value, &mut scratch, true);
                if result != EncoderResult::InputEmpty || !verified_bytes(encoding, &scratch) {
                    return None;
                }
                check_string_capacity(output.values_slice().len(), scratch.len()).ok()?;
                output.append_value(&scratch);
            }
        }
    }
    Some(Arc::new(output.finish()))
}

pub(super) fn decode(args: &[ArrayRef], legacy_bom: bool) -> Option<ArrayRef> {
    let [input, names] = args else { return None };
    let input = super::super::binary_character::binary_view(input).ok()?;
    let names = names.as_any().downcast_ref::<StringArray>()?;
    let mut output = StringBuilder::with_capacity(input.len(), input.values().len());
    let mut scratch = String::new();
    for (value, name) in input.iter().zip(names.iter()) {
        let (Some(value), Some(name)) = (value, name) else {
            output.append_null();
            continue;
        };
        scratch.clear();
        match charset(name)? {
            Codec::Standard(Charset::Utf8) => {
                super::super::scalar::write_java_utf8(value, &mut output).ok()?;
                check_string_capacity(output.values_slice().len(), 0).ok()?;
                output.append_value("");
                continue;
            }
            Codec::Standard(Charset::Ascii) => {
                scratch.extend(
                    value
                        .iter()
                        .map(|&b| if b < 128 { char::from(b) } else { '\u{fffd}' }),
                );
            }
            Codec::Standard(Charset::Latin1) => {
                scratch.extend(value.iter().copied().map(char::from))
            }
            Codec::Standard(standard) => append_utf16(value, standard, legacy_bom, &mut scratch),
            Codec::Extended(encoding) => {
                if !verified_bytes(encoding, value) {
                    return None;
                }
                let mut decoder = encoding.new_decoder_without_bom_handling();
                scratch.reserve(decoder.max_utf8_buffer_length_without_replacement(value.len())?);
                let (result, _) =
                    decoder.decode_to_string_without_replacement(value, &mut scratch, true);
                if result != DecoderResult::InputEmpty {
                    return None;
                }
            }
        }
        check_string_capacity(output.values_slice().len(), scratch.len()).ok()?;
        output.append_value(&scratch);
    }
    Some(Arc::new(output.finish()))
}
