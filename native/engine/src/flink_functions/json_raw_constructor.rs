use super::json_path::{
    write_container, write_scalar, Path, Reader, RuntimeStringColumn, Value, INITIAL_TOKEN_BUFFER,
};
use arrow::array::{ArrayRef, StringBuilder};
use std::fmt::Write;
use std::sync::Arc;

pub(crate) fn evaluate(
    inputs: &[ArrayRef],
    caches: &[ArrayRef],
    object: bool,
    absent: bool,
) -> Option<ArrayRef> {
    if !object && inputs.len() > 1 {
        return evaluate_array(inputs, caches, absent);
    }
    let (keys, documents) = match (object, inputs) {
        (false, [document]) => (None, RuntimeStringColumn::new(document, caches.first())?),
        (true, [key, document]) => (
            Some(RuntimeStringColumn::new(key, caches.first())?),
            RuntimeStringColumn::new(document, caches.get(1))?,
        ),
        _ => return None,
    };
    let root = Path::parse("$", "13.0")?;
    let mut reader = Reader::new(INITIAL_TOKEN_BUFFER);
    let mut output = StringBuilder::with_capacity(documents.len(), documents.byte_len());
    for row in 0..documents.len() {
        let document = raw_document(&documents, row)?;
        let end = if let Some(keys) = &keys {
            let key = keys.value(row)?;
            if document.is_none() && absent {
                output.append_value("{}");
                continue;
            }
            output.write_char('{').ok()?;
            crate::json_string::write_json_string(&mut output, key).ok()?;
            output.write_char(':').ok()?;
            '}'
        } else {
            if document.is_none() {
                output.append_value(if absent { "[]" } else { "[null]" });
                continue;
            }
            output.write_char('[').ok()?;
            ']'
        };
        write_document(&mut reader, &root, document, &mut output)?;
        output.write_char(end).ok()?;
        super::check_string_capacity(output.values_slice().len(), 0).ok()?;
        output.append_value("");
    }
    Some(Arc::new(output.finish()))
}

fn evaluate_array(inputs: &[ArrayRef], caches: &[ArrayRef], absent: bool) -> Option<ArrayRef> {
    let documents: Vec<_> = inputs
        .iter()
        .enumerate()
        .map(|(index, input)| RuntimeStringColumn::new(input, caches.get(index)))
        .collect::<Option<_>>()?;
    let root = Path::parse("$", "13.0")?;
    let mut reader = Reader::new(INITIAL_TOKEN_BUFFER);
    let rows = documents[0].len();
    let mut output = StringBuilder::with_capacity(rows, documents[0].byte_len());
    for row in 0..rows {
        output.write_char('[').ok()?;
        let mut first = true;
        for column in &documents {
            let document = raw_document(column, row)?;
            if document.is_none() && absent {
                continue;
            }
            if !first {
                output.write_char(',').ok()?;
            }
            first = false;
            write_document(&mut reader, &root, document, &mut output)?;
        }
        output.write_char(']').ok()?;
        super::check_string_capacity(output.values_slice().len(), 0).ok()?;
        output.append_value("");
    }
    Some(Arc::new(output.finish()))
}

fn raw_document<'a>(column: &RuntimeStringColumn<'a>, row: usize) -> Option<Option<&'a str>> {
    let document = column.value(row);
    // Short ASCII documents cannot grow Jackson's recycled token buffer. Other inputs
    // and parser errors send the whole batch to the generated evaluator.
    if document.is_some_and(|text| !column.is_supported(row, text)) {
        return None;
    }
    Some(
        document
            .map(|text| text.trim_matches(|c| c <= '\u{20}'))
            .filter(|text| !text.is_empty()),
    )
}

fn write_document(
    reader: &mut Reader,
    root: &Path<'_>,
    document: Option<&str>,
    output: &mut StringBuilder,
) -> Option<()> {
    let Some(document) = document else {
        return output.write_str("null").ok();
    };
    if let Some(result) = reader.write_query_container(root, document, "WITHOUT_ARRAY", output) {
        return result.ok();
    }
    match reader.read_raw(root, document).ok()? {
        Value::CapturedContainer(raw) => write_container(raw, false, output).ok(),
        scalar => write_scalar(scalar, false, output).ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;

    #[test]
    fn canonicalizes_each_raw_value_under_the_constructor_policy() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![
            None,
            Some(" "),
            Some("null"),
            Some(" -0.00 "),
            Some(r#"{"z":0,"a":[true,1.00],"z":1}"#),
            Some(r#""a b""#),
        ]));
        for absent in [false, true] {
            let expected_null = if absent { "[]" } else { "[null]" };
            let actual = evaluate(std::slice::from_ref(&input), &[], false, absent)
                .expect("admitted raw JSON batch");
            assert_eq!(
                actual.as_any().downcast_ref::<StringArray>(),
                Some(&StringArray::from(vec![
                    expected_null,
                    expected_null,
                    "[null]",
                    "[0.00]",
                    r#"[{"a":[true,1.00],"z":1}]"#,
                    r#"["a b"]"#,
                ]))
            );
        }
    }

    #[test]
    fn malformed_or_unqualified_input_replays_the_entire_batch() {
        for document in ["{", r#""\uD800""#, "\"é\""] {
            let input: ArrayRef = Arc::new(StringArray::from(vec!["{}", document]));
            assert!(evaluate(&[input], &[], false, true).is_none());
        }
    }

    #[test]
    fn wraps_a_single_raw_document_with_the_literal_object_key() {
        let key: ArrayRef = Arc::new(StringArray::from(vec!["quote\"", "中", "null", "a"]));
        let documents: ArrayRef = Arc::new(StringArray::from(vec![
            Some(r#"{"b":1,"a":2.00}"#),
            Some(" "),
            Some("null"),
            None,
        ]));
        for absent in [false, true] {
            let output = evaluate(&[key.clone(), documents.clone()], &[], true, absent).unwrap();
            assert_eq!(
                output.as_ref(),
                &StringArray::from(vec![
                    r#"{"quote\"":{"a":2.00,"b":1}}"#,
                    if absent { "{}" } else { r#"{"中":null}"# },
                    r#"{"null":null}"#,
                    if absent { "{}" } else { r#"{"a":null}"# },
                ])
            );
        }
    }
}
