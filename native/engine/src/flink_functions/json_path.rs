//! SQL/JSON paths and first-document parsing for Flink's Jackson/Jayway runtime.

use arrow::array::{Array, ArrayRef, StringArray, StringBuilder, StructArray};
use arrow::datatypes::DataType;
use datafusion::common::{cast::as_string_array, DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::ColumnarValue;
use std::borrow::Cow;
use std::sync::Arc;

mod simd;
pub(super) use simd::Reader;
mod runtime;
pub(super) use runtime::scheduled;
pub(crate) use runtime::with_projection_readers;
pub(super) use runtime::with_reader;
mod query;
pub(super) use query::{write_container, write_scalar, write_selection, Selection, SelectionWrite};

pub(super) const INITIAL_TOKEN_BUFFER: usize = 4000;

pub(super) fn java_cache(
    array: Option<&ArrayRef>,
) -> Option<streamfusion_bridge::JavaStringCacheColumn<'_>> {
    array
        .filter(|array| array.data_type() != &DataType::Null)
        .map(streamfusion_bridge::JavaStringCacheColumn::new)
}

pub(super) fn short_ascii_json(text: &str, original: Option<&[u16]>) -> bool {
    text.len() <= INITIAL_TOKEN_BUFFER
        && text.is_ascii()
        && !text.contains("\\u")
        && original.is_none_or(|units| units.iter().copied().eq(text.encode_utf16()))
}

#[derive(Clone, Copy)]
pub(crate) enum RuntimeJsonProjection {
    Value,
    LegacyValue,
    Query,
}

pub(super) struct RuntimeStringColumn<'a> {
    text: &'a StringArray,
    represented: Option<&'a StructArray>,
    original: Option<streamfusion_bridge::JavaStringCacheColumn<'a>>,
}

impl<'a> RuntimeStringColumn<'a> {
    pub(super) fn new(array: &'a ArrayRef, cache: Option<&'a ArrayRef>) -> Option<Self> {
        let represented = array.as_any().downcast_ref::<StructArray>();
        let text = match represented {
            Some(array) => array.columns().first()?,
            None => array,
        };
        let original = represented
            .and_then(|array| array.columns().get(1))
            .or(cache);
        Some(Self {
            text: as_string_array(text).ok()?,
            represented,
            original: java_cache(original),
        })
    }

    pub(super) fn len(&self) -> usize {
        self.text.len()
    }

    pub(super) fn byte_len(&self) -> usize {
        self.text.values().len()
    }

    pub(super) fn value(&self, row: usize) -> Option<&'a str> {
        (!self.represented.is_some_and(|array| array.is_null(row)) && self.text.is_valid(row))
            .then(|| self.text.value(row))
    }

    pub(super) fn is_supported(&self, row: usize, text: &str) -> bool {
        short_ascii_json(
            text,
            self.original.as_ref().and_then(|cache| cache.value(row)),
        )
    }
}

/// Runtime projections use NULL for failed or empty lookups. Admitted documents
/// cannot grow Jackson's token buffer, so the caller may replay the batch on Flink.
pub(crate) fn runtime_json_path(
    inputs: &[ArrayRef],
    caches: &[ArrayRef],
    projection: RuntimeJsonProjection,
) -> Option<ArrayRef> {
    let [document, path] = inputs else {
        return None;
    };
    let documents = RuntimeStringColumn::new(document, caches.first())?;
    let paths = RuntimeStringColumn::new(path, caches.get(1))?;
    let query = matches!(projection, RuntimeJsonProjection::Query);
    let mut resolved = PathInputs {
        literal: None,
        values: Some(paths.text),
        parsed: ahash::HashMap::default(),
        parse: |path| runtime_projection_path(path, query),
    };
    let legacy = matches!(projection, RuntimeJsonProjection::LegacyValue);
    let mut reader = Reader::new(INITIAL_TOKEN_BUFFER).with_legacy_semantics(legacy);
    let rows = documents.len();
    let mut output = StringBuilder::with_capacity(rows, rows * 8);
    for row in 0..rows {
        let (Some(document), Some(path)) = (documents.value(row), paths.value(row)) else {
            output.append_null();
            continue;
        };
        if !documents.is_supported(row, document) || !paths.is_supported(row, path) {
            return None;
        }
        let (path, selection) = resolved.path(row).ok()??;
        if matches!(selection, Some(Selection::Length)) && !query {
            match reader.read_selection_parent(path, document, &[]) {
                Ok(Some(Value::CapturedContainer(raw))) => {
                    let size = query::container_size(raw, legacy)?;
                    let mut buffer = itoa::Buffer::new();
                    let text = buffer.format(size);
                    super::check_string_capacity(output.values_slice().len(), text.len()).ok()?;
                    output.append_value(text);
                }
                _ => output.append_null(),
            }
        } else if let Some(selection) = selection {
            append_runtime_selection(&mut reader, path, selection, document, &mut output)?;
        } else if query {
            append_runtime_query(&mut reader, path, document, &mut output)?;
        } else {
            let value = reader.read(path, document).ok();
            let text = value.as_ref().and_then(Value::text);
            super::check_string_capacity(
                output.values_slice().len(),
                text.as_deref().map_or(0, str::len),
            )
            .ok()?;
            output.append_option(text.as_deref());
        }
    }
    Some(Arc::new(output.finish()))
}

fn runtime_projection_path(path: &str, query: bool) -> Option<(Path<'_>, Option<Selection>)> {
    if let Some(path) = runtime_ascii_path(path, !query) {
        return Some((path, None));
    }
    if let Some(prefix) = path
        .strip_suffix(".length()")
        .or_else(|| path.strip_suffix(".size()"))
    {
        return Some((runtime_ascii_path(prefix, false)?, Some(Selection::Length)));
    }
    if !query {
        return None;
    }
    if let Some((prefix, names)) = runtime_member_union(path) {
        return Some((
            runtime_ascii_path(prefix, false)?,
            Some(Selection::Members(names)),
        ));
    }
    let (prefix, selection) = Selection::split(path);
    let selection = selection?;
    match selection {
        Selection::Wildcard
        | Selection::WildcardMembers(_)
        | Selection::Descendants(_)
        | Selection::Filter(_)
        | Selection::Indexes(_)
        | Selection::Slice(Some(_), _)
        | Selection::Slice(_, Some(_)) => {
            Some((runtime_ascii_path(prefix, false)?, Some(selection)))
        }
        _ => None,
    }
}

fn runtime_member_union(path: &str) -> Option<(&str, Vec<String>)> {
    let (prefix, suffix) = path.rsplit_once('[')?;
    let names = suffix.strip_suffix(']')?.trim_matches(' ');
    let quote = names.chars().next().filter(|ch| matches!(ch, '\'' | '"'))?;
    let (first, rest) = names.split_once(',')?;
    let mut seen = ahash::HashSet::default();
    let mut selected = Vec::new();
    for name in std::iter::once(first).chain(rest.split(',')) {
        let name = name
            .trim_matches(' ')
            .strip_prefix(quote)?
            .strip_suffix(quote)?;
        if !name.is_ascii() || !is_identifier(name) {
            return None;
        }
        if seen.insert(name) {
            selected.push(name.to_owned());
        }
    }
    Some((prefix, selected))
}

fn runtime_ascii_path(path: &str, branching: bool) -> Option<Path<'_>> {
    static GRAMMAR: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        const NAME: &str = r"[A-Za-z_][A-Za-z0-9_]*";
        const INDEX: &str = r"-?(?:0|[1-9][0-9]{0,8})";
        regex::Regex::new(&format!(
            r#"\A(?:(?:strict|lax) )?\$(?:\.{NAME}|\['{NAME}'\]|\["{NAME}"\]|\[{INDEX}(?:,{INDEX})*\]|\[\*\])*\z"#
        ))
        .unwrap()
    });
    if !GRAMMAR.is_match(path) {
        return None;
    }
    Path::parse(path, "13.0").filter(|path| branching || path.definite())
}

fn append_runtime_query(
    reader: &mut Reader,
    path: &Path<'_>,
    document: &str,
    out: &mut StringBuilder,
) -> Option<()> {
    if let Some(result) = reader.write_query_container(path, document, "WITHOUT_ARRAY", out) {
        result.ok()?;
    } else {
        match reader.read_query(path, document, &[]) {
            Ok(Value::CapturedContainer(raw)) => write_container(raw, false, out).ok()?,
            _ => {
                out.append_null();
                return Some(());
            }
        }
    }
    super::check_string_capacity(out.values_slice().len(), 0).ok()?;
    out.append_value("");
    Some(())
}

fn append_runtime_selection(
    reader: &mut Reader,
    path: &Path<'_>,
    selection: &Selection,
    document: &str,
    output: &mut StringBuilder,
) -> Option<()> {
    let array_selector = matches!(selection, Selection::Indexes(_) | Selection::Slice(..));
    let filter = matches!(selection, Selection::Filter(_));
    let members = matches!(selection, Selection::Members(_));
    match reader.read_selection_parent(path, document, &[]) {
        // The runtime query uses WITHOUT ARRAY WRAPPER and returns NULL for a scalar.
        _ if matches!(selection, Selection::Length) => output.append_null(),
        Ok(Some(Value::CapturedContainer(raw)))
            if (!array_selector || raw.starts_with('[')) && (!members || raw.starts_with('{')) =>
        {
            match write_selection(raw, selection, false, false, output).ok()? {
                SelectionWrite::Written => {
                    super::check_string_capacity(output.values_slice().len(), 0).ok()?;
                    output.append_value("");
                }
                SelectionWrite::FilterError => output.append_null(),
            }
        }
        Ok(Some(_)) if members => output.append_null(),
        Ok(Some(Value::Missing)) => output.append_value("[]"),
        Ok(Some(_)) if !filter && (path.lax || !array_selector) => output.append_value("[]"),
        _ => output.append_null(),
    }
    Some(())
}

#[cfg(test)]
#[test]
fn runtime_query_numeric_filter_qualifies_only_verified_paths() {
    let documents: ArrayRef = Arc::new(StringArray::from(vec![
        r#"{"a":[{"n":2},{"n":1.00000000000000000001},{"n":1},{"n":"2"}]}"#,
        "{}",
        "{}",
        r#"{"a":{"n":-1}}"#,
        r#"{"a":3}"#,
    ]));
    let paths: ArrayRef = Arc::new(StringArray::from(vec![
        "$.a[?(@.n > 1)]",
        "lax $.a[?(@.n > 1)]",
        "strict $.a[?(@.n > 1)]",
        "$.a[?(@.n<=-1)]",
        "$.a[?(@.n > 1)]",
    ]));
    let actual = runtime_json_path(&[documents, paths], &[], RuntimeJsonProjection::Query).unwrap();
    assert_eq!(
        actual.as_ref(),
        &StringArray::from(vec![
            Some(r#"[{"n":2},{"n":1.00000000000000000001}]"#),
            Some("[]"),
            None,
            Some(r#"[{"n":-1}]"#),
            None,
        ])
    );

    let documents: ArrayRef = Arc::new(StringArray::from(vec!["{}"]));
    for path in ["$.a[?(@.n==01)]", "$.a[?(@.n>0)].n[*]", "$.a[?(@.n>1.5)]"] {
        let paths: ArrayRef = Arc::new(StringArray::from(vec![path]));
        assert!(runtime_json_path(
            &[documents.clone(), paths],
            &[],
            RuntimeJsonProjection::Query
        )
        .is_none());
    }
}

#[cfg(test)]
#[test]
fn runtime_query_filter_equality_projects_members_without_a_java_evaluator() {
    let document = r#"{"a":[{"n":1.0,"t":{"v":10}},{"n":"1","t":null},{"n":"1.0","t":12},
        {"t":13},{"n":1.000000000000000001,"t":14},{"n":1}]}"#;
    let documents: ArrayRef = Arc::new(StringArray::from(vec![document; 5]));
    let paths: ArrayRef = Arc::new(StringArray::from(vec![
        "$.a[?(@.n==1)].t",
        "$.a[?(@.n!=1)].t",
        "$.a[?(@.n)].t",
        "$.a[?(@.n>=1)].t.v",
        "$.a[?(@.n==-1)].t",
    ]));
    let actual = runtime_json_path(&[documents, paths], &[], RuntimeJsonProjection::Query).unwrap();
    assert_eq!(
        actual.as_ref(),
        &StringArray::from(vec![
            r#"[{"v":10},null]"#,
            "[12,13,14]",
            r#"[{"v":10},null,12,14]"#,
            "[10]",
            "[]",
        ])
    );
}

#[cfg(test)]
#[test]
fn runtime_query_terminal_selectors_apply_their_released_result_policies() {
    let documents: ArrayRef = Arc::new(StringArray::from(vec![
        r#"{"a":[{"n":2},{"n":null},{"m":3}]}"#,
        r#"{"a":[{"n":2},{"n":null},{"m":3}]}"#,
        r#"{"a":[1,2,3]}"#,
        r#"{"a":[1,2,3]}"#,
        r#"{"a":{"n":3}}"#,
        r#"{"a":{"n":3}}"#,
        r#"{"a":{"n":3}}"#,
    ]));
    let paths: ArrayRef = Arc::new(StringArray::from(vec![
        "$.a[?(@.n)]",
        "$.a[*].n",
        "$.a[0,-1,0]",
        "$.a[-2:]",
        "strict $.a[0:1]",
        "lax $.a[0:1]",
        "$.a..n",
    ]));
    let actual = runtime_json_path(&[documents, paths], &[], RuntimeJsonProjection::Query).unwrap();
    assert_eq!(
        actual.as_ref(),
        &StringArray::from(vec![
            Some(r#"[{"n":2},{"n":null}]"#),
            Some("[2,null]"),
            Some("[1,3,1]"),
            Some("[2,3]"),
            None,
            Some("[]"),
            Some("[3]"),
        ])
    );
    let documents: ArrayRef = Arc::new(StringArray::from(vec!["{}"]));
    for path in ["$.a[:]", "$.a.length(1)", r#"$.a["x","bad name"]"#] {
        let paths: ArrayRef = Arc::new(StringArray::from(vec![path]));
        assert!(runtime_json_path(
            &[documents.clone(), paths],
            &[],
            RuntimeJsonProjection::Query
        )
        .is_none());
    }
}

#[cfg(test)]
#[test]
fn runtime_query_member_unions_and_size_use_the_default_result_policy() {
    let documents: ArrayRef = Arc::new(StringArray::from(vec![
        r#"{"a":{"n":2,"x":null,"y":3}}"#,
        r#"{"a":{"n":2,"x":null,"y":3}}"#,
        r#"{"a":{"n":2,"x":null,"y":3}}"#,
        r#"{"a":[{"x":3}]}"#,
        r#"{"a":{"x":3}}"#,
        r#"{"t":4}"#,
        r#"{"a":[{"x":3}]}"#,
    ]));
    let paths: ArrayRef = Arc::new(StringArray::from(vec![
        "$.a['x','n','absent']",
        r#"strict $.a["x", "x", "n"]"#,
        "$.a['absent','missing']",
        "lax $.a['x','y']",
        "$.a.length()",
        "lax $.a['x','y']",
        "$.a.size()",
    ]));
    let actual = runtime_json_path(&[documents, paths], &[], RuntimeJsonProjection::Query).unwrap();
    assert_eq!(
        actual.as_ref(),
        &StringArray::from(vec![
            Some(r#"{"n":2,"x":null}"#),
            Some(r#"{"n":2,"x":null}"#),
            Some("{}"),
            None,
            None,
            None,
            None,
        ])
    );
}

#[cfg(test)]
#[test]
fn runtime_value_size_counts_unique_members_and_preserves_null_result_policies() {
    let documents: ArrayRef = Arc::new(StringArray::from(vec![
        r#"{"a":{"n":2,"n":null,"y":3}}"#,
        r#"{"a":[]}"#,
        r#"{"a":[1,1,null]}"#,
        r#"{"a":"text"}"#,
        r#"{"a":null}"#,
        r#"{}"#,
        r#"{"a":[1],"malformed":[}"#,
        r#"{"a":[{"n":5},{"n":6}]}"#,
        r#"{"a":[{"n":5},{"n":6}]}"#,
        r#"{"a":{"n":3}}"#,
    ]));
    let paths: ArrayRef = Arc::new(StringArray::from(vec![
        "$.a.size()",
        "lax $.a.length()",
        "$.a.length()",
        "$.a.size()",
        "$.a.length()",
        "$.a.length()",
        "$.a.size()",
        "$.a[*].n",
        "lax $.a[0,1].n",
        r#"$['a']["n"]"#,
    ]));
    for version in [
        RuntimeJsonProjection::Value,
        RuntimeJsonProjection::LegacyValue,
    ] {
        let actual = runtime_json_path(&[documents.clone(), paths.clone()], &[], version).unwrap();
        assert_eq!(
            actual.as_ref(),
            &StringArray::from(vec![
                Some("2"),
                Some("0"),
                Some("3"),
                None,
                None,
                None,
                None,
                None,
                None,
                Some("3"),
            ])
        );
    }
}

/// Parse each selected path once per batch and retain its borrowed text. The
/// parser either accepts a planned literal or validates the runtime path.
pub(super) struct PathInputs<'a, P, F> {
    literal: Option<P>,
    values: Option<&'a StringArray>,
    parsed: ahash::HashMap<&'a str, P>,
    parse: F,
}

impl<'a, P, F: Fn(&'a str) -> Option<P>> PathInputs<'a, P, F> {
    pub fn new(input: &'a ColumnarValue, parse: F) -> DataFusionResult<Self> {
        let (literal, values) = match input {
            ColumnarValue::Scalar(_) => {
                let literal = super::json_value::literal(input)?
                    .map(|text| {
                        parse(text).ok_or_else(|| {
                            DataFusionError::Execution("Unverified SQL/JSON path".into())
                        })
                    })
                    .transpose()?;
                (literal, None)
            }
            ColumnarValue::Array(input) => (None, Some(as_string_array(input)?)),
        };
        Ok(Self {
            literal,
            values,
            parsed: ahash::HashMap::default(),
            parse,
        })
    }

    pub fn path(&mut self, row: usize) -> DataFusionResult<Option<&P>> {
        let Some(values) = self.values else {
            return Ok(self.literal.as_ref());
        };
        if values.is_null(row) {
            return Ok(None);
        }
        let text = values.value(row);
        use std::collections::hash_map::Entry;
        let parsed = match self.parsed.entry(text) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry
                .insert((self.parse)(text).ok_or_else(|| {
                    DataFusionError::Execution("Unverified SQL/JSON path".into())
                })?),
        };
        Ok(Some(parsed))
    }
}

#[derive(Debug)]
pub(super) struct Path<'a> {
    pub lax: bool,
    steps: Vec<Step<'a>>,
    identifier: &'static regex::Regex,
    legacy_decimal_exponent: bool,
}

#[derive(Debug)]
enum Step<'a> {
    Member(Cow<'a, str>),
    Index(i32),
    Wildcard,
    IndexUnion,
}

fn indefinite(steps: &[Step<'_>]) -> bool {
    matches!(steps.last(), Some(Step::Wildcard | Step::IndexUnion))
}

impl<'a> Path<'a> {
    pub fn definite(&self) -> bool {
        self.steps
            .iter()
            .all(|step| matches!(step, Step::Member(_) | Step::Index(_)))
    }

    // The Java encoder normalizes the mode and admits this same path grammar.
    pub fn parse(path: &'a str, unicode: &str) -> Option<Self> {
        static IDENTIFIERS: std::sync::LazyLock<[regex::Regex; 4]> =
            std::sync::LazyLock::new(|| {
                const CATEGORIES: &str =
                    r"[\p{L}\p{Nl}\p{Sc}\p{Pc}\p{Nd}\p{Mc}\p{Mn}\p{Cf}\x7f-\x9f]";
                ["10.0", "13.0", "15.0", "16.0"].map(|version| {
                    regex::Regex::new(&format!(r"[{CATEGORIES}&&\p{{Age={version}}}]")).unwrap()
                })
            });
        let identifier = &IDENTIFIERS[match unicode {
            "10.0" => 0,
            "13.0" => 1,
            "15.0" => 2,
            "16.0" => 3,
            _ => return None,
        }];
        let (lax, mut text) = if let Some(text) = path.strip_prefix("lax ") {
            (true, text)
        } else {
            (false, path.strip_prefix("strict ").unwrap_or(path))
        };
        text = text.strip_prefix('$')?;
        let mut steps = Vec::new();
        while !text.is_empty() {
            if let Some(rest) = text.strip_prefix("[*]") {
                steps.push(Step::Wildcard);
                text = rest;
            } else if let Some(rest) = text.strip_prefix('.') {
                let end = rest.find(['.', '[']).unwrap_or(rest.len());
                let name = &rest[..end];
                if !is_identifier(name) {
                    return None;
                }
                steps.push(Step::Member(Cow::Borrowed(name)));
                text = &rest[end..];
            } else if text.starts_with("['") || text.starts_with("[\"") {
                let quote = text.as_bytes()[1] as char;
                let rest = &text[2..];
                let mut escaped = false;
                let mut end = 0;
                while end < rest.len() {
                    match rest.as_bytes()[end] {
                        b'\\' => {
                            escaped = true;
                            end += 2;
                        }
                        byte if byte == quote as u8 => break,
                        _ => end += 1,
                    }
                }
                if end >= rest.len() || !rest[end + 1..].starts_with(']') {
                    return None;
                }
                let name = if escaped {
                    if quote != '"' {
                        return None;
                    }
                    Cow::Owned(serde_json::from_str::<String>(&text[1..end + 3]).ok()?)
                } else {
                    let name = &rest[..end];
                    if name.bytes().any(|b| b < 0x20) {
                        return None;
                    }
                    Cow::Borrowed(name)
                };
                steps.push(Step::Member(name));
                text = &rest[end + 2..];
            } else {
                let rest = text.strip_prefix('[')?;
                let end = rest.find(']')?;
                let mut indexes = rest[..end].split(',');
                let mut step = Step::Index(parse_index(indexes.next()?)?);
                for index in indexes {
                    parse_index(index)?;
                    step = Step::IndexUnion;
                }
                steps.push(step);
                text = &rest[end + 1..];
            }
        }
        // Every admitted continuation after a wildcard or index union returns a collection.
        // Jayway skips missing member/index branches after that point. These SQL functions
        // observe only the collection marker: validate every step, then retain the definite
        // prefix and first branching selector without allocating or enumerating matches.
        if let Some(index) = steps
            .iter()
            .position(|step| matches!(step, Step::Wildcard | Step::IndexUnion))
        {
            steps.truncate(index + 1);
        }
        Some(Self {
            lax,
            steps,
            identifier,
            legacy_decimal_exponent: matches!(unicode, "10.0" | "13.0"),
        })
    }

    #[cfg(test)]
    pub fn read<'s>(&self, input: &'s str) -> Result<Value<'s>, ()> {
        self.apply_policy(self.parse_with_buffer(input, 4000))
    }

    #[cfg(test)]
    fn parse_with_buffer<'s>(
        &self,
        input: &'s str,
        buffer_size: usize,
    ) -> Result<(Value<'s>, bool), ()> {
        self.parse_with_profile(input, buffer_size, false)
    }

    fn parse_with_profile<'s>(
        &self,
        input: &'s str,
        buffer_size: usize,
        legacy: bool,
    ) -> Result<(Value<'s>, bool), ()> {
        self.parse_escaped_with_profile(input, buffer_size, legacy, &[])
    }

    fn parse_escaped_with_profile<'s>(
        &self,
        input: &'s str,
        buffer_size: usize,
        legacy: bool,
        surrogate_escapes: &'s [usize],
    ) -> Result<(Value<'s>, bool), ()> {
        self.parse_selected(input, buffer_size, legacy, surrogate_escapes, false)
    }

    fn parse_selected<'s>(
        &self,
        input: &'s str,
        buffer_size: usize,
        legacy: bool,
        surrogate_escapes: &'s [usize],
        capture_containers: bool,
    ) -> Result<(Value<'s>, bool), ()> {
        let mut parser = Parser {
            input,
            surrogate_escapes,
            pos: 0,
            identifier: self.identifier,
            legacy_decimal_exponent: self.legacy_decimal_exponent,
            buffer_size,
            legacy,
            capture_containers,
        };
        parser.whitespace();
        let root_null = parser.remaining().starts_with("null");
        parser
            .value(Some(&self.steps), 0)
            .map(|value| (value, root_null))
    }

    fn apply_policy<'s>(&self, parsed: Result<(Value<'s>, bool), ()>) -> Result<Value<'s>, ()> {
        match parsed {
            Ok((_, true)) => Err(()), // Jayway cannot construct a context from Java null.
            // Suppressed path failures return an empty collection for an indefinite path.
            // Invalid documents still follow the separate parse-error arm below.
            Ok((Value::Missing, _)) if self.lax && indefinite(&self.steps) => Ok(Value::Container),
            Ok((Value::Missing | Value::Null, _)) if !self.lax => Err(()),
            Ok((value, _)) => Ok(value),
            Err(()) if self.lax => Ok(Value::Missing),
            Err(()) => Err(()),
        }
    }
}

fn parse_index(text: &str) -> Option<i32> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn is_identifier(name: &str) -> bool {
    name.chars()
        .next()
        .is_some_and(|c| c.is_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_alphanumeric() || c == '_')
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub(super) enum Value<'a> {
    Missing,
    Null,
    Container,
    CapturedContainer(&'a str),
    String(&'a str),
    DecodedString(&'a str),
    Number(&'a str),
    LegacyFloat(f64),
    Boolean(bool),
}

impl Value<'_> {
    pub fn text(&self) -> Option<Cow<'_, str>> {
        match self {
            Self::String(value) => Some(unescape(value)),
            Self::DecodedString(value) => Some(Cow::Borrowed(value)),
            Self::Number(value) => Some(number_text(value)),
            Self::LegacyFloat(value) => {
                let mut bytes = Vec::new();
                streamfusion_bridge::jdk_double::jdk_double_to_string(*value, &mut bytes);
                Some(Cow::Owned(String::from_utf8(bytes).unwrap()))
            }
            Self::Boolean(value) => Some(Cow::Borrowed(if *value { "true" } else { "false" })),
            _ => None,
        }
    }
}

#[derive(Clone)]
struct Parser<'a> {
    input: &'a str,
    surrogate_escapes: &'a [usize],
    pos: usize,
    identifier: &'static regex::Regex,
    legacy_decimal_exponent: bool,
    buffer_size: usize,
    legacy: bool,
    capture_containers: bool,
}

impl<'a> Parser<'a> {
    fn remaining(&self) -> &'a str {
        &self.input[self.pos..]
    }

    fn whitespace(&mut self) {
        while self.peek().is_some_and(|b| b" \t\r\n".contains(&b)) {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.pos).copied()
    }

    fn consume(&mut self, byte: u8) -> bool {
        if self.peek() == Some(byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn value(&mut self, path: Option<&[Step<'_>]>, depth: usize) -> Result<Value<'a>, ()> {
        self.whitespace();
        let selected = path.is_some_and(|steps| steps.is_empty());
        let value = match self.peek().ok_or(())? {
            b'{' | b'[' => {
                if !self.legacy && depth >= 1000 {
                    return Err(());
                }
                // Jackson 2.14 has no nesting limit. Grow the stack rather than aborting
                // the task JVM on deeply nested documents in that profile.
                if self.legacy && depth % 64 == 0 {
                    return stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
                        self.container(path, depth + 1)
                    });
                }
                return self.container(path, depth + 1);
            }
            b'"' => {
                Value::String(self.string(if self.legacy { usize::MAX } else { 20_000_000 })?)
            }
            b't' => {
                self.literal("true")?;
                Value::Boolean(true)
            }
            b'f' => {
                self.literal("false")?;
                Value::Boolean(false)
            }
            b'n' => {
                self.literal("null")?;
                Value::Null
            }
            b'-' | b'0'..=b'9' => {
                let raw = self.number(depth == 0)?;
                if self.legacy && raw.contains(['.', 'e', 'E']) {
                    Value::LegacyFloat(raw.parse::<f64>().map_err(|_| ())?)
                } else {
                    Value::Number(raw)
                }
            }
            _ => return Err(()),
        };
        Ok(if matches!(path, Some([Step::Wildcard])) {
            Value::Container
        } else if selected {
            value
        } else {
            Value::Missing
        })
    }

    fn container(&mut self, path: Option<&[Step<'_>]>, depth: usize) -> Result<Value<'a>, ()> {
        let start = self.pos;
        let capture = self.capture_containers && path.is_some_and(|steps| steps.is_empty());
        let object = self.consume(b'{');
        if !object {
            self.pos += 1; // '[' was checked by value().
        }
        let end = if object { b'}' } else { b']' };
        let mut result = if path.is_some_and(|steps| {
            steps.is_empty()
                || matches!(steps, [Step::Wildcard])
                || (!object && matches!(steps, [Step::IndexUnion]))
                // Jayway skips out-of-range indexes, even in strict mode. An indefinite
                // path then returns an empty collection; missing properties still fail.
                || (!object && matches!(steps.first(), Some(Step::Index(_))) && indefinite(steps))
        }) {
            Value::Container
        } else {
            Value::Missing
        };
        self.whitespace();
        if self.consume(end) {
            return Ok(if capture {
                Value::CapturedContainer(&self.input[start..self.pos])
            } else {
                result
            });
        }
        let selected_index = match path.and_then(|steps| steps.first()) {
            Some(Step::Index(index)) if !object => {
                if *index < 0 {
                    self.array_length(depth)?
                        .checked_sub(index.unsigned_abs() as usize)
                } else {
                    Some(*index as usize)
                }
            }
            _ => None,
        };
        let mut index = 0;
        loop {
            self.whitespace();
            let matches = if object {
                let key = self.string(if self.legacy { usize::MAX } else { 50_000 })?;
                self.whitespace();
                if !self.consume(b':') {
                    return Err(());
                }
                match path.and_then(|steps| steps.first()) {
                    Some(Step::Member(name)) => key_matches(key, name),
                    _ => false,
                }
            } else {
                selected_index == Some(index)
            };
            let child = self.value(if matches { path.map(|p| &p[1..]) } else { None }, depth)?;
            if matches {
                // Jackson keeps the last duplicate member, including a replacement with no match.
                result = child;
            }
            self.whitespace();
            if self.consume(end) {
                return Ok(if capture {
                    Value::CapturedContainer(&self.input[start..self.pos])
                } else {
                    result
                });
            }
            if !self.consume(b',') {
                return Err(());
            }
            index += 1;
        }
    }

    // Count a negative-index array without retaining its values. The normal pass still selects
    // the requested subtree and validates every member, including fields after the selected one.
    fn array_length(&self, depth: usize) -> Result<usize, ()> {
        let mut parser = self.clone();
        let mut count = 0;
        loop {
            parser.value(None, depth)?;
            count += 1;
            parser.whitespace();
            if parser.consume(b']') {
                return Ok(count);
            }
            if !parser.consume(b',') {
                return Err(());
            }
        }
    }

    fn string(&mut self, max_units: usize) -> Result<&'a str, ()> {
        if self.peek() != Some(b'"') {
            return Err(());
        }
        let start = self.pos + 1;
        // IgnoredAny uses serde_json's allocation-free string scanner and accepts lone
        // escaped surrogates. Deserializing a Rust String would reject those Flink inputs.
        let mut token = serde_json::Deserializer::from_str(self.remaining())
            .into_iter::<serde::de::IgnoredAny>();
        token.next().ok_or(())?.map_err(|_| ())?;
        self.pos += token.byte_offset();
        let raw = &self.input[start..self.pos - 1];
        if raw.len() > max_units && unescape(raw).encode_utf16().count() > max_units {
            return Err(());
        }
        Ok(raw)
    }

    fn literal(&mut self, literal: &str) -> Result<(), ()> {
        if !self.remaining().starts_with(literal) {
            return Err(());
        }
        self.pos += literal.len();
        if self
            .remaining()
            .chars()
            .next()
            .is_some_and(|ch| identifier_suffix(ch, self.identifier))
        {
            return Err(());
        }
        Ok(())
    }

    fn number(&mut self, root: bool) -> Result<&'a str, ()> {
        let start = self.pos;
        self.consume(b'-');
        let integer_start = self.pos;
        if !self.consume(b'0') && self.digits() == 0 {
            return Err(());
        }
        let integer = self.pos - integer_start;
        let fraction = if self.consume(b'.') {
            let count = self.digits();
            if count == 0 {
                return Err(());
            }
            count
        } else {
            0
        };
        let mut exponent_digits = 0;
        if self.consume(b'e') || self.consume(b'E') {
            let negative = self.consume(b'-');
            if !negative {
                self.consume(b'+');
            }
            let exponent_start = self.pos;
            exponent_digits = self.digits();
            if exponent_digits == 0 {
                return Err(());
            }
            if !self.legacy {
                let digits = self.input[exponent_start..self.pos].trim_start_matches('0');
                let exponent = if digits.is_empty() {
                    0
                } else {
                    digits.parse::<i64>().map_err(|_| ())?
                };
                // Below 500 chars Jackson uses the JDK constructor. JDK 17 caps the exponent
                // itself; later admitted JDKs and FastDoubleParser only require the scale to fit.
                if self.legacy_decimal_exponent
                    && self.pos - start < 500
                    && exponent > i64::from(i32::MAX)
                {
                    return Err(());
                }
                let scale = (fraction as i64)
                    .checked_sub(if negative { -exponent } else { exponent })
                    .ok_or(())?;
                i32::try_from(scale).map_err(|_| ())?;
            }
        }
        let number = &self.input[start..self.pos];
        if !self.number_length_valid(start, integer, fraction, exponent_digits)
            || (root && self.peek().is_some_and(|b| !b" \t\r\n".contains(&b)))
        {
            return Err(());
        }
        Ok(number)
    }

    fn number_length_valid(
        &self,
        start: usize,
        integer: usize,
        fraction: usize,
        exponent: usize,
    ) -> bool {
        if self.legacy {
            return true;
        }
        let digits = integer + fraction + exponent;
        if digits <= 1000 {
            return true;
        }
        if (fraction == 0 && exponent == 0) || digits > 1002 {
            return false;
        }
        // ReaderBasedJsonParser._parseNumber2 counts an absent fraction/exponent as -1.
        // It is entered for a leading zero, EOF, or a number crossing the actual input buffer.
        let number = self.input[start..self.pos].trim_start_matches('-');
        let slow = number.starts_with('0') || self.pos == self.input.len() || {
            let units = self.units_before(self.input.len());
            units > 32768
                && self.units_before(start) / self.buffer_size
                    != self.units_before(self.pos) / self.buffer_size
        };
        slow && digits - usize::from(fraction == 0) - usize::from(exponent == 0) <= 1000
    }

    fn units_before(&self, position: usize) -> usize {
        self.input[..position].encode_utf16().count()
            - 5 * self
                .surrogate_escapes
                .partition_point(|offset| *offset < position)
    }

    fn digits(&mut self) -> usize {
        let start = self.pos;
        while self.peek().is_some_and(|b| b.is_ascii_digit()) {
            self.pos += 1;
        }
        self.pos - start
    }
}

fn identifier_suffix(ch: char, identifier: &regex::Regex) -> bool {
    // Jackson checks the next UTF-16 code unit, so a supplementary code point terminates a token.
    if ch > '\u{ffff}' || ch < '0' {
        return false;
    }
    if ch.is_ascii() {
        return ch.is_ascii_alphanumeric() || ch == '_' || ch == '\u{7f}';
    }
    identifier.is_match(ch.encode_utf8(&mut [0; 4]))
}

fn key_matches(raw: &str, name: &str) -> bool {
    if !raw.contains('\\') {
        return raw == name;
    }
    unescape_utf16(raw).into_iter().eq(name.encode_utf16())
}

fn unescape(raw: &str) -> Cow<'_, str> {
    if !raw.contains('\\') {
        return Cow::Borrowed(raw);
    }
    Cow::Owned(
        char::decode_utf16(unescape_utf16(raw))
            .map(|ch| ch.unwrap_or('?'))
            .collect(),
    )
}

pub(super) fn unescape_utf16(raw: &str) -> Vec<u16> {
    let mut units = Vec::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            units.extend_from_slice(ch.encode_utf16(&mut [0; 2]));
            continue;
        }
        let unit = match chars.next().unwrap() {
            '"' => b'"' as u16,
            '\\' => b'\\' as u16,
            '/' => b'/' as u16,
            'b' => 8,
            'f' => 12,
            'n' => 10,
            'r' => 13,
            't' => 9,
            'u' => (0..4).fold(0, |n, _| {
                n * 16 + chars.next().unwrap().to_digit(16).unwrap() as u16
            }),
            _ => unreachable!("validated JSON escape"),
        };
        units.push(unit);
    }
    units
}

fn number_text(raw: &str) -> Cow<'_, str> {
    if !raw.contains(['.', 'e', 'E']) {
        return Cow::Borrowed(if raw == "-0" { "0" } else { raw });
    }
    let (mantissa, exponent) = raw.split_once(['e', 'E']).unwrap_or((raw, "0"));
    let exponent = exponent.parse::<i64>().unwrap_or(0);
    let fraction = mantissa.split_once('.').map_or(0, |(_, part)| part.len());
    let scale = fraction as i64 - exponent;
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let significant = digits.trim_start_matches('0');
    let significant = if significant.is_empty() {
        "0"
    } else {
        significant
    };
    let adjusted = significant.len() as i64 - scale - 1;
    let mut output = String::new();
    if raw.starts_with('-') && significant != "0" {
        output.push('-');
    }
    if scale >= 0 && adjusted >= -6 {
        let point = significant.len() as i64 - scale;
        if point <= 0 {
            output.push_str("0.");
            output.extend(std::iter::repeat_n('0', (-point) as usize));
            output.push_str(significant);
        } else {
            let point = point as usize;
            output.push_str(&significant[..point]);
            if point < significant.len() {
                output.push('.');
                output.push_str(&significant[point..]);
            }
        }
    } else {
        output.push_str(&significant[..1]);
        if significant.len() > 1 {
            output.push('.');
            output.push_str(&significant[1..]);
        }
        use std::fmt::Write;
        write!(output, "E{adjusted:+}").unwrap();
    }
    Cow::Owned(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(text: &str) -> Path<'_> {
        Path::parse(text, "13.0").unwrap()
    }

    #[test]
    fn legacy_profile_uses_double_values_and_pre_constraint_limits() {
        let root = path("$");
        let mut legacy = Reader::new(4000).with_legacy_semantics(true);
        for (raw, expected) in [
            ("1.2300", "1.23"),
            ("-0.0", "-0.0"),
            ("1e309", "Infinity"),
            ("1e-9999999999", "0.0"),
        ] {
            assert_eq!(legacy.read(&root, raw).unwrap().text().unwrap(), expected);
        }
        let long = "1".repeat(1001);
        assert!(legacy.read(&root, &long).is_ok());
        assert!(Reader::new(4000).read(&root, &long).is_err());
        let member = format!("{{\"{}\":1}}", "x".repeat(50_001));
        assert!(legacy.read(&root, &member).is_ok());
        assert!(Reader::new(4000).read(&root, &member).is_err());
    }

    #[test]
    fn escaped_members_preserve_utf16_identity_before_output_conversion() {
        let selected = path("lax $['?']");
        for input in [r#"{"\uD800":1}"#, r#"{"\uDC00":2}"#] {
            assert_eq!(selected.read(input), Ok(Value::Missing));
        }
        for (input, expected) in [
            (r#"{"?":3}"#, "3"),
            (r#"{"?":4,"\uD800":5}"#, "4"),
            (r#"{"\uD800":6,"?":7}"#, "7"),
            (r#"{"?":8,"\u003f":9}"#, "9"),
            (r#"{"\u003f":10,"?":11}"#, "11"),
        ] {
            assert_eq!(selected.read(input), Ok(Value::Number(expected)));
        }
        assert!(key_matches(r"\uD83D\uDE00", "😀"));
        assert!(!key_matches(r"\uD800", "�"));
        assert!(!key_matches(r"\uD800x\uDC00", "?x?"));
        assert!(key_matches(r"\u7528户", "用户"));
    }

    #[test]
    fn definite_path_grammar() {
        for text in [
            "$",
            "strict $.a.b[0]",
            "lax $['a b'][2147483647]",
            "$[01].a",
            "$.\u{7528}\u{6237}['\u{59d3}.\u{540d}']",
            "$[\"O'Reilly\"]",
            "$['a\"b']",
            "$['']",
            "$[\"\"][''].a[0]",
            "$[*]",
            "$.a[-1][*]",
            "$[*].a",
            "$[*][*][-1]",
            "$[0,2,-1]",
            "$[-2147483648,2147483647].a[*]",
            "$[*][0,0]",
        ] {
            assert!(Path::parse(text, "13.0").is_some(), "{text}");
        }
        for text in [
            "",
            "a",
            "$.a.*",
            "$[*].length()",
            "$[*][1:2]",
            "$[*][?(@.a)]",
            "$..a",
            "$[-2147483649]",
            "$[2147483648]",
            "$[]",
            "$[0,]",
            "$[,1]",
            "$[0,+1]",
            "$[0,2147483648]",
            "$[*][0,-2147483649]",
            "$[0,1:2]",
            "$['a\\b']",
            "$[\"a\",\"b\"]",
            "$['a\n']",
        ] {
            assert!(Path::parse(text, "13.0").is_none(), "{text}");
        }
    }

    #[test]
    fn wildcards_keep_collections_and_path_errors_distinct() {
        for (text, input, matched) in [
            ("$[*]", "{}", true),
            ("$[*]", "[]", true),
            ("$[*]", "false", true),
            ("$[*]", "1", true),
            ("$.a[*]", r#"{"a":null}"#, true),
            ("$.a[*]", r#"{"a":[null,1,2]}"#, true),
            ("$.a[*]", "{}", false),
            ("$.a[*]", "[]", false),
            ("$.a[*]", "false", false),
            ("$[1].missing[*]", "[]", true),
            ("$[-2].missing[*]", "[{}]", true),
            ("$[-2].missing[*]", "[{},{}]", false),
            ("$.a[1][*]", r#"{"a":null}"#, false),
            ("$.a[1][*]", r#"{"a":{}}"#, false),
            ("$.a[1][*]", r#"{"a":[]}"#, true),
            ("$.a[1].x[*]", r#"{"a":[{},{}],"a":[]}"#, true),
            ("$.a[1].x[*]", r#"{"a":[],"a":[{},{}]}"#, false),
            (
                "$[*].missing[-1][*]",
                r#"[{},null,1,{"missing":[]} ]"#,
                true,
            ),
            ("$.a[*].x[0]", r#"{"a":{}}"#, true),
            ("$.a[*].x[0]", r#"{"a":null}"#, true),
            ("$.a[*].x[0]", "{}", false),
        ] {
            assert_eq!(
                path(text).read(input),
                if matched {
                    Ok(Value::Container)
                } else {
                    Err(())
                },
                "{text}: {input}"
            );
            assert_eq!(
                path(&format!("lax {text}")).read(input),
                Ok(Value::Container)
            );
        }
        for text in ["$[*]", "$.a[*]", "$[1].missing[*]"] {
            for input in ["null", "null trailing"] {
                assert_eq!(path(text).read(input), Err(()));
                assert_eq!(path(&format!("lax {text}")).read(input), Err(()));
            }
            for input in [
                "invalid",
                r#"{"a":[],"bad":[}"#,
                r#"{"a":[],"bad":1e2147483648}"#,
            ] {
                assert_eq!(path(text).read(input), Err(()));
                assert_eq!(path(&format!("lax {text}")).read(input), Ok(Value::Missing));
            }
        }
    }

    #[test]
    fn index_unions_require_arrays_but_keep_empty_and_duplicate_results_as_collections() {
        for (text, input, matched) in [
            ("$[0,1]", "[]", true),
            ("$[0,0]", "[null]", true),
            ("$[-2147483648,2147483647]", "[]", true),
            ("$[0,1]", "{}", false),
            ("$[0,1]", "1", false),
            ("$.a[0,1]", r#"{"a":null}"#, false),
            ("$.a[0,1]", r#"{"a":{}}"#, false),
            ("$.a[0,1]", r#"{"a":[]}"#, true),
            ("$.a[0,1]", r#"{"a":[],"a":{}}"#, false),
            ("$.a[0,1]", r#"{"a":{},"a":[]}"#, true),
            ("$[9].missing[0,1]", "[]", true),
            ("$[-2].missing[0,1]", "[{}]", true),
            ("$[-2].missing[0,1]", "[{},{}]", false),
            ("$[0,1].missing[0,1]", "[{},null]", true),
            ("$[*][0,1]", "{}", true),
            ("$[0,1][*]", "{}", false),
        ] {
            assert_eq!(
                path(text).read(input),
                if matched {
                    Ok(Value::Container)
                } else {
                    Err(())
                },
                "{text}: {input}"
            );
            assert_eq!(
                path(&format!("lax {text}")).read(input),
                Ok(Value::Container)
            );
        }
        for text in ["$[0,1]", "$.a[0,1]", "$[*][0,1]"] {
            for input in ["null", "null trailing"] {
                assert_eq!(path(text).read(input), Err(()));
                assert_eq!(path(&format!("lax {text}")).read(input), Err(()));
            }
            for input in [
                "invalid",
                r#"{"a":[],"bad":[}"#,
                r#"{"a":[],"bad":1e2147483648}"#,
            ] {
                assert_eq!(path(text).read(input), Err(()));
                assert_eq!(path(&format!("lax {text}")).read(input), Ok(Value::Missing));
            }
        }
    }

    #[test]
    fn negative_indexes_select_from_the_end_without_skipping_validation() {
        let input = r#"["a",{"x":"b"},["c","d"]]"#;
        for (text, value) in [
            ("$[-3]", "a"),
            ("$[-2].x", "b"),
            ("$[-1][-1]", "d"),
            ("$[-1][-0]", "c"),
            ("$[-0003]", "a"),
        ] {
            assert_eq!(path(text).read(input), Ok(Value::String(value)));
        }
        for text in ["$[-4]", "$[-2147483648]", "$[2147483647]"] {
            assert!(path(text).read(input).is_err());
            assert_eq!(path(&format!("lax {text}")).read(input), Ok(Value::Missing));
        }
        for input in ["[]", "{}", "false", "42", r#""scalar""#] {
            assert_eq!(path("lax $[-1]").read(input), Ok(Value::Missing));
        }
        assert_eq!(path("lax $[-1]").read("[null]"), Ok(Value::Null));
        assert_eq!(
            path("$[-1]").read(r#"["a","b"] trailing"#),
            Ok(Value::String("b"))
        );
        assert_eq!(path("$[-1]").read(r#"[{"a":0},{}]"#), Ok(Value::Container));
        for input in [
            r#"["ok",{"bad":1e2147483648}]"#,
            r#"[{"bad":1e2147483648},"ok"]"#,
            r#"["ok",]"#,
        ] {
            assert!(path("$[-1]").read(input).is_err());
            assert_eq!(path("lax $[-1]").read(input), Ok(Value::Missing));
        }
    }

    #[test]
    fn unicode_and_quoted_members_keep_last_duplicate_values() {
        let input = r#"{"用户":{"姓.名":"old","姓.名":"new"},"O'Reilly":true,"a\"b":42}"#;
        assert_eq!(
            path("$.用户['姓.名']").read(input),
            Ok(Value::String("new"))
        );
        assert_eq!(
            path("$[\"O'Reilly\"]").read(input),
            Ok(Value::Boolean(true))
        );
        assert_eq!(path("$['a\"b']").read(input), Ok(Value::Number("42")));
    }

    #[test]
    fn duplicate_ancestors_replace_the_entire_selected_subtree() {
        let path = path("lax $.a.b[1]");
        assert_eq!(path.read(r#"{"a":{"b":[0,1]},"a":{}}"#), Ok(Value::Missing));
        assert_eq!(
            path.read(r#"{"a":{},"a":{"b":[0,1]}}"#),
            Ok(Value::Number("1"))
        );
        assert_eq!(
            path.read(r#"{"\u0061":{"b":[0,"ok"]}}"#),
            Ok(Value::String("ok"))
        );
        assert_eq!(
            path.read(r#"{"a":{"b":[0,1]},"other":[}"#),
            Ok(Value::Missing)
        );
    }

    #[test]
    fn strict_lax_and_document_null_are_distinct() {
        for document in ["{}", r#"{"a":null}"#, "bad", ""] {
            assert!(path("$.a").read(document).is_err());
            assert!(matches!(
                path("lax $.a").read(document),
                Ok(Value::Missing | Value::Null)
            ));
        }
        assert!(path("lax $.a").read("null").is_err());
        assert_eq!(path("lax $.a").read("nullx"), Ok(Value::Missing));
        assert_eq!(path("$.a").read(r#"{"a":[]}suffix"#), Ok(Value::Container));
    }

    #[test]
    fn validates_first_document_and_jackson_token_terminators() {
        for document in [
            "truex",
            "false_",
            "null\u{301}",
            "true\u{7f}",
            "1,",
            "01",
            "1e+",
            "[1,]",
            r#"{"a":"\q"}"#,
        ] {
            assert!(path("$").read(document).is_err(), "{document}");
        }
        for document in [
            "true,",
            "true\u{1f600}",
            "true\u{0}",
            "true false",
            "\"ok\"garbage",
            "[0]garbage",
        ] {
            assert!(path("$").read(document).is_ok(), "{document}");
        }
        assert!(path("$").read("true\u{870}").is_ok()); // Assigned in Unicode 14, after JDK 17.
        assert!(Path::parse("$", "15.0")
            .unwrap()
            .read("true\u{870}")
            .is_err());
    }

    #[test]
    fn java_11_token_boundaries_use_unicode_10() {
        let java11 = Path::parse("$", "10.0").unwrap();
        let java17 = Path::parse("$", "13.0").unwrap();
        assert!(java11.read("true\u{560}").is_ok()); // Armenian letter assigned in Unicode 11.
        assert!(java17.read("true\u{560}").is_err());
        assert!(java11.read("true\u{531}").is_err());
        assert!(java11.read("true\u{1f600}").is_ok()); // Jackson tests UTF-16 units.
        assert!(java11.read("1e2147483648").is_err());
    }

    #[test]
    fn scalar_text_preserves_big_decimals_and_java_surrogate_replacement() {
        for (document, expected) in [
            ("-0", "0"),
            ("-0.0", "0.0"),
            ("1.2300", "1.2300"),
            ("1e3", "1E+3"),
            ("100e-1", "10.0"),
            ("0.000001", "0.000001"),
            ("0.0000001", "1E-7"),
            ("1e2147483647", "1E+2147483647"),
            ("0e999999999", "0E+999999999"),
            (r#""\ud800x\udc00\ud83d\ude00""#, "?x?\u{1f600}"),
            (r#""a\u0000b""#, "a\0b"),
        ] {
            assert_eq!(
                path("$").read(document).unwrap().text().unwrap(),
                expected,
                "{document}"
            );
        }
        for document in ["1e2147483648", "1e-2147483648", "0.1e-2147483647"] {
            assert!(path("$").read(document).is_err());
        }
        for version in ["15.0", "16.0"] {
            assert_eq!(
                Path::parse("$", version)
                    .unwrap()
                    .read("1e2147483648")
                    .unwrap()
                    .text()
                    .unwrap(),
                "1E+2147483648"
            );
            assert!(Path::parse("$", version)
                .unwrap()
                .read("1e-2147483648")
                .is_err());
        }
        let long = format!("1.{}e2147483648", "0".repeat(490));
        assert!(path("$").read(&long).is_ok());
    }

    #[test]
    fn jackson_constraints_apply_to_unselected_values_too() {
        for depth in [1000, 1001] {
            let document = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
            assert_eq!(path("$").read(&document).is_ok(), depth == 1000);
        }
        assert!(path("$").read(&"1".repeat(1000)).is_ok());
        assert!(path("$").read(&format!("-{}", "1".repeat(1000))).is_ok());
        assert!(path("$").read(&"1".repeat(1001)).is_err());
        assert!(path("$").read(&format!("1.{}", "1".repeat(1000))).is_ok());
        assert!(path("$")
            .read(&format!("[1.{}]", "1".repeat(1000)))
            .is_err());
        assert!(path("$").read(&format!("[0.{}]", "1".repeat(1000))).is_ok());
        for len in [50_000, 50_001] {
            let document = format!(r#"{{"a":1,"{}":2}}"#, "k".repeat(len));
            assert_eq!(path("$.a").read(&document).is_ok(), len == 50_000);
        }
        let document = format!(r#"{{"a":1,"long":"{}"}}"#, "x".repeat(20_000_001));
        assert!(path("$.a").read(&document).is_err());
    }
}
