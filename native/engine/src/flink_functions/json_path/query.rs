use super::{number_text, unescape_utf16, Value};
use simd_json::{Node as TapeNode, StaticNode};
use std::cmp::Ordering;
use std::fmt::{self, Write};

pub(super) fn write_tape(
    nodes: &[TapeNode<'_>],
    legacy: bool,
    out: &mut impl Write,
) -> fmt::Result {
    write_tape_value(nodes, legacy, out, 0)
}

fn write_tape_value(
    nodes: &[TapeNode<'_>],
    legacy: bool,
    out: &mut impl Write,
    depth: usize,
) -> fmt::Result {
    if depth % 64 == 0 {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
            write_tape_inner(nodes, legacy, out, depth)
        })
    } else {
        write_tape_inner(nodes, legacy, out, depth)
    }
}

fn write_tape_inner(
    nodes: &[TapeNode<'_>],
    legacy: bool,
    out: &mut impl Write,
    depth: usize,
) -> fmt::Result {
    use super::simd::width;
    match &nodes[0] {
        TapeNode::String(text) => crate::json_string::write_json_string(out, text),
        TapeNode::Static(StaticNode::Null) => out.write_str("null"),
        TapeNode::Static(StaticNode::Bool(value)) => {
            out.write_str(if *value { "true" } else { "false" })
        }
        TapeNode::Static(StaticNode::I64(value)) => write!(out, "{value}"),
        TapeNode::Static(StaticNode::U64(value)) => write!(out, "{value}"),
        TapeNode::Array { len, .. } => {
            out.write_char('[')?;
            let mut rest = &nodes[1..];
            for index in 0..*len {
                if index != 0 {
                    out.write_char(',')?;
                }
                let (value, tail) = rest.split_at(width(&rest[0]));
                write_tape_value(value, legacy, out, depth + 1)?;
                rest = tail;
            }
            out.write_char(']')
        }
        TapeNode::Object { len, .. } => {
            out.write_char('{')?;
            let mut rest = &nodes[1..];
            if *len <= 1 {
                if *len == 1 {
                    let TapeNode::String(key) = &rest[0] else {
                        return Err(fmt::Error);
                    };
                    crate::json_string::write_json_string(out, key)?;
                    out.write_char(':')?;
                    write_tape_value(&rest[1..], legacy, out, depth + 1)?;
                }
            } else {
                let mut members = Vec::with_capacity(*len);
                for index in 0..*len {
                    let TapeNode::String(key) = &rest[0] else {
                        return Err(fmt::Error);
                    };
                    rest = &rest[1..];
                    let (value, tail) = rest.split_at(width(&rest[0]));
                    members.push((*key, value, index));
                    rest = tail;
                }
                members.sort_by(|left, right| Key::Text(left.0).compare(&Key::Text(right.0)));
                let mut unique = 0;
                let mut start = 0;
                while start < members.len() {
                    let mut end = start + 1;
                    while end < members.len() && members[start].0 == members[end].0 {
                        end += 1;
                    }
                    members[unique] = (members[start].0, members[end - 1].1, members[start].2);
                    unique += 1;
                    start = end;
                }
                members.truncate(unique);
                if legacy {
                    members.sort_unstable_by_key(|member| member.2);
                }
                for (index, (key, value, _)) in members.into_iter().enumerate() {
                    if index != 0 {
                        out.write_char(',')?;
                    }
                    crate::json_string::write_json_string(out, key)?;
                    out.write_char(':')?;
                    write_tape_value(value, legacy, out, depth + 1)?;
                }
            }
            out.write_char('}')
        }
        _ => Err(fmt::Error), // Floating-point tapes retain the original-spelling parser.
    }
}

pub(crate) fn write_container(raw: &str, legacy: bool, out: &mut impl Write) -> fmt::Result {
    let mut parser = TreeParser {
        raw,
        position: 0,
        legacy,
        nodes: Vec::with_capacity(32),
    };
    let root = parser.value(0);
    parser.write(root, out, 0)
}

pub(crate) enum Selection {
    Wildcard,
    WildcardMembers(Vec<String>),
    Length,
    Descendants(Option<String>),
    Filter(Filter),
    Members(Vec<String>),
    Indexes(Vec<i32>),
    Slice(Option<i32>, Option<i32>),
}

pub(crate) struct Filter {
    member: String,
    comparison: Option<(Relation, i32)>,
    members: Vec<String>,
}

enum Relation {
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
    Equal,
    NotEqual,
}

impl Relation {
    fn compares_equality(&self) -> bool {
        matches!(self, Self::Equal | Self::NotEqual)
    }

    fn matches(&self, ordering: Ordering) -> bool {
        match self {
            Self::Less => ordering.is_lt(),
            Self::LessOrEqual => !ordering.is_gt(),
            Self::Greater => ordering.is_gt(),
            Self::GreaterOrEqual => !ordering.is_lt(),
            Self::Equal => ordering.is_eq(),
            Self::NotEqual => !ordering.is_eq(),
        }
    }
}

impl Selection {
    pub fn split(path: &str) -> (&str, Option<Self>) {
        if let Some((prefix, members)) = path.rsplit_once("[*].") {
            let members = members.split('.');
            if members.clone().all(super::is_identifier) {
                return (
                    prefix,
                    Some(Self::WildcardMembers(members.map(str::to_owned).collect())),
                );
            }
        }
        if let Some(prefix) = path.strip_suffix(".length()") {
            return (prefix, Some(Self::Length));
        }
        if let Some((prefix, name)) = path.rsplit_once("..") {
            if name == "*" || super::is_identifier(name) {
                return (
                    prefix,
                    Some(Self::Descendants((name != "*").then(|| name.into()))),
                );
            }
        }
        if let Some((prefix, filter)) = path.rsplit_once("[?(@.") {
            if let Some(filter) = Filter::parse(filter) {
                return (prefix, Some(Self::Filter(filter)));
            }
        }
        for (position, _) in path.rmatch_indices("[\"") {
            let Ok(mut names) = serde_json::from_str::<Vec<String>>(&path[position..]) else {
                continue;
            };
            if names.len() > 1 {
                let mut seen = ahash::HashSet::default();
                names.retain(|name| seen.insert(name.clone()));
                return (&path[..position], Some(Self::Members(names)));
            }
        }
        let Some((prefix, suffix)) = path.rsplit_once('[') else {
            return (path, None);
        };
        let Some(selection) = suffix.strip_suffix(']').and_then(Self::parse) else {
            return (path, None);
        };
        (prefix, Some(selection))
    }

    fn parse(selector: &str) -> Option<Self> {
        if selector == "*" {
            return Some(Self::Wildcard);
        }
        if selector.contains(',') {
            let indexes = selector
                .split(',')
                .map(super::parse_index)
                .collect::<Option<Vec<_>>>()?;
            return Some(Self::Indexes(indexes));
        }
        let (start, end) = selector.split_once(':')?;
        let bound = |text: &str| {
            if text.is_empty() {
                Some(None)
            } else {
                super::parse_index(text).map(Some)
            }
        };
        Some(Self::Slice(bound(start)?, bound(end)?))
    }
}

impl Filter {
    fn parse(filter: &str) -> Option<Self> {
        let (expression, suffix) = filter.split_once(")]")?;
        let members = match suffix.strip_prefix('.') {
            Some(suffix) => {
                let members = suffix.split('.');
                if !members.clone().all(super::is_identifier) {
                    return None;
                }
                members.map(str::to_owned).collect()
            }
            None if suffix.is_empty() => Vec::new(),
            None => return None,
        };
        let (member, comparison) = match expression.find(['<', '>', '=', '!']) {
            Some(position) => {
                let (member, comparison) = expression.split_at(position);
                let (relation, literal) = [
                    ("<=", Relation::LessOrEqual),
                    (">=", Relation::GreaterOrEqual),
                    ("==", Relation::Equal),
                    ("!=", Relation::NotEqual),
                    ("<", Relation::Less),
                    (">", Relation::Greater),
                ]
                .into_iter()
                .find_map(|(op, relation)| Some((relation, comparison.strip_prefix(op)?)))?;
                let literal = literal.trim_matches(' ');
                let digits = literal.strip_prefix('-').unwrap_or(literal);
                if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                    return None;
                }
                let number = literal.parse::<i32>().ok()?;
                if relation.compares_equality() && literal != itoa::Buffer::new().format(number) {
                    return None;
                }
                (member.trim_end_matches(' '), Some((relation, number)))
            }
            None => (expression, None),
        };
        if !super::is_identifier(member) {
            return None;
        }
        Some(Self {
            member: member.into(),
            comparison,
            members,
        })
    }

    fn select(&self, parser: &TreeParser<'_>, node: usize) -> Result<Option<usize>, ()> {
        let member = parser.find_member(node, &self.member);
        let matches = match &self.comparison {
            None => member.is_some(),
            Some((relation, literal)) => {
                let value = member.map(|node| parser.nodes[node].value);
                match value {
                    Some(NodeValue::Scalar(Value::Number(number))) => {
                        relation.matches(compare_numeric_literal(number, *literal, parser.legacy)?)
                    }
                    Some(NodeValue::Scalar(Value::String(text)))
                        if relation.compares_equality() =>
                    {
                        // Jayway compares a string to the canonical integer text for == and !=.
                        let mut buffer = itoa::Buffer::new();
                        let integer = buffer.format(*literal);
                        let equal = if text.contains('\\') {
                            unescape_utf16(text).into_iter().eq(integer.encode_utf16())
                        } else {
                            text == integer
                        };
                        equal == matches!(relation, Relation::Equal)
                    }
                    _ => matches!(relation, Relation::NotEqual),
                }
            }
        };
        if !matches {
            return Ok(None);
        }
        Ok(parser.find_members(node, &self.members))
    }
}

pub(super) fn container_size(raw: &str, legacy: bool) -> Option<usize> {
    let mut parser = TreeParser {
        raw,
        position: 0,
        legacy,
        nodes: Vec::with_capacity(32),
    };
    let root = parser.value(0);
    parser.child_count(root)
}

pub(crate) enum SelectionWrite {
    Written,
    FilterError,
}

pub(crate) fn write_selection(
    raw: &str,
    selection: &Selection,
    legacy: bool,
    wrapped: bool,
    out: &mut impl Write,
) -> Result<SelectionWrite, fmt::Error> {
    let mut parser = TreeParser {
        raw,
        position: 0,
        legacy,
        nodes: Vec::with_capacity(32),
    };
    let root = parser.value(0);
    if matches!(selection, Selection::Length) {
        let size = parser.child_count(root).ok_or(fmt::Error)?;
        write!(out, "[{size}]")?;
        return Ok(SelectionWrite::Written);
    }
    let (mut child, object) = match parser.nodes[root].value {
        NodeValue::Array(first) => (first, false),
        NodeValue::Object(first) => (first, true),
        NodeValue::Scalar(_) => return Err(fmt::Error),
    };
    let mut children = Vec::new();
    while child != END {
        children.push(child);
        child = parser.nodes[child].next;
    }
    if let Selection::Members(names) = selection {
        if !object {
            return Err(fmt::Error);
        }
        let key = |child: usize| parser.nodes[child].key.as_ref().expect("JSON object key");
        let mut selected = Vec::with_capacity(names.len().min(children.len()));
        for name in names {
            let name = Key::Text(name);
            if let Some(&child) = children
                .iter()
                .find(|&&child| key(child).compare(&name).is_eq())
            {
                selected.push(child);
            }
        }
        if !legacy {
            selected.sort_unstable_by(|&left, &right| key(left).compare(key(right)));
        }
        if wrapped {
            out.write_char('[')?;
        }
        out.write_char('{')?;
        for (index, child) in selected.into_iter().enumerate() {
            if index > 0 {
                out.write_char(',')?;
            }
            key(child).write(out)?;
            out.write_char(':')?;
            parser.write(child, out, 0)?;
        }
        out.write_char('}')?;
        if wrapped {
            out.write_char(']')?;
        }
        return Ok(SelectionWrite::Written);
    }
    if let Selection::Filter(filter) = selection {
        // Jayway evaluates a predicate once for an object and once per element for an array.
        if object {
            children.clear();
            children.push(root);
        }
        // Finish comparison before serializing so a later comparison error leaves no partial row.
        let mut keep = 0;
        for index in 0..children.len() {
            match filter.select(&parser, children[index]) {
                Ok(Some(selected)) => {
                    children[keep] = selected;
                    keep += 1;
                }
                Ok(None) => {}
                Err(()) => return Ok(SelectionWrite::FilterError),
            }
        }
        children.truncate(keep);
    }
    let position = |index: i32| {
        if index < 0 {
            children.len().checked_sub(index.unsigned_abs() as usize)
        } else {
            Some(index as usize)
        }
    };
    if wrapped {
        out.write_char('[')?;
    }
    out.write_char('[')?;
    let mut count = 0;
    let mut write_child = |node| {
        if count > 0 {
            out.write_char(',')?;
        }
        count += 1;
        parser.write(node, out, 0)
    };
    match selection {
        Selection::Length | Selection::Members(_) => unreachable!("selection handled above"),
        Selection::Descendants(member) => {
            parser.walk_descendants(root, member.as_deref(), write_child)?;
        }
        Selection::Filter(_) => {
            for child in children {
                write_child(child)?;
            }
        }
        Selection::Wildcard | Selection::WildcardMembers(_) => {
            let members = match selection {
                Selection::WildcardMembers(members) => members.as_slice(),
                _ => &[],
            };
            if object {
                // Jayway traverses object values in insertion order. The arena retains the
                // position of the first occurrence of each name after last-value deduplication.
                children.sort_unstable();
            }
            for child in children {
                if let Some(selected) = parser.find_members(child, members) {
                    write_child(selected)?;
                }
            }
        }
        Selection::Indexes(indexes) => {
            for &index in indexes {
                if let Some(&node) = position(index).and_then(|index| children.get(index)) {
                    write_child(node)?;
                }
            }
        }
        Selection::Slice(start, end) => {
            let length = i64::try_from(children.len()).expect("JSON array length fits i64");
            let relative = |index: i32| {
                let index = i64::from(index);
                if index < 0 {
                    length + index
                } else {
                    index
                }
            };
            // Jayway normalizes a one-sided negative bound before iterating. With two
            // bounds it passes each signed index separately to the array selector.
            let (start, end) = match (*start, *end) {
                (Some(start), Some(end)) => (i64::from(start).max(-length), i64::from(end)),
                (Some(start), None) => (relative(start).max(0), length),
                (None, Some(end)) => (0, relative(end)),
                (None, None) => (0, 0),
            };
            for index in start..end.min(length) {
                let index = if index < 0 { length + index } else { index };
                write_child(children[index as usize])?;
            }
        }
    }
    out.write_char(']')?;
    if wrapped {
        out.write_char(']')?;
    }
    Ok(SelectionWrite::Written)
}

fn compare_numeric_literal(raw: &str, literal: i32, legacy: bool) -> Result<Ordering, ()> {
    if let Ok(integer) = raw.parse::<i64>() {
        return Ok(integer.cmp(&i64::from(literal)));
    }
    let number = raw.parse::<f64>().map_err(|_| ())?;
    let rounded_order = number.partial_cmp(&f64::from(literal)).ok_or(())?;
    if legacy && raw.contains(['.', 'e', 'E']) {
        // Jackson 2.14 materializes these values as double. Jayway cannot build
        // its numeric comparison node from a non-finite double.
        return number.is_finite().then_some(rounded_order).ok_or(());
    }
    if rounded_order != Ordering::Equal {
        return Ok(rounded_order);
    }

    // A rounded tie can hide a difference in an exact JSON number. Compare
    // significant digits without allocating a power of ten for large exponents.
    let negative = raw.starts_with('-');
    let unsigned = raw.strip_prefix('-').unwrap_or(raw);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let exponent = exponent.parse::<i64>().map_err(|_| ())?;
    let mut digits = mantissa.bytes().filter(u8::is_ascii_digit).peekable();
    let mut leading_zeros = 0i64;
    while digits.peek() == Some(&b'0') {
        digits.next();
        leading_zeros += 1;
    }
    if digits.peek().is_none() {
        return Ok(0.cmp(&literal));
    }
    if literal == 0 {
        return Ok(if negative {
            Ordering::Less
        } else {
            Ordering::Greater
        });
    }
    let whole_digits =
        mantissa.find('.').unwrap_or(mantissa.len()) as i64 + exponent - leading_zeros;
    let target = literal.unsigned_abs().to_string();
    let magnitude = whole_digits.cmp(&(target.len() as i64)).then_with(|| {
        let width = mantissa.len().max(target.len());
        digits
            .chain(std::iter::repeat(b'0'))
            .take(width)
            .cmp(target.bytes().chain(std::iter::repeat(b'0')).take(width))
    });
    Ok(if negative {
        magnitude.reverse()
    } else {
        magnitude
    })
}

pub(crate) fn write_scalar(value: Value<'_>, legacy: bool, out: &mut impl Write) -> fmt::Result {
    match value {
        Value::String(raw) => write_string(raw, out),
        Value::DecodedString(text) => crate::json_string::write_json_string(out, text),
        Value::Number(raw) => write_number(raw, legacy, out),
        Value::LegacyFloat(value) => write_double(value, out),
        Value::Boolean(value) => out.write_str(if value { "true" } else { "false" }),
        Value::Null => out.write_str("null"),
        _ => Err(fmt::Error),
    }
}

fn write_string(raw: &str, out: &mut impl Write) -> fmt::Result {
    if raw.contains('\\') {
        write_units(&unescape_utf16(raw), out)
    } else {
        crate::json_string::write_json_string(out, raw)
    }
}

fn write_units(units: &[u16], out: &mut impl Write) -> fmt::Result {
    let text: String = char::decode_utf16(units.iter().copied())
        .map(|value| value.unwrap_or('?'))
        .collect();
    crate::json_string::write_json_string(out, &text)
}

fn write_number(raw: &str, legacy: bool, out: &mut impl Write) -> fmt::Result {
    if legacy && raw.contains(['.', 'e', 'E']) {
        write_double(raw.parse().map_err(|_| fmt::Error)?, out)
    } else {
        out.write_str(&number_text(raw))
    }
}

fn write_double(value: f64, out: &mut impl Write) -> fmt::Result {
    let mut bytes = Vec::new();
    streamfusion_bridge::jdk_double::jdk_double_to_string(value, &mut bytes);
    let text = std::str::from_utf8(&bytes).map_err(|_| fmt::Error)?;
    if value.is_finite() {
        out.write_str(text)
    } else {
        crate::json_string::write_json_string(out, text)
    }
}

const END: usize = usize::MAX;

enum Key<'a> {
    Text(&'a str),
    Units(Vec<u16>),
}

impl<'a> Key<'a> {
    fn new(raw: &'a str) -> Self {
        if raw.contains('\\') {
            Self::Units(unescape_utf16(raw))
        } else {
            Self::Text(raw)
        }
    }

    fn compare(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Text(left), Self::Text(right)) if left.is_ascii() && right.is_ascii() => {
                left.cmp(right)
            }
            (Self::Text(left), Self::Text(right)) => left.encode_utf16().cmp(right.encode_utf16()),
            (Self::Text(left), Self::Units(right)) => {
                left.encode_utf16().cmp(right.iter().copied())
            }
            (Self::Units(left), Self::Text(right)) => {
                left.iter().copied().cmp(right.encode_utf16())
            }
            (Self::Units(left), Self::Units(right)) => left.cmp(right),
        }
    }

    fn write(&self, out: &mut impl Write) -> fmt::Result {
        match self {
            Self::Text(text) => crate::json_string::write_json_string(out, text),
            Self::Units(units) => write_units(units, out),
        }
    }
}

#[derive(Clone, Copy)]
enum NodeValue<'a> {
    Scalar(Value<'a>),
    Array(usize),
    Object(usize),
}

struct Node<'a> {
    value: NodeValue<'a>,
    key: Option<Key<'a>>,
    next: usize,
}

// The selector validates the entire document first, including fields outside the result.
// This second pass retains only the selected tree and its original UTF-16 map-key identity.
struct TreeParser<'a> {
    raw: &'a str,
    position: usize,
    legacy: bool,
    // Links use arena indexes, so containers need neither child allocations nor recursive drop.
    nodes: Vec<Node<'a>>,
}

impl<'a> TreeParser<'a> {
    fn whitespace(&mut self) {
        while self.peek().is_some_and(|byte| b" \t\r\n".contains(&byte)) {
            self.position += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.raw.as_bytes().get(self.position).copied()
    }

    fn string(&mut self) -> &'a str {
        let start = self.position + 1;
        self.position = start;
        loop {
            match self.peek().expect("validated string") {
                b'"' => {
                    let end = self.position;
                    self.position += 1;
                    return &self.raw[start..end];
                }
                b'\\' => self.position += 2,
                _ => self.position += 1,
            }
        }
    }

    fn value(&mut self, depth: usize) -> usize {
        if depth % 64 == 0 {
            stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || self.value_inner(depth))
        } else {
            self.value_inner(depth)
        }
    }

    fn value_inner(&mut self, depth: usize) -> usize {
        self.whitespace();
        let node = self.nodes.len();
        self.nodes.push(Node {
            value: NodeValue::Scalar(Value::Null),
            key: None,
            next: END,
        });
        self.nodes[node].value = match self.peek().expect("validated value") {
            b'{' | b'[' => {
                let object = self.peek() == Some(b'{');
                let end = if object { b'}' } else { b']' };
                self.position += 1;
                self.whitespace();
                let mut first = END;
                let mut previous = END;
                while self.peek() != Some(end) {
                    let key = if object {
                        let key = Key::new(self.string());
                        self.whitespace();
                        self.position += 1;
                        Some(key)
                    } else {
                        None
                    };
                    let child = self.value(depth + 1);
                    self.nodes[child].key = key;
                    if previous == END {
                        first = child;
                    } else {
                        self.nodes[previous].next = child;
                    }
                    previous = child;
                    self.whitespace();
                    if self.peek() != Some(b',') {
                        break;
                    }
                    self.position += 1;
                    self.whitespace();
                }
                self.position += 1;
                if object {
                    NodeValue::Object(self.order_members(first))
                } else {
                    NodeValue::Array(first)
                }
            }
            b'"' => NodeValue::Scalar(Value::String(self.string())),
            b't' => {
                self.position += 4;
                NodeValue::Scalar(Value::Boolean(true))
            }
            b'f' => {
                self.position += 5;
                NodeValue::Scalar(Value::Boolean(false))
            }
            b'n' => {
                self.position += 4;
                NodeValue::Scalar(Value::Null)
            }
            _ => {
                let start = self.position;
                while self
                    .peek()
                    .is_some_and(|byte| byte.is_ascii_digit() || b"-.eE+".contains(&byte))
                {
                    self.position += 1;
                }
                NodeValue::Scalar(Value::Number(&self.raw[start..self.position]))
            }
        };
        node
    }

    fn order_members(&mut self, first: usize) -> usize {
        if first == END || self.nodes[first].next == END {
            return first;
        }
        let mut members = Vec::new();
        let mut next = first;
        while next != END {
            members.push(next);
            next = self.nodes[next].next;
        }
        // Stable sorting groups equal original UTF-16 names in their insertion order.
        members.sort_by(|&left, &right| {
            self.nodes[left]
                .key
                .as_ref()
                .unwrap()
                .compare(self.nodes[right].key.as_ref().unwrap())
        });
        let mut unique = 0;
        let mut start = 0;
        while start < members.len() {
            let mut end = start + 1;
            while end < members.len()
                && self.nodes[members[start]]
                    .key
                    .as_ref()
                    .unwrap()
                    .compare(self.nodes[members[end]].key.as_ref().unwrap())
                    .is_eq()
            {
                end += 1;
            }
            let first = members[start];
            self.nodes[first].value = self.nodes[members[end - 1]].value;
            members[unique] = first;
            unique += 1;
            start = end;
        }
        members.truncate(unique);
        if self.legacy {
            // Preorder indexes retain the first insertion position of each replaced member.
            members.sort_unstable();
        }
        for pair in members.windows(2) {
            self.nodes[pair[0]].next = pair[1];
        }
        self.nodes[*members.last().unwrap()].next = END;
        members[0]
    }

    fn child_count(&self, node: usize) -> Option<usize> {
        let mut next = match self.nodes[node].value {
            NodeValue::Array(first) | NodeValue::Object(first) => first,
            NodeValue::Scalar(_) => return None,
        };
        let mut count = 0;
        while next != END {
            next = self.nodes[next].next;
            count += 1;
        }
        Some(count)
    }

    fn find_members(&self, node: usize, members: &[String]) -> Option<usize> {
        members
            .iter()
            .try_fold(node, |node, member| self.find_member(node, member))
    }

    fn find_member(&self, node: usize, name: &str) -> Option<usize> {
        let NodeValue::Object(mut child) = self.nodes[node].value else {
            return None;
        };
        let name = Key::Text(name);
        while child != END {
            if self.nodes[child]
                .key
                .as_ref()
                .expect("object member")
                .compare(&name)
                .is_eq()
            {
                return Some(child);
            }
            child = self.nodes[child].next;
        }
        None
    }

    fn walk_descendants(
        &self,
        root: usize,
        member: Option<&str>,
        mut emit: impl FnMut(usize) -> fmt::Result,
    ) -> fmt::Result {
        let mut pending = vec![root];
        while let Some(node) = pending.pop() {
            let value = self.nodes[node].value;
            let mut child = match value {
                NodeValue::Array(first) | NodeValue::Object(first) => first,
                NodeValue::Scalar(_) => continue,
            };
            if let Some(name) = member {
                if let Some(child) = self.find_member(node, name) {
                    emit(child)?;
                }
            }
            let from = pending.len();
            while child != END {
                pending.push(child);
                child = self.nodes[child].next;
            }
            if matches!(value, NodeValue::Object(_)) && !self.legacy {
                // Object serialization sorts names on 2.2. Jayway's descent visits the
                // source member order, retained as the nodes' arena positions.
                pending[from..].sort_unstable();
            }
            if member.is_none() {
                for &child in &pending[from..] {
                    emit(child)?;
                }
            }
            pending[from..].reverse();
        }
        Ok(())
    }

    fn write(&self, node: usize, out: &mut impl Write, depth: usize) -> fmt::Result {
        if depth % 64 == 0 {
            stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
                self.write_inner(node, out, depth)
            })
        } else {
            self.write_inner(node, out, depth)
        }
    }

    fn write_inner(&self, node: usize, out: &mut impl Write, depth: usize) -> fmt::Result {
        match self.nodes[node].value {
            NodeValue::Scalar(value) => write_scalar(value, self.legacy, out),
            NodeValue::Array(first) | NodeValue::Object(first) => {
                let object = matches!(self.nodes[node].value, NodeValue::Object(_));
                out.write_char(if object { '{' } else { '[' })?;
                let mut child = first;
                while child != END {
                    if child != first {
                        out.write_char(',')?;
                    }
                    if object {
                        self.nodes[child].key.as_ref().unwrap().write(out)?;
                        out.write_char(':')?;
                    }
                    self.write(child, out, depth + 1)?;
                    child = self.nodes[child].next;
                }
                out.write_char(if object { '}' } else { ']' })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_filters_preserve_exact_ties_and_legacy_floating_conversion() {
        for (number, literal, exact, legacy) in [
            (
                "1.00000000000000000001",
                1,
                Ordering::Greater,
                Ordering::Equal,
            ),
            ("0.99999999999999999999", 1, Ordering::Less, Ordering::Equal),
            (
                "-1.00000000000000000001",
                -1,
                Ordering::Less,
                Ordering::Equal,
            ),
            ("1e-9999", 0, Ordering::Greater, Ordering::Equal),
            ("-0.00", 0, Ordering::Equal, Ordering::Equal),
            ("0.00", -1, Ordering::Greater, Ordering::Greater),
        ] {
            assert_eq!(compare_numeric_literal(number, literal, false), Ok(exact));
            assert_eq!(compare_numeric_literal(number, literal, true), Ok(legacy));
        }
        assert_eq!(
            compare_numeric_literal("1e9999", 0, false),
            Ok(Ordering::Greater)
        );
        assert!(compare_numeric_literal("1e9999", 0, true).is_err());
    }

    #[test]
    fn legacy_objects_keep_insertion_positions_and_last_values() {
        let mut output = String::new();
        write_container(
            r#"{"z":1.2300,"a":-0,"z":2.5000,"x":{"b":1,"a":2}}"#,
            true,
            &mut output,
        )
        .unwrap();
        assert_eq!(output, r#"{"z":2.5,"a":0,"x":{"b":1,"a":2}}"#);
    }

    #[test]
    fn arena_members_replace_equal_escaped_keys_without_merging_surrogates() {
        let raw = r#"{"z":[0],"a":{},"\u007a":[{"x":1,"x":2}],"?":3,"\uD800":4}"#;
        for (legacy, expected) in [
            (true, r#"{"z":[{"x":2}],"a":{},"?":3,"?":4}"#),
            (false, r#"{"?":3,"a":{},"z":[{"x":2}],"?":4}"#),
        ] {
            let mut output = String::new();
            write_container(raw, legacy, &mut output).unwrap();
            assert_eq!(output, expected);
        }
    }
}
