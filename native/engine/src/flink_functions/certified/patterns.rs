use super::{integer, number_output, text};
use crate::expression_protocol::certified_op;
use ahash::AHashSet;
use arrow::array::{ArrayRef, StringArray};
use arrow::datatypes::DataType;
use regex::bytes::{Regex, RegexBuilder};
use std::collections::HashMap;
use std::sync::Arc;

pub(super) fn evaluate(op: i64, args: &[ArrayRef], target: &DataType) -> Option<ArrayRef> {
    let mut cache = HashMap::new();
    let mut likes = HashMap::new();
    let mut strings = Vec::with_capacity(args.first()?.len());
    let mut numbers = Vec::with_capacity(args[0].len());
    for row in 0..args[0].len() {
        if args.iter().any(|a| a.is_null(row)) {
            strings.push(None);
            numbers.push(None);
            continue;
        }
        let value = text(&args[0], row)?;
        let pattern = text(&args[1], row)?;
        let escape = if op >= certified_op::LIKE_WITH_ESCAPE && args.len() == 3 {
            Some(text(&args[2], row)?)
        } else {
            None
        };
        if op == certified_op::REGEXP {
            if let Some(prefix) = pattern.strip_prefix('^').filter(|prefix| {
                prefix
                    .bytes()
                    .all(|byte| !b"\\.^$|?*+()[]{}".contains(&byte))
            }) {
                numbers.push(Some(i64::from(value.starts_with(prefix))));
                strings.push(None);
                continue;
            }
        }
        let unicode =
            op < certified_op::LIKE_WITH_ESCAPE && (!value.is_ascii() || !pattern.is_ascii());
        let key = (pattern, escape, unicode);
        if op == certified_op::LIKE_WITH_ESCAPE {
            if !likes.contains_key(&key) {
                likes.insert(key, Like::compile(pattern, escape)?);
            }
            numbers.push(Some(i64::from(likes.get(&key)?.matches(value))));
            strings.push(None);
            continue;
        }
        if !cache.contains_key(&key) {
            let source = if op >= certified_op::LIKE_WITH_ESCAPE {
                sql_pattern(pattern, escape, op == certified_op::SIMILAR)?
            } else {
                translate_regex(pattern, unicode)?
            };
            cache.insert(
                key,
                RegexBuilder::new(&source).unicode(unicode).build().ok()?,
            );
        }
        let regex: &Regex = cache.get(&key)?;
        let mut string = None;
        let first = regex.find(value.as_bytes());
        let number = match op {
            certified_op::REGEXP | certified_op::LIKE_WITH_ESCAPE | certified_op::SIMILAR => {
                Some(i64::from(first.is_some()))
            }
            certified_op::REGEXP_INSTR => Some(first.map_or(0, |m| {
                if unicode {
                    value[..m.start()].encode_utf16().count() as i64 + 1
                } else {
                    m.start() as i64 + 1
                }
            })),
            certified_op::REGEXP_COUNT | certified_op::REGEXP_REPLACE => {
                let replacement = if op == certified_op::REGEXP_REPLACE {
                    text(&args[2], row)?
                } else {
                    ""
                };
                let mut result = String::new();
                let mut previous = 0;
                let mut count = 0;
                for found in java_matches(regex, value) {
                    if op == certified_op::REGEXP_REPLACE {
                        result.push_str(&value[previous..found.start()]);
                        result.push_str(replacement);
                        previous = found.end();
                    }
                    count += 1;
                }
                if op == certified_op::REGEXP_REPLACE {
                    result.push_str(&value[previous..]);
                    string = Some(result);
                    None
                } else {
                    Some(count)
                }
            }
            certified_op::REGEXP_EXTRACT => {
                let index = if args.len() == 3 {
                    integer(&args[2], row)? as i32
                } else {
                    0
                };
                if index >= 0 {
                    string = regex.captures(value.as_bytes()).and_then(|m| {
                        m.get(index as usize)
                            .map(|m| value[m.start()..m.end()].to_owned())
                    });
                }
                None
            }
            certified_op::REGEXP_SUBSTR => {
                string = first.map(|m| value[m.start()..m.end()].to_owned());
                None
            }
            _ => return None,
        };
        strings.push(string);
        numbers.push(number);
    }
    if *target == DataType::Utf8 {
        Some(Arc::new(StringArray::from(strings)))
    } else {
        number_output(numbers, target)
    }
}

fn compile_regex(pattern: &str) -> Option<Regex> {
    RegexBuilder::new(&compatible_regex(pattern)?)
        .unicode(false)
        .build()
        .ok()
}

pub(super) fn collection_cardinality(
    op: i64,
    args: &[ArrayRef],
    target: &DataType,
) -> Option<ArrayRef> {
    let mut cache = HashMap::new();
    let mut keys = AHashSet::new();
    let mut output = Vec::with_capacity(args.first()?.len());
    for row in 0..args[0].len() {
        if args.iter().any(|array| array.is_null(row)) {
            output.push(None);
            continue;
        }
        let value = text(&args[0], row)?;
        if op == certified_op::REGEXP_ARRAY_CARDINALITY {
            let pattern = text(&args[1], row)?;
            let index = if args.len() == 3 {
                integer(&args[2], row)?
            } else {
                1
            };
            if index < 0 {
                output.push(None);
                continue;
            }
            if let Some((literal, groups)) = single_regex_capture(pattern) {
                output.push(
                    (index <= groups)
                        .then(|| memchr::memchr_iter(literal, value.as_bytes()).count() as i64),
                );
                continue;
            }
            let regex = cached_regex(&mut cache, pattern)?;
            if index >= regex.captures_len() as i64 {
                output.push(None);
                continue;
            }
            output.push(Some(java_matches(regex, value).count() as i64));
        } else {
            if value.is_empty() {
                output.push(Some(0));
                continue;
            }
            let (entry_delimiter, value_delimiter) = if args.len() == 3 {
                (text(&args[1], row)?, text(&args[2], row)?)
            } else {
                (",", "=")
            };
            keys.clear();
            if let (Some(entry), Some(separator)) = (
                single_regex_byte(entry_delimiter),
                single_regex_byte(value_delimiter),
            ) {
                let entry = char::from(entry);
                let separator = char::from(separator);
                let value = value.trim_end_matches(entry);
                if !value.is_empty() {
                    for part in value.split(entry) {
                        keys.insert(part.split_once(separator).map_or(part, |(key, _)| key));
                    }
                }
                output.push(Some(keys.len() as i64));
                continue;
            }
            // Compile first so the independent lookups below can borrow both regexes.
            cached_regex(&mut cache, entry_delimiter)?;
            cached_regex(&mut cache, value_delimiter)?;
            let entries = &cache[entry_delimiter];
            let separator = &cache[value_delimiter];
            let mut start = 0;
            let mut pending_empty = false;
            for matched in java_matches(entries, value).filter(|m| m.end() != 0) {
                let entry = &value[start..matched.start()];
                if entry.is_empty() {
                    pending_empty = true;
                } else {
                    if pending_empty {
                        keys.insert("");
                        pending_empty = false;
                    }
                    keys.insert(java_map_key(separator, entry));
                }
                start = matched.end();
            }
            // String.split with limit 0 discards trailing empty entries.
            if start < value.len() {
                if pending_empty {
                    keys.insert("");
                }
                keys.insert(java_map_key(separator, &value[start..]));
            }
            output.push(Some(keys.len() as i64));
        }
    }
    number_output(output, target)
}

fn single_regex_byte(pattern: &str) -> Option<u8> {
    let &[byte] = pattern.as_bytes() else {
        return None;
    };
    ((byte.is_ascii_graphic() || byte == b' ') && !b"\\.^$|?*+()[]{}".contains(&byte))
        .then_some(byte)
}

pub(super) fn single_regex_capture(pattern: &str) -> Option<(u8, i64)> {
    if let Some(byte) = single_regex_byte(pattern) {
        return Some((byte, 0));
    }
    let group = pattern.strip_prefix('(')?.strip_suffix(')')?;
    Some((single_regex_byte(group)?, 1))
}

pub(super) fn cached_regex<'a, 'pattern>(
    cache: &'a mut HashMap<&'pattern str, Regex>,
    pattern: &'pattern str,
) -> Option<&'a Regex> {
    use std::collections::hash_map::Entry;
    match cache.entry(pattern) {
        Entry::Occupied(entry) => Some(entry.into_mut()),
        Entry::Vacant(entry) => Some(entry.insert(compile_regex(pattern)?)),
    }
}

fn java_map_key<'a>(separator: &Regex, entry: &'a str) -> &'a str {
    java_matches(separator, entry)
        .find(|matched| matched.end() != 0)
        .map_or(entry, |matched| &entry[..matched.start()])
}

pub(super) fn java_matches<'a>(
    regex: &'a Regex,
    input: &'a str,
) -> impl Iterator<Item = regex::bytes::Match<'a>> {
    let mut next = 0;
    std::iter::from_fn(move || {
        if next > input.len() {
            return None;
        }
        let matched = regex.find_at(input.as_bytes(), next)?;
        next = matched.end();
        if matched.is_empty() {
            next += input[next..].chars().next().map_or(1, char::len_utf8);
        }
        Some(matched)
    })
}

#[derive(Clone, Copy, PartialEq)]
enum LikeToken {
    Literal(char),
    One,
    Many,
}

struct Like {
    tokens: Vec<LikeToken>,
    literal: Option<(String, bool, bool)>,
}
impl Like {
    fn compile(pattern: &str, escape: Option<&str>) -> Option<Self> {
        let escape = match escape {
            Some(s) => {
                let mut chars = s.chars();
                let ch = chars.next()?;
                if ch == '\0' || ch.len_utf16() != 1 || chars.next().is_some() {
                    return None;
                }
                Some(ch)
            }
            None => None,
        };
        let mut tokens = Vec::new();
        let mut chars = pattern.chars();
        while let Some(ch) = chars.next() {
            let token = if Some(ch) == escape {
                let next = chars.next()?;
                if !matches!(next, '_' | '%') && Some(next) != escape {
                    return None;
                }
                LikeToken::Literal(next)
            } else {
                match ch {
                    '%' => LikeToken::Many,
                    '_' => LikeToken::One,
                    _ => LikeToken::Literal(ch),
                }
            };
            if token != LikeToken::Many || tokens.last() != Some(&LikeToken::Many) {
                tokens.push(token);
            }
        }
        let prefix = tokens.first() == Some(&LikeToken::Many);
        let suffix = tokens.last() == Some(&LikeToken::Many);
        let inner = &tokens[usize::from(prefix)
            ..tokens
                .len()
                .saturating_sub(usize::from(suffix && tokens.len() > usize::from(prefix)))];
        let literal = inner
            .iter()
            .map(|t| {
                if let LikeToken::Literal(byte) = t {
                    Some(*byte)
                } else {
                    None
                }
            })
            .collect::<Option<String>>()
            .map(|literal| (literal, prefix, suffix));
        Some(Self { tokens, literal })
    }
    fn matches(&self, value: &str) -> bool {
        if let Some((literal, prefix, suffix)) = &self.literal {
            return match (*prefix, *suffix) {
                (false, false) => value == literal,
                (false, true) => value.starts_with(literal),
                (true, false) => value.ends_with(literal),
                (true, true) => {
                    memchr::memmem::find(value.as_bytes(), literal.as_bytes()).is_some()
                }
            };
        }
        let (mut input, mut pattern) = (0, 0);
        let mut star = None;
        while let Some(ch) = value[input..].chars().next() {
            match self.tokens.get(pattern) {
                Some(LikeToken::Literal(literal)) if *literal == ch => {
                    input += ch.len_utf8();
                    pattern += 1;
                }
                Some(LikeToken::One)
                    if !matches!(ch, '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}') =>
                {
                    input += ch.len_utf8();
                    pattern += 1;
                }
                Some(LikeToken::Many) => {
                    star = Some((pattern, input));
                    pattern += 1;
                }
                _ => {
                    let Some((position, consumed)) = star else {
                        return false;
                    };
                    let Some(next) = value[consumed..].chars().next() else {
                        return false;
                    };
                    input = consumed + next.len_utf8();
                    pattern = position + 1;
                    star = Some((position, input));
                }
            }
        }
        while self.tokens.get(pattern) == Some(&LikeToken::Many) {
            pattern += 1;
        }
        pattern == self.tokens.len()
    }
}

fn compatible_regex(pattern: &str) -> Option<String> {
    translate_regex(pattern, false)
}

fn translate_regex(pattern: &str, unicode: bool) -> Option<String> {
    if !unicode && !pattern.is_ascii() {
        return None;
    }
    let mut chars = pattern.char_indices().peekable();
    let mut class = false;
    let mut repeatable = false;
    let mut result = String::with_capacity(pattern.len());
    while let Some((offset, byte)) = chars.next() {
        match byte {
            '\\' => {
                let (_, escaped) = chars.next()?;
                if let Some(predefined) = unicode.then(|| predefined_class(escaped)).flatten() {
                    result.push_str(predefined);
                } else {
                    if !"dDsSwW\\.[](){}*+?|^$-".contains(escaped)
                        && (class || !matches!(escaped, 'A' | 'z'))
                    {
                        return None;
                    }
                    result.push('\\');
                    result.push(escaped);
                }
                repeatable = !class && !matches!(escaped, 'A' | 'z');
            }
            '[' if !class => {
                result.push('[');
                class = true;
                repeatable = false;
            }
            ']' if class => {
                result.push(']');
                class = false;
                repeatable = true;
            }
            '[' | ']' | '&' => return None,
            '-' | '~' if class && chars.peek().is_some_and(|&(_, next)| next == byte) => {
                return None;
            }
            _ if class => result.push(byte),
            '^' if offset == 0 => result.push('^'),
            '(' => {
                result.push('(');
                if chars.next_if(|&(_, next)| next == '?').is_some() {
                    if chars.next()?.1 != ':' {
                        return None;
                    }
                    result.push_str("?:");
                }
                repeatable = false;
            }
            // Quantified groups can retain captures from earlier iterations in Java.
            ')' | '|' => {
                result.push(byte);
                repeatable = false;
            }
            '*' | '+' | '?' | '{'
                if repeatable
                    || byte == '?' && offset > 0 && pattern.as_bytes()[offset - 1] == b')' =>
            {
                if byte == '{' {
                    let start = offset;
                    let end = (&mut chars).find(|&(_, b)| !b.is_ascii_digit() && b != ',')?;
                    if end.1 != '}' {
                        return None;
                    }
                    let bounds = &pattern[start + 1..end.0];
                    let (lower, upper) = bounds.split_once(',').unwrap_or((bounds, bounds));
                    let lower = lower.parse::<u32>().ok()?;
                    // Large counted repetitions can expand the compiled automaton substantially.
                    let upper = if upper.is_empty() {
                        lower
                    } else {
                        upper.parse::<u32>().ok()?
                    };
                    if lower > upper || upper > 1000 {
                        return None;
                    }
                    result.push_str(&pattern[start..=end.0]);
                } else {
                    result.push(byte);
                }
                if chars.next_if(|&(_, next)| next == '?').is_some() {
                    result.push('?');
                }
                repeatable = false;
            }
            '*' | '+' | '?' | '^' | '$' | '{' | '}' => return None,
            '.' => {
                result.push_str(if unicode {
                    "[^\\r\\n\\u{85}\\u{2028}\\u{2029}]"
                } else {
                    "[^\\r\\n]"
                });
                repeatable = true;
            }
            _ => {
                result.push(byte);
                repeatable = true;
            }
        }
    }
    (!class).then_some(result)
}
fn predefined_class(escaped: char) -> Option<&'static str> {
    Some(match escaped {
        'd' => "[0-9]",
        'D' => "[^0-9]",
        's' => "[ \t\n\x0b\x0c\r]",
        'S' => "[^ \t\n\x0b\x0c\r]",
        'w' => "[a-zA-Z_0-9]",
        'W' => "[^a-zA-Z_0-9]",
        _ => return None,
    })
}

fn sql_pattern(pattern: &str, escape: Option<&str>, similar: bool) -> Option<String> {
    // Flink validates special SIMILAR escapes before translation, including both
    // characters of a doubled escape. Keep those validation rules in its evaluator.
    if similar && escape.is_some_and(|s| s.bytes().any(|c| b"[]()|^-+*_%?{}:.$\\".contains(&c))) {
        return None;
    }
    let escape = match escape {
        Some(s) if s.len() == 1 && s.as_bytes()[0] != 0 => Some(s.as_bytes()[0]),
        Some(_) => return None,
        None => None,
    };
    let mut result = String::from("\\A(?:");
    if similar
        && (pattern.contains("(?")
            || pattern
                .as_bytes()
                .windows(2)
                .any(|pair| pair.iter().all(|byte| b"*+?".contains(byte))))
    {
        return None;
    }
    let mut bytes = pattern.bytes();
    while let Some(byte) = bytes.next() {
        if Some(byte) == escape {
            let next = bytes.next()?;
            if !b"_%".contains(&next) && Some(next) != escape {
                return None;
            }
            result.push_str(&regex::escape(&(next as char).to_string()));
        } else {
            match byte {
                b'%' => result.push_str("[\\s\\S]*"),
                b'_' => result.push_str("[^\\r\\n]"),
                b'.' if similar => result.push_str("[^\\r\\n]"),
                b'^' if similar => result.push('^'),
                b'|' | b'(' | b')' | b'*' | b'+' | b'?' if similar => result.push(byte as char),
                // SQL character classes and POSIX names require a separate verified translation.
                b'[' | b']' | b'{' | b'}' if similar => return None,
                _ => result.push_str(&regex::escape(&(byte as char).to_string())),
            }
        }
    }
    result.push_str(")\\z");
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn strings(values: &[&str]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }
    #[test]
    fn java_empty_match_progression_and_literal_replacement() {
        let args = [
            strings(&["aa", "", "abc"]),
            strings(&["a*", "", ""]),
            strings(&["$1", "x", "X"]),
        ];
        let result = evaluate(2, &args, &DataType::Utf8).unwrap();
        assert_eq!(
            result.as_ref(),
            &StringArray::from(vec!["$1$1", "x", "XaXbXcX"])
        );
        let counts = evaluate(4, &args[..2], &DataType::Int32).unwrap();
        assert_eq!(
            counts.as_ref(),
            &arrow::array::Int32Array::from(vec![2, 1, 4])
        );
    }
    #[test]
    fn collection_cardinality_preserves_capture_validation_and_java_split_limits() {
        let text = strings(&["aa b", "z", "a", "a", "a"]);
        let pattern = strings(&["(a)?", "(a)", "(a)", "(a)", "(a)"]);
        let index: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![1, 1, 0, 2, -1]));
        let output = collection_cardinality(
            certified_op::REGEXP_ARRAY_CARDINALITY,
            &[text, pattern, index],
            &DataType::Int32,
        )
        .unwrap();
        assert_eq!(
            output.as_ref(),
            &arrow::array::Int32Array::from(vec![Some(5), Some(0), Some(1), None, None])
        );

        let text = strings(&["k=v,k=last,,", ",k=v,,q", ",,,", "", "abc", "foo==bar=foo"]);
        let entries = strings(&[",", ",", ",", "[", "", "="]);
        let separator = strings(&["=", "=", "=", "[", "", "="]);
        let output = collection_cardinality(
            certified_op::REGEXP_MAP_CARDINALITY,
            &[text, entries, separator],
            &DataType::Int32,
        )
        .unwrap();
        assert_eq!(
            output.as_ref(),
            &arrow::array::Int32Array::from(vec![1, 3, 0, 0, 3, 3])
        );
    }

    #[test]
    fn java_only_syntax_and_unicode_classes_never_guess() {
        for p in [
            "a(?=b)", "(a)\\1", "(?i)a", "[a&&b]", "a$", "(a(b)?)+", "\\p{L}",
        ] {
            assert!(compatible_regex(p).is_none(), "{p}");
        }
        let args = [strings(&["a1", "a\nb"]), strings(&["\\d", ".+"])];
        let result = evaluate(6, &args, &DataType::Utf8).unwrap();
        assert_eq!(result.as_ref(), &StringArray::from(vec!["1", "a"]));
    }
    #[test]
    fn bounded_and_reluctant_repetition_preserve_java_capture_priority() {
        let args = [
            strings(&["aaaa", "xaaaa", "a", "aaaa", "abc", "abc", "abbc"]),
            strings(&[
                "a{2,3}",
                "(?:a{2,3}?)",
                "a{2,}",
                "a+?",
                "a?bc",
                "\\Aabc\\z",
                "a.?c",
            ]),
        ];
        let result = evaluate(certified_op::REGEXP_SUBSTR, &args, &DataType::Utf8).unwrap();
        assert_eq!(
            result.as_ref(),
            &StringArray::from(vec![
                Some("aaa"),
                Some("aa"),
                None,
                Some("a"),
                Some("abc"),
                Some("abc"),
                None,
            ])
        );
        for pattern in [
            "a*+", "a{2,3}+", "a{3,2}", "a{,2}", "a{1001}", "a{2,,3}", "(a){2}", "[a--b]", "[a~~b]",
        ] {
            assert!(compatible_regex(pattern).is_none(), "{pattern}");
        }
    }

    #[test]
    fn a_leading_anchor_matches_only_the_start_of_the_input() {
        assert!(compatible_regex("a^b").is_none());
        assert!(compatible_regex("^a$").is_none());
        assert!(compatible_regex("(?m)^a").is_none());
        let args = [
            strings(&["abc", "zabc", "\nabc", "\rabc", "abc\n", ""]),
            strings(&["^abc"; 6]),
        ];
        let result = evaluate(certified_op::REGEXP, &args, &DataType::Boolean).unwrap();
        assert_eq!(
            result.as_ref(),
            &arrow::array::BooleanArray::from(vec![true, false, false, false, true, false])
        );
    }

    #[test]
    fn escape_and_similar_use_whole_string_and_include_newlines() {
        for (op, s, p, e, expected) in [
            (7, "a_b", "a!_b", "!", true),
            (7, "a\nb", "a%b", "!", true),
            (8, "abc", "a(b|d)c", "!", true),
            (8, "xabc", "a(b|d)c", "!", false),
        ] {
            let result = evaluate(
                op,
                &[strings(&[s]), strings(&[p]), strings(&[e])],
                &DataType::Boolean,
            )
            .unwrap();
            assert_eq!(
                result.as_ref(),
                &arrow::array::BooleanArray::from(vec![expected])
            );
        }
    }

    #[test]
    fn like_specializations_agree_with_pattern_translation_for_empty_and_control_text() {
        fn words(alphabet: &[u8]) -> Vec<String> {
            let mut words = vec![String::new()];
            for _ in 0..4 {
                let previous = words.clone();
                for word in previous {
                    for byte in alphabet {
                        words.push(format!("{word}{}", *byte as char));
                    }
                }
            }
            words.sort();
            words.dedup();
            words
        }
        let values = words(b"ab\r\n");
        for pattern in words(b"ab%_") {
            let like = Like::compile(&pattern, None).unwrap();
            let regex = Regex::new(&sql_pattern(&pattern, None, false).unwrap()).unwrap();
            for value in &values {
                assert_eq!(
                    like.matches(value),
                    regex.is_match(value.as_bytes()),
                    "{value:?} {pattern:?}"
                );
            }
        }
    }

    #[test]
    fn unicode_like_advances_by_code_point_and_preserves_line_terminators() {
        for (value, pattern, escape, expected) in [
            ("厦🙂门", "厦_门", "界", true),
            ("厦🙂门", "厦__门", "界", false),
            ("🙂界_", "_界界界_", "界", true),
            ("🙂ab界", "%_b界", "!", true),
            ("🙂ab界", "%_x界", "!", false),
            ("\u{2028}", "_", "!", false),
            ("\u{85}", "%", "!", true),
        ] {
            let op = Like::compile(pattern, Some(escape)).unwrap();
            assert_eq!(op.matches(value), expected, "{value:?}, {pattern:?}");
        }
        assert!(Like::compile("_", Some("🙂")).is_none());
    }

    #[test]
    fn similar_special_escape_validation_retains_the_java_evaluator() {
        for escape in [":", ".", "$", "\\", "%", "_", "+"] {
            assert!(sql_pattern("abc", Some(escape), true).is_none());
            assert!(sql_pattern(&escape.repeat(2), Some(escape), true).is_none());
        }
        assert!(sql_pattern("a!_b", Some("!"), true).is_some());
        for pattern in ["a++a", "a*+a", "a?+a", "a**", "a+?a"] {
            assert!(sql_pattern(pattern, None, true).is_none());
        }
    }
}
