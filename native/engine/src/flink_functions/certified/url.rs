use super::text;
use arrow::array::{ArrayRef, StringBuilder};
use std::net::Ipv6Addr;
use std::sync::Arc;

pub(super) fn evaluate(args: &[ArrayRef]) -> Option<ArrayRef> {
    let rows = args.first()?.len();
    let mut output = StringBuilder::with_capacity(rows, 0);
    let mut previous = None;
    for row in 0..rows {
        if args.iter().any(|a| a.is_null(row)) {
            output.append_null();
            continue;
        }
        let url = text(&args[0], row)?;
        let part = text(&args[1], row)?;
        if args.len() == 3 && part != "QUERY" {
            output.append_null();
            continue;
        }
        let value = match previous {
            Some((last_url, last_part, value)) if last_url == url && last_part == part => value,
            _ => {
                let value = parse(url, part)?;
                previous = Some((url, part, value));
                value
            }
        };
        let value = if args.len() == 3 {
            let key = text(&args[2], row)?;
            value.and_then(|query| query_value(query, key))
        } else {
            value
        };
        output.append_option(value);
    }
    Some(Arc::new(output.finish()))
}

fn query_value<'a>(mut query: &'a str, key: &str) -> Option<&'a str> {
    loop {
        if let Some(value) = query
            .strip_prefix(key)
            .and_then(|match_| match_.strip_prefix('='))
        {
            return Some(value.split_once('&').map_or(value, |(value, _)| value));
        }
        (_, query) = query.split_once('&')?;
    }
}

// The standard HTTP, HTTPS, FTP, and file handlers use Java's generic URL parser
// for these forms. Keep the raw authority and file slices, including empty components.
fn parse<'a>(value: &'a str, part: &str) -> Option<Option<&'a str>> {
    let value = value.trim_matches(|unit| unit <= ' ');
    let value = match value.get(..4) {
        Some(prefix) if prefix.eq_ignore_ascii_case("url:") => &value[4..],
        _ => value,
    };
    let (scheme, rest) = value.split_once(':')?;
    let protocol = ["http", "https", "ftp", "file"]
        .into_iter()
        .find(|protocol| scheme.eq_ignore_ascii_case(protocol))?;
    let (without_ref, fragment) = rest
        .split_once('#')
        .map_or((rest, None), |(a, b)| (a, Some(b)));
    let (without_query, query) = without_ref
        .split_once('?')
        .map_or((without_ref, None), |(a, b)| (a, Some(b)));
    let (authority, file_start) = match without_query.strip_prefix("//") {
        Some(remainder) if !without_query.starts_with("////") => {
            let end = remainder.find('/').unwrap_or(remainder.len());
            (Some(&remainder[..end]), 2 + end)
        }
        _ => (None, 0),
    };
    let (host, user) = host_and_user(authority.unwrap_or(""))?;
    let path = &without_query[file_start..];
    Some(match part {
        "PROTOCOL" => Some(protocol),
        "HOST" => Some(host),
        "PATH" => Some(path),
        "QUERY" => query,
        "REF" => fragment,
        "AUTHORITY" => authority,
        "USERINFO" => user,
        "FILE" => Some(&without_ref[file_start..]),
        _ => None,
    })
}

fn host_and_user(authority: &str) -> Option<(&str, Option<&str>)> {
    // Keep unusual authorities on the Java handler, including Unicode characters
    // whose acceptance differs from the generic path and query rules.
    if authority
        .bytes()
        .any(|b| !matches!(b, b'!'..=b'~') || b == b'\\')
    {
        return None;
    }
    let (user, hostport) = authority
        .split_once('@')
        .map_or((None, authority), |(user, host)| (Some(user), host));
    if hostport.contains('@') {
        return None;
    }
    let (host, port) = if let Some(address) = hostport.strip_prefix('[') {
        let (address, suffix) = address.split_once(']')?;
        let literal = if let Some((literal, scope)) = address.split_once('%') {
            if scope.is_empty()
                || !scope
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            {
                return None;
            }
            literal
        } else {
            address
        };
        literal.parse::<Ipv6Addr>().ok()?;
        let port = if suffix.is_empty() {
            ""
        } else {
            suffix.strip_prefix(':')?
        };
        (&hostport[..address.len() + 2], port)
    } else {
        let (host, port) = hostport.split_once(':').unwrap_or((hostport, ""));
        if !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            return None;
        }
        (host, port)
    };
    if !port.is_empty() && port.parse::<i32>().ok()? < -1 {
        return None;
    }
    Some((host, user))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    #[test]
    fn raw_components_are_never_normalized() {
        let url = "http://user:pw@EXAMPLE.com:80/a/../b?q=a%2Bb+c&q=second#fragment";
        for (part, expected) in [
            ("HOST", "EXAMPLE.com"),
            ("PATH", "/a/../b"),
            ("FILE", "/a/../b?q=a%2Bb+c&q=second"),
            ("AUTHORITY", "user:pw@EXAMPLE.com:80"),
            ("USERINFO", "user:pw"),
            ("QUERY", "q=a%2Bb+c&q=second"),
        ] {
            assert_eq!(parse(url, part), Some(Some(expected)));
        }
        assert_eq!(parse("https://host", "PATH"), Some(Some("")));
        assert_eq!(parse("https://host?", "QUERY"), Some(Some("")));
        assert_eq!(parse(url, "host"), Some(None));
        for value in [
            "mailto:user@example.org",
            "https://a b/",
            "http://host:bad/",
            "http://[::::]/",
            "http://user@x@y",
        ] {
            assert!(parse(value, "HOST").is_none());
        }
    }
    #[test]
    fn standard_handlers_preserve_case_sensitive_components_and_empty_authorities() {
        for (input, part, expected) in [
            ("  url:HTTP://HOST/漢 字?q=値  ", "PROTOCOL", Some("http")),
            (
                "  url:HTTP://HOST/漢 字?q=値  ",
                "FILE",
                Some("/漢 字?q=値"),
            ),
            ("http:opaque?q=k", "PATH", Some("opaque")),
            ("https://h:", "AUTHORITY", Some("h:")),
            ("https://h:-1", "AUTHORITY", Some("h:-1")),
            ("http://?", "QUERY", Some("")),
            ("http://#ref", "AUTHORITY", Some("")),
            (
                "http://[::ffff:192.0.2.1]:80/p",
                "HOST",
                Some("[::ffff:192.0.2.1]"),
            ),
            (
                "http://[fe80::1%eth0]/",
                "AUTHORITY",
                Some("[fe80::1%eth0]"),
            ),
            ("file:///a", "AUTHORITY", Some("")),
            ("file:////a", "AUTHORITY", None),
            ("file:////a", "FILE", Some("////a")),
            ("ftp://user:pw@HOST/a", "USERINFO", Some("user:pw")),
        ] {
            assert_eq!(parse(input, part), Some(expected), "{input} {part}");
        }
        assert_eq!(parse("https://h:-2/", "HOST"), None);
        assert_eq!(query_value("a&b=first&a&b=second", "a&b"), Some("first"));
        assert_eq!(query_value("a=ignored&=v", ""), Some("v"));
    }

    #[test]
    fn first_raw_query_key_is_literal_and_not_decoded() {
        let args = [
            Arc::new(StringArray::from(vec!["http://h/?a.b=x+y&a.b=z"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["QUERY"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a.b"])) as ArrayRef,
        ];
        assert_eq!(
            evaluate(&args).unwrap().as_ref(),
            &StringArray::from(vec!["x+y"])
        );
    }

    #[test]
    fn consecutive_components_reuse_only_the_same_url_and_part() {
        let args = [
            Arc::new(StringArray::from(vec![
                "http://h/a?x=1&y=2",
                "http://h/a?x=1&y=2",
                "http://h/a?x=1&y=2",
                "http://h/b",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["PATH", "PATH", "HOST", "PATH"])) as ArrayRef,
        ];
        assert_eq!(
            evaluate(&args).unwrap().as_ref(),
            &StringArray::from(vec!["/a", "/a", "h", "/b"])
        );
        let args = [
            Arc::new(StringArray::from(vec!["http://h/?x=1&y=2"; 2])) as ArrayRef,
            Arc::new(StringArray::from(vec!["QUERY"; 2])) as ArrayRef,
            Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef,
        ];
        assert_eq!(
            evaluate(&args).unwrap().as_ref(),
            &StringArray::from(vec!["1", "2"])
        );
    }
}
