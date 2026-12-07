// Added for Spark TRY_PARSE_URL in the Sail 0.7.1 extraction. See UPSTREAM.md.
use std::net::Ipv6Addr;

/// java.net.URI accepts both hierarchical references and opaque scheme-specific parts.
/// Validate the original spelling before the URL parser can normalize it.
pub(super) fn valid(value: &str) -> bool {
    if value.chars().any(|c| {
        c.is_control()
            || c.is_whitespace()
            || matches!(c, '<' | '>' | '"' | '{' | '}' | '|' | '\\' | '^' | '`')
    }) {
        return false;
    }
    let (reference, fragment) = value.split_once('#').unwrap_or((value, ""));
    if fragment.contains('#') || !valid_escapes(fragment) {
        return false;
    }

    let mut reference = reference;
    if let Some(index) = reference.find([':', '/', '?'])
        && reference.as_bytes()[index] == b':'
    {
        let scheme = &reference.as_bytes()[..index];
        if !scheme.first().is_some_and(u8::is_ascii_alphabetic)
            || !scheme
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        {
            return false;
        }
        reference = &reference[index + 1..];
        if !reference.starts_with('/') {
            return !reference.is_empty() && valid_escapes(reference);
        }
    }

    let (hierarchy, query) = reference.split_once('?').unwrap_or((reference, ""));
    let path = if let Some(rest) = hierarchy.strip_prefix("//") {
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        if reference == "//" && !value.contains('#') || !valid_authority(authority) {
            return false;
        }
        path
    } else {
        hierarchy
    };
    !path.contains(['[', ']']) && valid_escapes(path) && valid_escapes(query)
}

fn valid_escapes(component: &str) -> bool {
    let bytes = component.as_bytes();
    component.match_indices('%').all(|(i, _)| {
        bytes
            .get(i + 1..i + 3)
            .is_some_and(|s| s.iter().all(u8::is_ascii_hexdigit))
    })
}

fn valid_authority(authority: &str) -> bool {
    if !authority.contains(['[', ']']) {
        return valid_escapes(authority);
    }
    let (userinfo, host_port) = authority.split_once('@').unwrap_or(("", authority));
    if userinfo.contains(['[', ']']) || !valid_escapes(userinfo) {
        return false;
    }
    let Some((literal, port)) = host_port.strip_prefix('[').and_then(|s| s.split_once(']')) else {
        return false;
    };
    if !port.is_empty()
        && !port.strip_prefix(':').is_some_and(|s| {
            s.is_empty() || s.bytes().all(|b| b.is_ascii_digit()) && s.parse::<i32>().is_ok()
        })
    {
        return false;
    }
    let address = if let Some((address, scope)) = literal.split_once('%') {
        if scope.is_empty()
            || !scope
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))
        {
            return false;
        }
        address
    } else {
        literal
    };
    if address.parse::<Ipv6Addr>().is_ok() {
        return true;
    }
    // Java accepts leading zeros in an embedded dotted-decimal IPv4 suffix.
    let Some((prefix, tail)) = address.rsplit_once(':') else {
        return false;
    };
    let octets: Option<Vec<_>> = tail
        .split('.')
        .map(|s| {
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            s.parse::<u8>().ok().map(|v| v.to_string())
        })
        .collect();
    octets.is_some_and(|v| {
        v.len() == 4
            && format!("{prefix}:{}", v.join("."))
                .parse::<Ipv6Addr>()
                .is_ok()
    })
}
