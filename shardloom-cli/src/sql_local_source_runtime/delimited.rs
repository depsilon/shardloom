//! One delimited grammar for inference, headers and projected replay.
//! Validate the whole record before invoking any requested scalar codecs.

use super::unsupported_sql_error;
use shardloom_core::Result;
use shardloom_exec::compute_pool::CancellationToken;
use std::borrow::Cow;

fn visit<'a>(
    raw: &'a str,
    delimiter: char,
    cancellation: Option<&CancellationToken>,
    mut field: impl FnMut(usize, &'a str),
) -> Result<usize> {
    // CSV and TSV use single-byte structural characters. Their offsets are
    // always UTF-8 boundaries, even when a chunk ends in a multibyte value.
    const CHUNK: usize = 4096;
    let delimiter = match delimiter {
        ',' => b',',
        '\t' => b'\t',
        _ => return Err(unsupported_sql_error("expected a CSV or TSV delimiter")),
    };
    let bytes = raw.as_bytes();
    let mut quoted = false;
    let mut escaped = false;
    let mut start = 0;
    let mut index = 0;
    for (block, chunk) in bytes.chunks(CHUNK).enumerate() {
        if let Some(token) = cancellation {
            token.check()?;
        }
        for offset in memchr::memchr2_iter(b'"', delimiter, chunk) {
            let offset = block * CHUNK + offset;
            if escaped {
                // The second quote can be the first byte of the next chunk.
                escaped = false;
            } else if bytes[offset] == delimiter {
                if !quoted {
                    field(index, &raw[start..offset]);
                    start = offset + 1;
                    index += 1;
                }
            } else if quoted {
                match bytes.get(offset + 1) {
                    Some(b'"') => escaped = true,
                    None => quoted = false,
                    Some(&next) if next == delimiter => quoted = false,
                    _ => {
                        return Err(unsupported_sql_error(
                            "delimited text closing quote must be followed by the delimiter or end of record",
                        ));
                    }
                }
            } else if offset == start {
                quoted = true;
            } else {
                return Err(unsupported_sql_error(
                    "delimited text quote may only open at the beginning of a field",
                ));
            }
        }
    }
    if let Some(token) = cancellation {
        token.check()?;
    }
    if quoted {
        return Err(unsupported_sql_error("CSV quoted field is not closed"));
    }
    field(index, &raw[start..]);
    Ok(index + 1)
}

/// Validate in source order without collecting field spans. Keep the parser's
/// first codec error pending so record syntax and width still take precedence.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) fn observe(
    raw: &str,
    delimiter: char,
    width: usize,
    cancellation: &CancellationToken,
    mut check: impl FnMut(usize, &str) -> Result<()>,
) -> Result<()> {
    let mut result = Ok(());
    let observed = visit(raw, delimiter, Some(cancellation), |index, span| {
        if index < width && result.is_ok() {
            result = check(index, span);
        }
    })?;
    if observed != width {
        return Err(unsupported_sql_error("CSV row width must match its header"));
    }
    result
}

// Only spans returned by the validator may reach this function.
fn value(raw: &str) -> Cow<'_, str> {
    #[cfg(test)]
    super::TEXT_PAYLOADS.set(super::TEXT_PAYLOADS.get() + 1);
    unescape(raw)
}

pub(super) fn inner(raw: &str) -> &str {
    if raw.starts_with('"') {
        &raw[1..raw.len() - 1]
    } else {
        raw
    }
}

pub(super) fn unescape(raw: &str) -> Cow<'_, str> {
    if !raw.starts_with('"') {
        // The grammar already rejected any quote in an unquoted field.
        return Cow::Borrowed(raw);
    }
    let inner = inner(raw);
    if inner.contains('"') {
        Cow::Owned(inner.replace("\"\"", "\""))
    } else {
        Cow::Borrowed(inner)
    }
}

pub(super) fn split_delimited_record(raw: &str, delimiter: char) -> Result<Vec<String>> {
    let mut fields = Vec::new();
    visit(raw, delimiter, None, |_, cell| {
        fields.push(value(cell).into_owned());
    })?;
    Ok(fields)
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[derive(Clone, Copy)]
pub(super) struct Projection<'a> {
    pub(super) schema: &'a arrow_schema::Schema,
    pub(super) indices: &'a [usize],
    pub(super) order: Option<&'a [usize]>,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) fn decode<T>(
    raw: &str,
    delimiter: char,
    width: usize,
    projection: Option<Projection<'_>>,
    cancellation: &CancellationToken,
    mut parse: impl FnMut(usize, &str, bool) -> Result<T>,
) -> Result<Vec<T>> {
    // The reader compiles source order once. If this record cannot possibly
    // match the header, still check its syntax before reporting width.
    let count = if width > raw.len().saturating_add(1) {
        0
    } else {
        projection.map_or(width, |p| p.indices.len())
    };
    let source = |slot: usize| projection.map_or(slot, |p| p.indices[slot]);
    let order = projection.and_then(|p| p.order);
    // Hold only selected slices until the grammar and row width are known.
    // A narrow projection needs no separate heap allocation for these spans.
    let mut inline = [""; 16];
    let mut wide;
    let fields = if count <= inline.len() {
        &mut inline[..count]
    } else {
        wide = vec![""; count];
        wide.as_mut_slice()
    };
    let mut next = 0;
    let observed = visit(raw, delimiter, Some(cancellation), |index, span| {
        while next < count {
            let slot = order.map_or(next, |slots| slots[next]);
            if source(slot) != index {
                break;
            }
            fields[slot] = span;
            next += 1;
        }
    })?;
    if observed != width {
        return Err(unsupported_sql_error("CSV row width must match its header"));
    }
    fields
        .iter()
        .copied()
        .enumerate()
        .map(|(slot, span)| {
            if slot.is_multiple_of(4096) {
                cancellation.check()?;
            }
            let index = source(slot);
            if index >= width {
                return Err(unsupported_sql_error(
                    "CSV projection exceeds its header width",
                ));
            }
            parse(index, &value(span), span.starts_with('"'))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_structural_bytes_across_quotes_and_utf8_boundaries() {
        for delimiter in [',', '\t'] {
            for boundary in [4096, 8192] {
                for length in boundary - 12..=boundary + 1 {
                    let prefix = "a".repeat(length);
                    for tail in ["", "雪", "\"", "\"\"", "\r\n", "雪\",", "\t雪\"é\""] {
                        let expected = [format!("{prefix}{tail}"), "b雪".into(), String::new()];
                        let escaped = expected[0].replace('"', "\"\"");
                        let raw = format!("\"{escaped}\"{delimiter}b雪{delimiter}");
                        assert_eq!(split_delimited_record(&raw, delimiter).unwrap(), expected);
                    }
                    for invalid in [
                        format!("\"{prefix}\"é{delimiter}"),
                        format!("{prefix}\"\"{delimiter}"),
                        format!("\"{prefix}\"\"{delimiter}"),
                    ] {
                        assert!(split_delimited_record(&invalid, delimiter).is_err());
                    }
                }
            }
        }
    }
}
