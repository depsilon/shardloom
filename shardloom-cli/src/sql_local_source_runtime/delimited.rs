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
    let mut chars = raw.char_indices().peekable();
    let mut quoted = false;
    let mut start = 0;
    let mut index = 0;
    while let Some((offset, ch)) = chars.next() {
        if offset % 4096 < 4
            && let Some(token) = cancellation
        {
            token.check()?;
        }
        match ch {
            '"' if quoted && chars.peek().is_some_and(|(_, next)| *next == '"') => {
                chars.next();
            }
            '"' if quoted => {
                quoted = false;
                if chars.peek().is_some_and(|(_, next)| *next != delimiter) {
                    return Err(unsupported_sql_error(
                        "delimited text closing quote must be followed by the delimiter or end of record",
                    ));
                }
            }
            '"' if offset == start => quoted = true,
            '"' => {
                return Err(unsupported_sql_error(
                    "delimited text quote may only open at the beginning of a field",
                ));
            }
            ch if ch == delimiter && !quoted => {
                field(index, &raw[start..offset]);
                start = offset + ch.len_utf8();
                index += 1;
            }
            _ => {}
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

// Only spans returned by the validator may reach this function.
fn value(raw: &str) -> Cow<'_, str> {
    #[cfg(test)]
    super::TEXT_PAYLOADS.set(super::TEXT_PAYLOADS.get() + 1);
    if !raw.starts_with('"') {
        return Cow::Borrowed(raw);
    }
    let inner = &raw[1..raw.len() - 1];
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
    let mut fields = vec![""; count];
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
        .into_iter()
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
