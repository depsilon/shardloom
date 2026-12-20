//! Borrow text spans from the framed record. Discovery, replay and whole
//! documents all use the same row grammar and exact numeric domain.

use super::{unsupported_sql_error, validate_sql_identifier};
use shardloom_core::{Result, ScalarValue};
use shardloom_exec::compute_pool::CancellationToken;

#[path = "json_checked.rs"]
mod checked;
use checked::Checked;

type Fields = Vec<(String, ScalarValue)>;

/// The declared delimited list uses the JSON array syntax for nullable int64
/// elements. Parse flat tokens directly into scalar slots under the reader's
/// per-record grant. No float conversion, JSON value tree or child inference.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) fn integer_list(
    raw: &str,
    name: &str,
    cancellation: &CancellationToken,
) -> Result<ScalarValue> {
    let mut values = Vec::new();
    if check_integer_list(raw, name, cancellation, Some(&mut values))? {
        Ok(ScalarValue::Null)
    } else {
        Ok(ScalarValue::List(values))
    }
}

/// Return whether the list is null. Discovery uses this same validator
/// without allocating child slots once the profile is complete.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) fn check_integer_list(
    raw: &str,
    name: &str,
    cancellation: &CancellationToken,
    mut output: Option<&mut Vec<ScalarValue>>,
) -> Result<bool> {
    let invalid = || {
        unsupported_sql_error(&format!(
            "column '{name}' requires a JSON list of int64 or null elements"
        ))
    };
    let raw = raw.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("null") {
        return Ok(true);
    }
    let elements = raw
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(invalid)?;
    if !elements.trim_matches([' ', '\t', '\n', '\r']).is_empty() {
        cancellation.check()?;
        let count = elements.split(',').count();
        // Every element takes at least one byte, plus a comma after the first.
        // Check this before reserving so malformed rows cannot inflate the grant.
        if count > elements.len().div_ceil(2) {
            return Err(invalid());
        }
        if let Some(values) = &mut output {
            values.try_reserve_exact(count).map_err(|_| invalid())?;
        }
        for element in elements.split(',') {
            cancellation.check()?;
            let token = element.trim_matches([' ', '\t', '\n', '\r']);
            if output.is_none() {
                // Canonical short JSON integers fit i64. Enforce the JSON
                // leading-zero rule before declining scalar construction.
                let digits = token.strip_prefix('-').unwrap_or(token);
                if token == "null"
                    || (super::delimited::short_digits(digits, 18)
                        && (digits.len() == 1 || !digits.starts_with('0')))
                {
                    continue;
                }
            }
            let value = match token {
                "null" => ScalarValue::Null,
                "-0" => ScalarValue::Int64(0),
                token => {
                    ScalarValue::Int64(serde_json::from_str::<i64>(token).map_err(|_| invalid())?)
                }
            };
            if let Some(values) = &mut output {
                values.push(value);
            }
        }
    }
    Ok(false)
}

pub(super) fn parse(
    raw: &str,
    requested: impl Fn(&str) -> bool,
    cancellation: Option<&CancellationToken>,
) -> Result<Fields> {
    let mut fields = Vec::new();
    visit(raw, requested, cancellation, |k, v| fields.push((k, v)))?;
    Ok(fields)
}

pub(super) fn visit(
    raw: &str,
    requested: impl Fn(&str) -> bool,
    cancellation: Option<&CancellationToken>,
    visitor: impl FnMut(String, ScalarValue),
) -> Result<()> {
    let mut cursor = Cursor::new(raw.trim(), cancellation);
    cursor.row("JSONL", &requested, visitor)?;
    if cursor.next()?.is_some() {
        return Err(unsupported_sql_error(
            "JSONL rows must contain exactly one JSON object per line",
        ));
    }
    cursor.check()
}
#[cfg(any(
    test,
    not(all(
        feature = "vortex-local-primitives",
        feature = "vortex-write",
        feature = "universal-format-io",
        unix
    ))
))]
pub(super) fn document(
    content: &str,
    requested: impl Fn(&str) -> bool,
    cancellation: &CancellationToken,
    mut visitor: impl FnMut(Fields) -> Result<()>,
) -> Result<()> {
    cancellation.check()?;
    let mut cursor = Cursor::new(
        content.trim_start_matches('\u{feff}').trim(),
        Some(cancellation),
    );
    let read = |cursor: &mut Cursor<'_>| -> Result<Fields> {
        let mut fields = Vec::new();
        cursor.row("JSON", &requested, |k, v| fields.push((k, v)))?;
        Ok(fields)
    };
    match cursor.next()? {
        None => {
            return Err(unsupported_sql_error(
                "JSON source must include one flat object or an array of flat object rows",
            ));
        }
        Some(b'{') => {
            let fields = read(&mut cursor)?;
            if cursor.next()?.is_some() {
                return Err(unsupported_sql_error(
                    "JSON source must contain exactly one flat object or one array of flat objects",
                ));
            }
            visitor(fields)?;
        }
        Some(b'[') => {
            cursor.index += 1;
            loop {
                cancellation.check()?;
                if cursor.next()? == Some(b']') {
                    cursor.index += 1;
                    break;
                }
                visitor(read(&mut cursor)?)?;
                match cursor.next()? {
                    Some(b',') => cursor.index += 1,
                    Some(b']') => {
                        cursor.index += 1;
                        break;
                    }
                    _ => {
                        return Err(unsupported_sql_error(
                            "JSON array rows must be separated by ','",
                        ));
                    }
                }
            }
            if cursor.next()?.is_some() {
                return Err(unsupported_sql_error(
                    "JSON source array must be the only top-level value",
                ));
            }
        }
        _ => {
            return Err(unsupported_sql_error(
                "JSON source must be a flat object or an array of flat object rows",
            ));
        }
    }
    cancellation.check()
}

// Delimiters are ASCII. Slice only at a delimiter or at the end of a
// complete UTF-8 token. Whitespace retains the original Unicode semantics.
struct Cursor<'a> {
    raw: &'a str,
    index: usize,
    cancellation: Option<&'a CancellationToken>,
}

impl<'a> Cursor<'a> {
    fn new(raw: &'a str, cancellation: Option<&'a CancellationToken>) -> Self {
        Self {
            raw,
            index: 0,
            cancellation,
        }
    }

    fn check(&self) -> Result<()> {
        if let Some(token) = self.cancellation {
            token.check()?;
        }
        Ok(())
    }

    fn checkpoint(&self) -> Result<()> {
        // A Unicode escape advances by at most six bytes per iteration.
        if self.index % 4096 < 6 {
            self.check()?;
        }
        Ok(())
    }

    fn byte(&self) -> Option<u8> {
        self.raw.as_bytes().get(self.index).copied()
    }

    fn next(&mut self) -> Result<Option<u8>> {
        while let Some(ch) = self.raw[self.index..].chars().next() {
            if !ch.is_whitespace() {
                break;
            }
            self.checkpoint()?;
            self.index += ch.len_utf8();
        }
        Ok(self.byte())
    }

    fn row(
        &mut self,
        source_label: &str,
        requested: &impl Fn(&str) -> bool,
        mut visitor: impl FnMut(String, ScalarValue),
    ) -> Result<()> {
        self.check()?;
        if self.next()? != Some(b'{') {
            return Err(unsupported_sql_error(&format!(
                "{source_label} rows must be flat JSON objects"
            )));
        }
        self.index += 1;
        let mut present = false;
        loop {
            self.check()?;
            if self.next()? == Some(b'}') {
                self.index += 1;
                break;
            }
            let key = self.string()?.decode()?;
            validate_sql_identifier(&key)?;
            self.colon()?;
            let value = self.value(requested(&key))?;
            // Keep even an omitted name for binding and generation checks.
            visitor(key, value);
            present = true;
            match self.next()? {
                Some(b',') => self.index += 1,
                Some(b'}') => {
                    self.index += 1;
                    break;
                }
                _ => {
                    return Err(unsupported_sql_error(
                        "JSON object fields must be separated by ','",
                    ));
                }
            }
        }
        if !present {
            return Err(unsupported_sql_error(&format!(
                "{source_label} object rows must include at least one field"
            )));
        }
        self.check()
    }

    fn colon(&mut self) -> Result<()> {
        if self.next()? != Some(b':') {
            return Err(unsupported_sql_error(
                "JSON object fields must use ':' between key and value",
            ));
        }
        self.index += 1;
        Ok(())
    }

    fn value(&mut self, requested: bool) -> Result<ScalarValue> {
        match self.next()? {
            Some(b'"') => {
                let token = self.string()?;
                if !requested {
                    if !token.plain {
                        serde_json::from_str::<Checked>(token.raw)
                            .map_err(|error| string_error(&error))?;
                    }
                    return Ok(ScalarValue::Null);
                }
                #[cfg(test)]
                super::TEXT_PAYLOADS.set(super::TEXT_PAYLOADS.get() + 1);
                Ok(ScalarValue::Utf8(token.decode()?))
            }
            Some(b'{' | b'[') => {
                let start = self.index;
                self.nested(0)?;
                let raw = &self.raw[start..self.index];
                if !requested {
                    serde_json::from_str::<Checked>(raw).map_err(|error| nested_error(&error))?;
                    return Ok(ScalarValue::Null);
                }
                let value = serde_json::from_str::<serde_json::Value>(raw)
                    .map_err(|error| nested_error(&error))?;
                #[cfg(test)]
                super::TEXT_PAYLOADS.set(super::TEXT_PAYLOADS.get() + 1);
                let canonical=serde_json::to_string(&value).map_err(|error| {
                    unsupported_sql_error(&format!(
                        "JSON nested object/array value could not be normalized as UTF-8 JSON payload: {error}"
                    ))
                })?;
                Ok(ScalarValue::Utf8(canonical))
            }
            Some(_) => {
                let value = self.bare(false)?;
                Ok(if requested { value } else { ScalarValue::Null })
            }
            None => Err(unsupported_sql_error("JSONL object value is missing")),
        }
    }

    fn bare(&mut self, nested: bool) -> Result<ScalarValue> {
        let start = self.index;
        while let Some(ch) = self.byte() {
            self.checkpoint()?;
            if matches!(ch, b',' | b'}') || (nested && ch == b']') {
                break;
            }
            self.index += 1;
        }
        let token = self.raw[start..self.index].trim();
        if token.is_empty() {
            return Err(unsupported_sql_error(
                "JSON scalar values must not be empty",
            ));
        }
        parse_json_bare_scalar(token)
    }

    // Check exact integer ranges inside opaque JSON before Serde can widen
    // an out-of-range number to floating point. Bound lexical descent too.
    fn nested(&mut self, depth: usize) -> Result<()> {
        if depth >= 128 {
            return Err(unsupported_sql_error(
                "JSON nested object/array value is not valid JSON: recursion limit exceeded",
            ));
        }
        let object = self.byte() == Some(b'{');
        let end = if object { b'}' } else { b']' };
        self.index += 1;
        loop {
            self.check()?;
            if self.next()? == Some(end) {
                self.index += 1;
                return Ok(());
            }
            if object {
                self.string()?;
                self.colon()?;
            }
            match self.next()? {
                Some(b'{' | b'[') => self.nested(depth + 1)?,
                Some(b'"') => {
                    self.string()?;
                }
                Some(_) => {
                    self.bare(true)?;
                }
                None => return Err(unsupported_sql_error("JSONL object value is missing")),
            }
            match self.next()? {
                Some(b',') => self.index += 1,
                Some(ch) if ch == end => {
                    self.index += 1;
                    return Ok(());
                }
                _ => {
                    return Err(unsupported_sql_error(if object {
                        "JSON object fields must be separated by ','"
                    } else {
                        "JSON array values must be separated by ','"
                    }));
                }
            }
        }
    }

    fn string(&mut self) -> Result<Quoted<'a>> {
        if self.byte() != Some(b'"') {
            return Err(unsupported_sql_error(
                "JSON object keys and string values must be quoted strings",
            ));
        }
        let start = self.index;
        self.index += 1;
        let mut plain = true;
        while let Some(ch) = self.byte() {
            self.checkpoint()?;
            self.index += 1;
            match ch {
                b'"' => {
                    return Ok(Quoted {
                        raw: &self.raw[start..self.index],
                        plain,
                    });
                }
                b'\\' => {
                    plain = false;
                    let Some(escaped) = self.byte() else {
                        return Err(unsupported_sql_error("JSONL string escape is incomplete"));
                    };
                    self.index += 1;
                    match escaped {
                        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                        b'u' => {
                            for _ in 0..4 {
                                let Some(hex) = self.byte() else {
                                    return Err(unsupported_sql_error(
                                        "JSON unicode escape is incomplete",
                                    ));
                                };
                                if !hex.is_ascii_hexdigit() {
                                    return Err(unsupported_sql_error(
                                        "JSON unicode escape must contain four hex digits",
                                    ));
                                }
                                self.index += 1;
                            }
                        }
                        _ => {
                            return Err(unsupported_sql_error(
                                "JSON string contains an unsupported escape sequence",
                            ));
                        }
                    }
                }
                0..=31 => plain = false,
                _ => {}
            }
        }
        Err(unsupported_sql_error("JSON string is not closed"))
    }
}

struct Quoted<'a> {
    raw: &'a str,
    plain: bool,
}

impl Quoted<'_> {
    fn decode(self) -> Result<String> {
        if self.plain {
            return Ok(self.raw[1..self.raw.len() - 1].to_owned());
        }
        serde_json::from_str(self.raw).map_err(|error| string_error(&error))
    }
}

fn string_error(error: &serde_json::Error) -> shardloom_core::ShardLoomError {
    unsupported_sql_error(&format!(
        "JSON string value is not valid JSON text: {error}"
    ))
}

fn nested_error(error: &serde_json::Error) -> shardloom_core::ShardLoomError {
    unsupported_sql_error(&format!(
        "JSON nested object/array value is not valid JSON: {error}"
    ))
}

fn parse_json_bare_scalar(token: &str) -> Result<ScalarValue> {
    if token == "null" {
        Ok(ScalarValue::Null)
    } else if token == "true" {
        Ok(ScalarValue::Boolean(true))
    } else if token == "false" {
        Ok(ScalarValue::Boolean(false))
    } else if let Ok(parsed) = token.parse::<i64>() {
        Ok(ScalarValue::Int64(parsed))
    } else if let Ok(parsed) = token.parse::<u64>() {
        Ok(ScalarValue::UInt64(parsed))
    } else if token
        .trim_start_matches(['-', '+'])
        .bytes()
        .all(|byte| byte.is_ascii_digit())
    {
        Err(unsupported_sql_error(
            "JSON integer is outside the exact int64/uint64 range; use an explicit string representation",
        ))
    } else if let Ok(parsed) = token.parse::<f64>() {
        if parsed.is_finite() {
            Ok(ScalarValue::Float64(parsed))
        } else {
            Err(unsupported_sql_error(
                "JSON numeric values must be finite int64 or float64 scalars",
            ))
        }
    } else {
        Err(unsupported_sql_error(
            "JSON bare values are limited to null, booleans, finite numbers, and quoted strings",
        ))
    }
}
