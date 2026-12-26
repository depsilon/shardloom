//! Bind unary text dispatch after the unchanged complete argument preparation.
//! Borrowed inputs remain inside their native owner; output is independently copied.

use super::super::{ArrayRef, Expression, NativeExecutionContext};
use super::{Function, KeyColumn, Result, Value, growth, output, vortex_error};
use crate::local_primitives::native_relational_expression::Kind;
use std::borrow::Cow;

#[path = "native_relational_dictionary_expression.rs"]
mod dictionary;

#[path = "native_relational_tokens.rs"]
mod tokens;

#[cfg(test)]
#[path = "native_relational_scalar_batch_tests.rs"]
mod tests;

/// Two literal spans in source order, separated and surrounded by
/// arbitrary text. The earliest first match leaves the largest possible
/// suffix. Do not interpret flags, escapes or other regex operators here.
fn ordered_literals(pattern: &str) -> Option<impl Fn(&str) -> bool + '_> {
    let middle = pattern
        .strip_prefix(r"\A(?s:.*)")?
        .strip_suffix(r"(?s:.*)\z")?;
    let (first, second) = middle.split_once("(?s:.*)")?;
    for span in [first, second] {
        if span.is_empty() || span.bytes().any(|b| br"\.^$|?*+()[]{}".contains(&b)) {
            return None;
        }
    }
    let before = memchr::memmem::Finder::new(first.as_bytes());
    let after = memchr::memmem::Finder::new(second.as_bytes());
    Some(move |text: &str| {
        let bytes = text.as_bytes();
        before
            .find(bytes)
            .is_some_and(|start| after.find(&bytes[start + first.len()..]).is_some())
    })
}

impl Function {
    pub(in crate::local_primitives) fn evaluate_prepared(
        &self,
        expression: &Expression,
        columns: &[KeyColumn],
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        if matches!(self, Self::AlnumTokens) {
            let [input] = columns else {
                return Err(super::failed("alnum_tokens requires one text argument"));
            };
            return tokens::build(input, &expression.dtype, rows, context).map(Some);
        }
        if let Self::StableBucket(bucket) = self {
            let [key] = columns else {
                return Err(super::failed("stable_bucket requires one bound native key"));
            };
            let value = |row| bucket.value(key, row, context);
            if let KeyColumn::Variable(values) = key
                && let Some((_, valid, codes, _)) = values.dict_epoch()
                && !codes.primitive().dtype().is_nullable()
                && valid.all_true()
            {
                return dictionary::Output::prepare(values, rows, context)?
                    .build(expression, context, value)
                    .map(Some);
            }
            // A NULL dictionary code is a key here. Copying its validity
            // into the non-null result would silently drop that bucket.
            return expression.build(rows, context, value).map(Some);
        }
        if matches!(self, Self::Substr | Self::Left | Self::Right) {
            return self.prepared_window(expression, columns, rows, context);
        }
        self.prepared_text(expression, columns, rows, context)
    }

    // A dictionary can share one transformed value per code only when
    // every live row uses exactly the same valid character bounds.
    fn prepared_window(
        &self,
        expression: &Expression,
        columns: &[KeyColumn],
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        let (Kind::Function { args, .. }, [KeyColumn::Variable(values), ..]) =
            (&expression.kind, columns)
        else {
            return Ok(None);
        };
        let width = if matches!(self, Self::Substr) { 3 } else { 2 };
        if rows == 0
            || !values.is_utf8()
            || columns.len() != width
            || args.len() != width
            || !args[1..].iter().all(|arg| {
                matches!(&arg.kind, Kind::Literal(value) if value.is_valid() && value.dtype().is_int())
            })
        {
            return Ok(None);
        }
        let Ok(window) = self.text_window(|index| super::integer(&columns[index].cell(0)?)) else {
            return Ok(None);
        };
        #[cfg(all(test, debug_assertions))]
        super::super::super::native_relational_observation::record(|counts| {
            counts.expression_prepared_utf8_batches += 1;
        });
        dictionary::Output::prepare(values, rows, context)?
            .build(expression, context, |row| {
                record_row();
                Ok(match values.utf8_at(row)? {
                    None => Value::Null,
                    Some(text) => Value::Text(Cow::Borrowed(window.apply(text))),
                })
            })
            .map(Some)
    }

    fn prepared_text(
        &self,
        expression: &Expression,
        columns: &[KeyColumn],
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        let (values, pattern) = match (self, columns) {
            (Self::Regex(_), [KeyColumn::Variable(values), pattern]) => (values, Some(pattern)),
            (
                Self::Lower | Self::Upper | Self::Trim | Self::Length | Self::ByteLength,
                [KeyColumn::Variable(values)],
            ) => (values, None),
            _ => return Ok(None),
        };
        if !values.is_utf8() {
            return Ok(None);
        }
        // The public binder requires a literal regex pattern. Keep that
        // semantic condition explicit here too: a varying sibling's null mask
        // cannot be represented by one result per text-domain entry.
        if pattern.is_some()
            && !matches!(
                &expression.kind,
                Kind::Function { args, .. }
                    if matches!(args.get(1).map(|arg| &arg.kind),
                        Some(Kind::Literal(_)))
            )
        {
            return Ok(None);
        }
        #[cfg(all(test, debug_assertions))]
        super::super::super::native_relational_observation::record(|counts| {
            counts.expression_prepared_utf8_batches += 1;
        });
        let builder = dictionary::Output::prepare(values, rows, context)?;
        let mut scratch = context.memory().reserve(0)?;
        macro_rules! build {
            ($row:ident, $text:ident, $value:expr) => {
                builder.build(expression, context, |$row| {
                    record_row();
                    match values.utf8_at($row)? {
                        Some($text) => $value,
                        None => Ok(Value::Null),
                    }
                })
            };
        }
        let result = match self {
            Self::Lower => build!(
                row,
                text,
                output(&mut scratch, growth(text.len(), 8)?, || text.to_lowercase())
            ),
            Self::Upper => build!(
                row,
                text,
                output(&mut scratch, growth(text.len(), 8)?, || text.to_uppercase())
            ),
            Self::Trim => build!(row, text, Ok(Value::Text(Cow::Borrowed(text.trim())))),
            Self::Length => build!(
                row,
                text,
                Ok(Value::Int(
                    i64::try_from(text.chars().count()).map_err(vortex_error)?
                ))
            ),
            Self::ByteLength => builder.build(expression, context, |row| {
                record_row();
                // Preparation already validated every UTF8 domain value. Byte
                // length needs the borrowed byte view, not another text scan.
                Ok(match values.byte_length_at(row)? {
                    Some(bytes) => Value::Int(i64::try_from(bytes).map_err(vortex_error)?),
                    None => Value::Null,
                })
            }),
            Self::Regex(regex) => {
                let pattern = pattern.expect("regex keeps its prepared pattern argument");
                let ordered = ordered_literals(regex.as_str());
                build!(
                    row,
                    text,
                    Ok(if pattern.is_null(row)? {
                        Value::Null
                    } else {
                        Value::Bool(
                            ordered
                                .as_ref()
                                .map_or_else(|| regex.is_match(text), |matches| matches(text)),
                        )
                    })
                )
            }
            _ => unreachable!("unary UTF8 function admitted above"),
        }?;
        Ok(Some(result))
    }
}

fn record_row() {
    #[cfg(all(test, debug_assertions))]
    super::super::super::native_relational_observation::record(|counts| {
        counts.expression_prepared_utf8_rows += 1;
    });
}
