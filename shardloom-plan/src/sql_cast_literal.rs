// SPDX-License-Identifier: Apache-2.0

//! Resolve literal syntax against an explicit cast while the original SQL
//! token is available. A typed operand or a computation keeps its own type.

use super::{
    Diagnostic, LogicalDType, LogicalExpr, Result, ScalarValue, SqlExpr, SqlUnaryOp, SqlValue,
    unsupported_diag, unsupported_sql_error,
};
use shardloom_core::expression::{
    ComparisonLiteral, decimal128_dtype_parts, parse_decimal128_text,
};
use std::borrow::Cow;

// Visit only parentheses and signs. In particular, -(1.2) has a unary
// expression in the ordinary binder, whereas -1.2 is already a literal.
fn number(mut expr: &SqlExpr) -> Option<Cow<'_, str>> {
    let mut negative = false;
    loop {
        match expr {
            SqlExpr::Nested(inner) => expr = inner,
            SqlExpr::UnaryOp {
                op: op @ (SqlUnaryOp::Plus | SqlUnaryOp::Minus),
                expr: inner,
            } => {
                negative ^= matches!(op, SqlUnaryOp::Minus);
                expr = inner;
            }
            SqlExpr::Value(value) => {
                let SqlValue::Number(text, _) = &value.value else {
                    return None;
                };
                return Some(if negative {
                    Cow::Owned(format!("-{text}"))
                } else {
                    Cow::Borrowed(text)
                });
            }
            _ => return None,
        }
    }
}

pub(super) fn preserve_fraction(raw: &SqlExpr, operand: &mut LogicalExpr) {
    if let LogicalExpr::Literal(ScalarValue::Float64(value)) = operand
        && let Some(token) = number(raw)
        && token.contains('.')
        && !token.contains(['e', 'E'])
    {
        *operand = LogicalExpr::Number {
            token: token.into_owned(),
            value: *value,
        };
    }
}

// Only redundant zeros in an unquoted numeric token can be discarded.
// A string still follows the strict text cast and exponent rules in core.
fn at_scale(raw: &str, scale: u8) -> &str {
    let Some((whole, fraction)) = raw.split_once('.') else {
        return raw;
    };
    let scale = usize::from(scale);
    if fraction.len() <= scale
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.as_bytes()[scale..].iter().all(|&b| b == b'0')
    {
        return raw;
    }
    if scale == 0 {
        if whole.is_empty() || whole == "-" {
            "0"
        } else {
            whole
        }
    } else {
        &raw[..whole.len() + 1 + scale]
    }
}

/// Bind the decoded string or original number opposite a decimal SQL cast.
/// Both SQL grammars use this conversion before constructing a comparison.
///
/// # Errors
/// Rejects invalid text, inexact scale or precision overflow.
pub fn decimal_comparison_literal(
    text: &str,
    quoted: bool,
    precision: u8,
    scale: u8,
) -> Result<ScalarValue> {
    let raw = if quoted { text } else { at_scale(text, scale) };
    let value = parse_decimal128_text(raw, precision, scale).map_err(|reason| {
        unsupported_sql_error(&format!(
            "CAST predicate literal cannot be cast to decimal128({precision},{scale}): {reason}"
        ))
    })?;
    Ok(ScalarValue::Decimal128 {
        value,
        precision,
        scale,
    })
}

fn decimal(target: &str) -> Option<(u8, u8)> {
    target.strip_prefix("decimal128(")?;
    decimal128_dtype_parts(&LogicalDType::Extension(target.to_owned()))
}

/// Leave the conversion in the expression so `TRY_CAST`, short circuiting and
/// ordered errors have their normal behavior. Preserve fractional digits that
/// a float64 would have rounded before the decimal cast could see them.
pub(super) fn preserve_number(target: &str, raw: &SqlExpr, input: &mut LogicalExpr) {
    if matches!(
        input,
        LogicalExpr::Literal(ScalarValue::Float64(_)) | LogicalExpr::Unary { .. }
    ) && let Some((_, scale)) = decimal(target)
        && let Some(token) = number(raw)
    {
        *input = LogicalExpr::Literal(ScalarValue::Utf8(at_scale(&token, scale).to_owned()));
    }
}

pub(super) fn comparison(
    peer: &LogicalExpr,
    raw: &SqlExpr,
    operand: &mut LogicalExpr,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<()> {
    let LogicalExpr::Cast { target_dtype, .. } = peer else {
        return Ok(());
    };
    let target = match target_dtype.as_str() {
        "binary" => LogicalDType::Binary,
        name if name.starts_with("decimal128(") => LogicalDType::Extension(target_dtype.clone()),
        _ => return Ok(()),
    };
    let parsed = if let LogicalExpr::Literal(value) = operand
        && let Some(literal) = ComparisonLiteral::for_cast(&target, value)
    {
        literal.resolve().map_err(|reason| {
            unsupported_sql_error(&format!(
                "CAST predicate literal cannot be cast to {target_dtype}: {reason}"
            ))
        })
    } else if let Some((precision, scale)) = decimal128_dtype_parts(&target)
        && let Some(text) = number(raw)
    {
        // A SQL number may have already become a rounded float or a unary
        // expression. Only the parser can still supply its original digits.
        decimal_comparison_literal(&text, false, precision, scale)
    } else {
        return Ok(());
    };
    *operand = LogicalExpr::Literal(parsed.inspect_err(|error| {
        diagnostics.push(unsupported_diag("sql.decimal_literal", &error.to_string()));
    })?);
    Ok(())
}
