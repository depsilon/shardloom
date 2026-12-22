// SPDX-License-Identifier: Apache-2.0

//! Literal binding shared by typed requests, SQL and the reference evaluators.

use super::{
    EvalFailure, Expression, ExpressionKind, LogicalDType, ScalarValue, decimal128_dtype_parts,
    decimal128_from_scalar,
};

// An untyped fixed-point SQL token has two potential domains until
// binding. Keep its checked coefficient and the corresponding float bits.
// This avoids storing an unbounded source token on the expression tree.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct SqlFraction {
    bits: u64,
    decimal: std::result::Result<(i128, u8, u8), String>,
}

fn fraction(raw: &str) -> std::result::Result<(i128, u8, u8), String> {
    let raw = raw.trim_end_matches('0').trim_end_matches('.');
    let raw = if matches!(raw, "" | "+" | "-") {
        "0"
    } else {
        raw
    };
    let scale = raw.split_once('.').map_or(0, |(_, tail)| tail.len());
    let scale = u8::try_from(scale)
        .ok()
        .filter(|s| *s <= 38)
        .ok_or_else(|| "decimal literal scale exceeds 38".to_owned())?;
    let value = super::parse_decimal128_text(raw, 38, scale)?;
    Ok((
        value,
        super::decimal128_digit_count(value).max(scale),
        scale,
    ))
}

impl Expression {
    /// Preserve the digits of a finite SQL fraction until its peer's domain is bound.
    #[must_use]
    pub fn sql_literal(id: super::ExprId, value: ScalarValue, token: &str) -> Self {
        let mut result = Self::literal(id, value);
        if let ExpressionKind::Literal(ScalarValue::Float64(f)) = result.kind
            && f.is_finite()
            && token.contains('.')
            && !token.contains(['e', 'E'])
            && token
                .parse::<f64>()
                .is_ok_and(|n| n.to_bits() == f.to_bits())
        {
            result.sql_fraction = Some(Box::new(SqlFraction {
                bits: f.to_bits(),
                decimal: fraction(token),
            }));
        }
        result
    }

    /// Resolve a fixed-point number in decimal context without passing its
    /// digits through binary floating point. Scientific notation is floating.
    ///
    /// # Errors
    /// Returns an error if the number cannot be represented by Decimal128.
    pub fn decimal_literal(&self) -> super::Result<Option<ScalarValue>> {
        let Some(fraction) = self.sql_fraction.as_deref() else {
            return Ok(None);
        };
        if !matches!(self.kind, ExpressionKind::Literal(ScalarValue::Float64(f)) if f.to_bits() == fraction.bits)
        {
            return Ok(None);
        }
        let (value, precision, scale) = fraction
            .decimal
            .clone()
            .map_err(super::ShardLoomError::InvalidOperation)?;
        Ok(Some(ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        }))
    }

    // Only a literal can depend on the type of its peer. Bind that peer
    // once and never build an unused full-width floating point column.
    pub(super) fn eval_pair<T>(
        left: &Self,
        right: &Self,
        mut operand: impl FnMut(&Self, &Self) -> super::EvalResult<T>,
        dtype: impl Fn(&T) -> LogicalDType,
        literal: impl Fn(&ScalarValue) -> T,
    ) -> super::EvalResult<(T, T)> {
        let resolve = |input: &Self, peer: &T| -> super::EvalResult<Option<T>> {
            if input.sql_fraction.is_some() && decimal128_dtype_parts(&dtype(peer)).is_some() {
                return input
                    .decimal_literal()
                    .map(|value| value.as_ref().map(&literal))
                    .map_err(|e| EvalFailure::invalid("decimal_literal", e.to_string()));
            }
            Ok(None)
        };
        if left.sql_fraction.is_some() {
            let rhs = operand(right, left)?;
            let lhs = match resolve(left, &rhs)? {
                Some(value) => value,
                None => operand(left, right)?,
            };
            Ok((lhs, rhs))
        } else {
            let lhs = operand(left, right)?;
            let rhs = match resolve(right, &lhs)? {
                Some(value) => value,
                None => operand(right, left)?,
            };
            Ok((lhs, rhs))
        }
    }
}

/// A comparison against an explicit cast can supply the missing literal type.
/// Keep the input borrowed until the caller has admitted parsing or payload storage.
#[derive(Clone, Copy, Debug)]
pub enum ComparisonLiteral<'a> {
    Binary(&'a [u8]),
    #[non_exhaustive]
    Decimal {
        source: &'a ScalarValue,
        precision: u8,
        scale: u8,
    },
}

impl<'a> ComparisonLiteral<'a> {
    /// A float has already lost its spelling. It requires its own explicit cast.
    #[must_use]
    pub fn for_cast(target: &LogicalDType, source: &'a ScalarValue) -> Option<Self> {
        match (target, source) {
            (LogicalDType::Binary, ScalarValue::Utf8(text)) => Some(Self::Binary(text.as_bytes())),
            (_, ScalarValue::Utf8(_) | ScalarValue::Int64(_) | ScalarValue::UInt64(_)) => {
                let (precision, scale) = decimal128_dtype_parts(target)?;
                Some(Self::Decimal {
                    source,
                    precision,
                    scale,
                })
            }
            _ => None,
        }
    }

    /// Upper bound for temporary decimal parsing storage. Integer text is at
    /// most 20 bytes. Binary payload ownership is charged by the destination.
    #[must_use]
    pub fn scratch_bytes(self) -> u64 {
        let len = match self {
            Self::Binary(_) => return 0,
            Self::Decimal {
                source: ScalarValue::Utf8(text),
                ..
            } => text.len() as u64,
            Self::Decimal { .. } => 20,
        };
        len.saturating_mul(32).saturating_add(2048)
    }

    /// Resolve once at binding. A native binary provider may retain the bytes directly.
    ///
    /// # Errors
    /// Rejects an invalid or inexact decimal literal even opposite a tolerant cast.
    pub fn resolve(self) -> std::result::Result<ScalarValue, String> {
        match self {
            Self::Binary(bytes) => Ok(ScalarValue::Binary(bytes.to_vec())),
            Self::Decimal {
                source,
                precision,
                scale,
            } => decimal128_from_scalar(source, precision, scale, crate::FloatPolicy::Strict)
                .map_err(|error| error.diagnostic.reason.unwrap_or(error.diagnostic.message)),
        }
    }
}

impl Expression {
    /// Look only at the two operand declarations. Neither a computed expression
    /// nor a column with a matching physical dtype is a contextual literal.
    #[must_use]
    pub fn comparison_literal(&self, peer: &Self) -> Option<ComparisonLiteral<'_>> {
        let ExpressionKind::Literal(value) = &self.kind else {
            return None;
        };
        match &peer.kind {
            ExpressionKind::Cast { target_dtype, .. }
            | ExpressionKind::TryCast { target_dtype, .. } => {
                ComparisonLiteral::for_cast(target_dtype, value)
            }
            _ => None,
        }
    }

    pub(super) fn eval_comparison_literal(
        &self,
        peer: &Self,
    ) -> super::EvalResult<Option<ScalarValue>> {
        self.comparison_literal(peer)
            .map(ComparisonLiteral::resolve)
            .transpose()
            .map_err(|reason| EvalFailure::invalid("comparison", reason))
    }
}
