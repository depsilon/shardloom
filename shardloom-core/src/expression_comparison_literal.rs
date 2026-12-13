// SPDX-License-Identifier: Apache-2.0

//! Literal binding shared by typed requests, SQL and the reference evaluators.

use super::{
    EvalFailure, Expression, ExpressionKind, LogicalDType, ScalarValue, decimal128_dtype_parts,
    decimal128_from_scalar,
};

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
