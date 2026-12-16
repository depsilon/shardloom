//! Select from already completed window values. The frame evaluator sees
//! the entire original population and owns every observation and error.

use super::{DType, NativeExecutionContext, Result, Values, Window};
use crate::local_primitives::native_relational_keys::compare_float_keys;
use crate::local_primitives::{
    native_relational_batch::failed,
    native_relational_order::{CompletedKey, OrderColumn, Ordinals},
    native_relational_window::Spec,
};
use std::cmp::Ordering;
use vortex::array::dtype::PType;

impl Spec {
    fn carried_key(&self, slot: usize) -> Option<usize> {
        let name = self.columns.get(slot)?;
        self.keys[..self.ordering_keys]
            .iter()
            .position(|key| key == name)
    }

    /// Require the same integer column already validated as a partition
    /// or ordering key, even for fields absent from the final comparison.
    pub(in crate::local_primitives) fn admits_window_prefix(&self) -> bool {
        self.columns.iter().enumerate().all(|(slot, _)| {
            matches!(&self.fields[slot].1, DType::Primitive(ptype, _) if ptype.is_int())
                && self.carried_key(slot).is_some()
        }) && self.fields[self.columns.len()..].iter().all(|(_, dtype)| {
            matches!(
                dtype,
                DType::Primitive(PType::U64 | PType::I64 | PType::F64, _)
            )
        })
    }
}

impl Window<'_> {
    pub(in crate::local_primitives::native_relational_window) fn select_output(
        &self,
        values: &[Values],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Ordinals<'static>>> {
        let Some(prefix) = self
            .spec
            .prefix
            .as_ref()
            .filter(|bound| bound.bounded(self.table.rows()))
        else {
            return Ok(None);
        };
        let width = self.spec.columns.len();
        for (value, (_, dtype)) in values.iter().zip(&self.spec.fields[width..]) {
            if !value.can_publish_all(dtype, context)? {
                return Ok(None);
            }
        }
        prefix.select(
            &self.table,
            context,
            |slot| {
                if slot < width {
                    self.spec
                        .carried_key(slot)
                        .map(CompletedKey::Input)
                        .ok_or_else(|| failed("window order lost its carried key"))
                } else {
                    Ok(CompletedKey::Value(&values[slot - width]))
                }
            },
            |value, column, left, right| value.ordered(column, left, right),
        )
    }
}

fn every<T>(
    values: &[T],
    context: &NativeExecutionContext<'_>,
    valid: impl Fn(&T) -> bool,
) -> Result<bool> {
    for block in values.chunks(1024) {
        context.check_cancelled()?;
        if !block.iter().all(&valid) {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Values {
    /// Losing rows still owe their output conversions. Unproved domains,
    /// including nonfinite results under a permissive policy, retain the
    /// normal batch traversal and its first diagnostic.
    fn can_publish_all(&self, dtype: &DType, context: &NativeExecutionContext<'_>) -> Result<bool> {
        match (self, dtype) {
            (Self::Count(_), DType::Primitive(PType::U64, _)) => Ok(true),
            (Self::Integer(values), DType::Primitive(PType::I64, _)) => {
                every(&values.values, context, |&v| i64::try_from(v).is_ok())
            }
            (Self::Fraction(values), DType::Primitive(PType::F64, _)) => {
                every(&values.values, context, |v| v.is_finite())
            }
            (Self::NullableFraction(values), DType::Primitive(PType::F64, _))
                if dtype.is_nullable() =>
            {
                // Absent values are initialized and reset to zero.
                every(&values.values.values, context, |v| v.is_finite())
            }
            _ => Ok(false),
        }
    }

    fn ordered(&self, column: &OrderColumn, left: usize, right: usize) -> Result<Ordering> {
        match self {
            Self::Integer(values) | Self::Count(values) => column.compare(
                Some(values.values[left]),
                Some(values.values[right]),
                |a, b| a.cmp(&b),
            ),
            Self::Fraction(values) => column.compare(
                Some(values.values[left]),
                Some(values.values[right]),
                compare_float_keys,
            ),
            Self::NullableFraction(values) => {
                column.compare(values.get(left), values.get(right), compare_float_keys)
            }
            _ => Err(failed("window order lost its validated result domain")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::dtype::Nullability;

    #[test]
    fn window_prefix_checks_losing_conversions_and_signed_zero_before_selection() {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let token = CancellationToken::default();
        session
            .with_native_execution_context(&token, |context| {
                let integer = DType::Primitive(PType::I64, Nullability::NonNullable);
                let float = DType::Primitive(PType::F64, Nullability::Nullable);
                let mut ranks = super::super::filled(2053, 1_u64, context.memory())?;
                ranks.values[2052] = u64::MAX;
                let ranks = Values::Integer(ranks);
                assert!(!ranks.can_publish_all(&integer, context)?);
                let mut scores = super::super::Nullable::<f64>::new(2053, context.memory())?;
                scores.set(0, Some(-0.0));
                scores.set(1, Some(0.0));
                scores.set(2052, Some(f64::INFINITY));
                let mut scores = Values::NullableFraction(scores);
                assert!(!scores.can_publish_all(&float, context)?);
                assert!(!scores.can_publish_all(&integer, context)?);
                scores.set_frame(2052, super::super::frame::Value::Float(None))?;
                assert!(scores.can_publish_all(&float, context)?);
                let key = OrderColumn {
                    slot: 0,
                    descending: true,
                    nulls: Some(crate::relational_query::VortexRelationalNullOrder::First),
                };
                assert_eq!(scores.ordered(&key, 0, 1)?, Ordering::Equal);
                assert_eq!(scores.ordered(&key, 2052, 0)?, Ordering::Less);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}
