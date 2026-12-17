//! Select from already completed window values. The frame evaluator sees
//! the entire original population and owns every observation and error.

use super::{DType, NativeExecutionContext, Result, Values, Window, frame};
use crate::local_primitives::native_relational_keys::compare_float_keys;
use crate::local_primitives::{
    native_relational_batch::failed,
    native_relational_order::{CompletedKey, OrderColumn, Ordinals},
    native_relational_window::Spec,
};
use std::cmp::Ordering;
use vortex::array::dtype::PType;

impl Spec {
    pub(super) fn completed_key<T>(
        &self,
        slot: usize,
        value: impl FnOnce(usize) -> T,
    ) -> Result<CompletedKey<T>> {
        if let Some(index) = slot.checked_sub(self.columns.len()) {
            if index >= self.functions.len() {
                return Err(failed("window order lost its result column"));
            }
            Ok(CompletedKey::Value(value(index)))
        } else {
            self.carried_key(slot)
                .map(CompletedKey::Input)
                .ok_or_else(|| failed("window order lost its carried key"))
        }
    }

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
            context.check_cancelled()?;
            if !value.can_publish_all(dtype) {
                return Ok(None);
            }
        }
        prefix.select(
            &self.table,
            context,
            |slot| self.spec.completed_key(slot, |index| &values[index]),
            |value, column, left, right| value.ordered(column, left, right),
        )
    }
}

impl Values {
    /// A losing row still owes the same conversion as a winner. Use
    /// the proof collected at the sole numeric write boundary. Unproved
    /// results keep the normal traversal and its first diagnostic.
    pub(super) fn can_publish_all(&self, dtype: &DType) -> bool {
        match (self, dtype) {
            (Self::Count(_), DType::Primitive(PType::U64, _))
            | (Self::Integer { outside_i64: 0, .. }, DType::Primitive(PType::I64, _))
            | (Self::Fraction { nonfinite: 0, .. }, DType::Primitive(PType::F64, _)) => true,
            (Self::NullableFraction { nonfinite: 0, .. }, DType::Primitive(PType::F64, _)) => {
                dtype.is_nullable()
            }
            _ => false,
        }
    }

    // The leading result key can only reject a strict loser. A tie may
    // still win on a carried key or on the original source ordinal.
    pub(super) fn rejects(
        &self,
        column: &OrderColumn,
        candidate: &frame::Value,
        worst: usize,
    ) -> Result<bool> {
        let order = match (self, candidate) {
            (Self::Integer { values, .. }, frame::Value::Integer(n))
            | (Self::Count(values), frame::Value::Count(n)) => {
                column.compare(Some(*n), Some(values.values[worst]), |a, b| a.cmp(&b))?
            }
            (Self::Fraction { values, .. }, frame::Value::Float(Some(n))) => {
                column.compare(Some(*n), Some(values.values[worst]), compare_float_keys)?
            }
            (Self::NullableFraction { values, .. }, frame::Value::Float(n)) => {
                column.compare(*n, values.get(worst), compare_float_keys)?
            }
            // Leave domain checks and all other conversions to set_frame.
            _ => return Ok(false),
        };
        Ok(order.is_gt())
    }

    pub(super) fn ordered(
        &self,
        column: &OrderColumn,
        left: usize,
        right: usize,
    ) -> Result<Ordering> {
        match self {
            Self::Integer { values, .. } | Self::Count(values) => column.compare(
                Some(values.values[left]),
                Some(values.values[right]),
                |a, b| a.cmp(&b),
            ),
            Self::Fraction { values, .. } => column.compare(
                Some(values.values[left]),
                Some(values.values[right]),
                compare_float_keys,
            ),
            Self::NullableFraction { values, .. } => {
                column.compare(values.get(left), values.get(right), compare_float_keys)
            }
            _ => Err(failed("window order lost its validated result domain")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::{Function, frame::Value};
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
                let mut ranks = Values::new(&Function::RowNumber, None, 2053, context.memory())?;
                ranks.set_frame(2052, Value::Integer(u64::MAX))?;
                assert!(!ranks.can_publish_all(&integer));
                ranks.set_frame(2052, Value::Integer(i64::MAX as u64))?;
                assert!(ranks.can_publish_all(&integer));
                let mut scores = Values::NullableFraction {
                    values: super::super::Nullable::<f64>::new(2053, context.memory())?,
                    nonfinite: 0,
                };
                scores.set_frame(0, Value::Float(Some(-0.0)))?;
                scores.set_frame(1, Value::Float(Some(0.0)))?;
                scores.set_frame(2052, Value::Float(Some(f64::INFINITY)))?;
                assert!(!scores.can_publish_all(&float));
                assert!(!scores.can_publish_all(&integer));
                scores.set_frame(2052, Value::Float(None))?;
                assert!(scores.can_publish_all(&float));
                assert!(
                    !scores
                        .can_publish_all(&DType::Primitive(PType::F64, Nullability::NonNullable))
                );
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

    #[test]
    fn deferred_candidate_matches_stored_order_without_bypassing_domain_checks() {
        use crate::relational_query::VortexRelationalNullOrder::{First, Last};
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut scores = Values::NullableFraction {
                    values: super::super::Nullable::<f64>::new(2, context.memory())?,
                    nonfinite: 0,
                };
                let cases = [
                    None,
                    Some(-0.0),
                    Some(0.0),
                    Some(-3.5),
                    Some(2.5),
                    Some(f64::INFINITY),
                ];
                for descending in [true, false] {
                    for nulls in [Some(First), Some(Last), None] {
                        let key = OrderColumn {
                            slot: 0,
                            descending,
                            nulls,
                        };
                        for current in cases {
                            scores.set_frame(0, Value::Float(current))?;
                            for next in cases {
                                let rejected = scores.rejects(&key, &Value::Float(next), 0)?;
                                scores.set_frame(1, Value::Float(next))?;
                                assert_eq!(rejected, scores.ordered(&key, 1, 0)?.is_gt());
                            }
                        }
                    }
                }
                let key = OrderColumn {
                    slot: 0,
                    descending: false,
                    nulls: None,
                };
                let mut rank = Values::new(&Function::RowNumber, None, 1, context.memory())?;
                assert!(rank.rejects(&key, &Value::Integer(u64::MAX), 0)?);
                assert!(!rank.rejects(&key, &Value::Count(u64::MAX), 0)?);
                assert!(rank.set_frame(0, Value::Count(u64::MAX)).is_err());
                let mut fraction = Values::new(&Function::CumeDist, None, 1, context.memory())?;
                assert!(!fraction.rejects(&key, &Value::Float(None), 0)?);
                assert!(fraction.set_frame(0, Value::Float(None)).is_err());
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }

    #[test]
    fn window_publication_checks_the_final_contents_of_every_numeric_slot() {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let token = CancellationToken::default();
        session
            .with_native_execution_context(&token, |context| {
                let float = DType::Primitive(PType::F64, Nullability::Nullable);
                let mut scores = [
                    Values::new(&Function::CumeDist, None, 4099, context.memory())?,
                    Values::NullableFraction {
                        values: super::super::Nullable::<f64>::new(4099, context.memory())?,
                        nonfinite: 0,
                    },
                ];
                for values in &mut scores {
                    for row in [4098, 0, 2061, 1] {
                        values.set_frame(row, Value::Float(Some(0.25)))?;
                    }
                    assert!(values.can_publish_all(&float));
                    values.set_frame(4098, Value::Float(Some(f64::NEG_INFINITY)))?;
                    values.set_frame(0, Value::Float(Some(f64::NAN)))?;
                    values.set_frame(4098, Value::Float(Some(f64::NAN)))?;
                    values.set_frame(1, Value::Float(Some(f64::MAX)))?;
                    assert!(!values.can_publish_all(&float));
                    values.set_frame(0, Value::Float(Some(-0.0)))?;
                    assert!(!values.can_publish_all(&float));
                    values.set_frame(4098, Value::Float(Some(0.0)))?;
                    assert!(values.can_publish_all(&float));
                }
                let integer = DType::Primitive(PType::I64, Nullability::NonNullable);
                let mut ranks = Values::new(&Function::Rank, None, 4099, context.memory())?;
                for row in [1, 4098, 4098] {
                    ranks.set_frame(row, Value::Integer(u64::MAX))?;
                }
                ranks.set_frame(4098, Value::Integer(42))?;
                assert!(!ranks.can_publish_all(&integer));
                ranks.set_frame(1, Value::Integer(0))?;
                assert!(ranks.can_publish_all(&integer));
                assert!(!ranks.can_publish_all(&float));
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}
