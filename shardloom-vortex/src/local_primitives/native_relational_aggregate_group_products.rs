//! A sealed inner chain can make all group keys and a multiplier functions
//! of a single physical dimension row. Keep private, exact subtotals until
//! the range seals. Each original checked product must still be legal.

use super::{
    Aggregate, DType, Function, IntegerTotal, NativeExecutionContext, PType, ReservedVec, Result,
    State, failed,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_relational_matches::{BoundKeys, Calculation, MeasureInput, Measures, Operand},
    native_relational_rows::Rows,
};
use shardloom_core::BinaryOp;
use shardloom_exec::live_memory::MemoryLease;
use std::sync::Arc;

/// Each execution owns a different binding, even for a rebind with
/// identical names, cardinalities, offsets or physical source contents.
pub(in crate::local_primitives) struct ProductDomain {
    extent: usize,
    fact_first: bool,
    _credit: MemoryLease,
}

impl ProductDomain {
    pub(in crate::local_primitives) fn bind(
        measures: &Measures,
        extent: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Arc<Self>>> {
        let [calc] = measures.calculations.values.as_slice() else {
            return Ok(None);
        };
        if calc.op != BinaryOp::Multiply
            || !matches!(calc.dtype, DType::Primitive(PType::I64, _))
            || !matches!((calc.left.source, calc.right.source), (0, 1) | (1, 0))
            || extent == 0
            || !measures.slots.values.contains(&MeasureInput::Calculated(0))
            || measures
                .slots
                .values
                .iter()
                .any(|slot| matches!(slot, MeasureInput::Column(_)))
        {
            return Ok(None);
        }
        let cost = bytes::<Self>(1)? + bytes::<usize>(2)?;
        if !has_headroom(context.memory(), cost) {
            return Ok(None);
        }
        let Some(credit) = context.memory().try_reserve(cost)? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            extent,
            fact_first: calc.left.source == 0,
            _credit: credit,
        })))
    }
}

#[derive(Default)]
pub(super) struct Pending {
    visits: usize,
    partial: Option<Box<Partial>>,
}

#[derive(Default)]
struct Slot {
    values: IntegerTotal,
    rows: u64,
    weight: Option<i64>,
    // First a row in the current page, then its permanent local group.
    coordinate: usize,
}

struct Partial {
    domain: Arc<ProductDomain>,
    slots: ReservedVec<Slot>,
    touched: ReservedVec<usize>,
    _credit: MemoryLease,
}

impl Partial {
    fn admit(
        domain: &Arc<ProductDomain>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Box<Self>>> {
        context.check_cancelled()?;
        let memory = context.memory();
        let count = domain.extent;
        let state = bytes::<Self>(1)?;
        let Some(cost) = bytes::<Slot>(count)?
            .checked_add(bytes::<usize>(count)?)
            .and_then(|bytes| bytes.checked_add(state))
        else {
            return Ok(None);
        };
        if !has_headroom(memory, cost) {
            return Ok(None);
        }
        let Some(credit) = memory.try_reserve(state)? else {
            return Ok(None);
        };
        let Some(mut slots) = ReservedVec::try_with_capacity(memory, count)? else {
            return Ok(None);
        };
        let Some(touched) = ReservedVec::try_with_capacity(memory, count)? else {
            return Ok(None);
        };
        while slots.values.len() < count {
            context.check_cancelled()?;
            let end = (slots.values.len() + 4096).min(count);
            slots.values.resize_with(end, Slot::default);
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|c| {
            c.grouped_product_table_bytes += cost;
        });
        Ok(Some(Box::new(Self {
            domain: Arc::clone(domain),
            slots,
            touched,
            _credit: credit,
        })))
    }

    /// The input has passed the original match and hidden-field validation.
    /// The product of a signed 32-bit and unsigned-magnitude 32-bit value
    /// always fits i64. Check wider pairs with the original operation at
    /// the original position, even when a later contribution cancels them.
    fn update(
        &mut self,
        build: &[usize],
        input: &BoundKeys<'_>,
        calc: &Calculation,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let left = Operand::new(input.measure(calc.left)?, input.len())?;
        let right = Operand::new(input.measure(calc.right)?, input.len())?;
        let (facts, factors) = if self.domain.fact_first {
            (left, right)
        } else {
            (right, left)
        };
        #[cfg(all(test, debug_assertions))]
        let mut checks = 0;
        for (row, &position) in build.iter().enumerate() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let slot = self
                .slots
                .values
                .get_mut(position)
                .ok_or_else(|| failed("match source ordinal exceeds its native column"))?;
            if slot.rows == 0 {
                slot.weight = factors.value(row)?;
                slot.coordinate = row;
                self.touched.values.push(position);
            }
            let value = facts.value(row)?;
            if let (Some(value), Some(weight)) = (value, slot.weight) {
                if i32::try_from(weight).is_err() || value.unsigned_abs() > u64::from(u32::MAX) {
                    calc.value(Some(value), Some(weight))?;
                    #[cfg(all(test, debug_assertions))]
                    {
                        checks += 1;
                    }
                }
                slot.values.push(value);
            } else if !calc.dtype.is_nullable() {
                return Err(failed("null in a nonnullable output column"));
            }
            slot.rows = slot
                .rows
                .checked_add(1)
                .ok_or_else(|| failed("aggregate count overflow"))?;
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|c| {
            c.grouped_product_updates += build.len() as u64;
            c.grouped_product_checks += checks;
        });
        Ok(())
    }
}

impl Aggregate<'_> {
    fn admits_group_products(&self, measures: &Measures) -> bool {
        self.groups.is_some()
            && self.key_bound.is_none()
            && self.spec.admits_matches()
            && self
                .spec
                .measures
                .iter()
                .zip(&measures.slots.values)
                .all(|(measure, slot)| match (measure.function, slot) {
                    (Function::Count, MeasureInput::All | MeasureInput::Calculated(0)) => true,
                    (Function::Sum | Function::Avg, MeasureInput::Calculated(0)) => {
                        measure.input_ptype == Some(PType::I64)
                    }
                    _ => false,
                })
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::local_primitives) fn try_group_products(
        &mut self,
        domain: &Arc<ProductDomain>,
        build: &[usize],
        input: &BoundKeys<'_>,
        measures: &Measures,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<bool> {
        context.check_cancelled()?;
        if build.len() != input.len() || measures.slots.values.len() != self.spec.measures.len() {
            return Err(failed("grouped match product binding changed"));
        }
        if self
            .products
            .partial
            .as_ref()
            .is_some_and(|p| !Arc::ptr_eq(&p.domain, domain))
        {
            self.complete_products(context)?;
        }
        if self.products.partial.is_none() {
            // At twice the full domain, at least half of the observed
            // visits repeat. Short or near-unique inputs keep the ordinary
            // reducer. Nothing inspects a future page or adds a scan.
            self.products.visits = self.products.visits.saturating_add(build.len());
            if self.products.visits < domain.extent.saturating_mul(2).max(512)
                || !self.admits_group_products(measures)
            {
                return Ok(false);
            }
            self.products.partial = Partial::admit(domain, context)?;
        }
        let Some(partial) = &mut self.products.partial else {
            return Ok(false);
        };
        let seen = partial.touched.values.len();
        partial.update(build, input, &measures.calculations.values[0], context)?;
        let added = &partial.touched.values[seen..];
        if !added.is_empty() {
            // Resolve each new representative through ordinary exact
            // equality *after* the entire expression page has succeeded.
            let groups = self
                .groups
                .as_mut()
                .ok_or_else(|| failed("missing product group state"))?;
            groups.resolve_first_rows(input, added.len(), context, batch_rows, |resolve| {
                for (i, &index) in added.iter().enumerate() {
                    if i.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    let slot = &mut partial.slots.values[index];
                    slot.coordinate = resolve(slot.coordinate)?;
                }
                Ok(())
            })?;
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|c| {
                c.grouped_product_keys += added.len() as u64;
            });
            self.prepare_compact_dtype(dtype, context)?;
            self.reserve_states_dtype(dtype, context)?;
        }
        Ok(true)
    }

    /// Finish before any range merge, ordered prefix, ordinary input or
    /// serial tail. No build row number crosses a worker or binding boundary.
    pub(in crate::local_primitives) fn complete_products(
        &mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let Some(partial) = self.products.partial.take() else {
            return Ok(());
        };
        self.products.visits = 0;
        let spec = self.spec.clone();
        for (i, &position) in partial.touched.values.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let slot = &partial.slots.values[position];
            // Every contributing product fits i64 and the slot count is
            // bounded by u64. Thus even the complete product sum fits i128.
            let mut product = IntegerTotal::default();
            if let Some(weight) = slot.weight {
                product.add_scaled(slot.values, weight);
            }
            for (index, measure) in spec.measures.iter().enumerate() {
                if self.is_canonical_follower(index) {
                    continue;
                }
                let mut state = State::default();
                if measure.column.is_none() {
                    state.count = slot.rows;
                } else {
                    state.apply_match_total(measure.function, product)?;
                }
                self.merge_group_state(index, measure, slot.coordinate, &state, context)?;
            }
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|c| {
            c.grouped_product_contributions += partial.touched.values.len() as u64;
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;

    #[test]
    fn grouped_products_decline_before_optional_credit_and_release_on_cancellation() {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let token = CancellationToken::default();
        let result = session.with_native_execution_context(&token, |ctx| {
            let memory = ctx.memory();
            let basis = memory.snapshot();
            let domain = Arc::new(ProductDomain {
                extent: 1024,
                fact_first: true,
                _credit: memory.reserve(bytes::<ProductDomain>(1)? + bytes::<usize>(2)?)?,
            });
            let before = memory.snapshot();
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - 4096)?;
            let tight = memory.snapshot();
            assert!(Partial::admit(&domain, ctx)?.is_none());
            assert_eq!(memory.snapshot().reserved_bytes, tight.reserved_bytes);
            drop(pressure);
            let table = Partial::admit(&domain, ctx)?.unwrap();
            let expected = bytes::<Partial>(1)?
                + bytes::<Slot>(domain.extent)?
                + bytes::<usize>(domain.extent)?;
            assert_eq!(
                memory.snapshot().reserved_bytes - before.reserved_bytes,
                expected
            );
            token.cancel();
            let cancelled = Partial::admit(&domain, ctx);
            drop(table);
            drop(domain);
            assert_eq!(memory.snapshot().reserved_bytes, basis.reserved_bytes);
            cancelled.map(drop)
        });
        assert!(matches!(
            result,
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}
