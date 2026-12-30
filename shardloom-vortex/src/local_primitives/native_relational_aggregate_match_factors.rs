//! One page, one sealed index, one already-bound scalar expression.
//! Learn a bucket only from its first successful ordered traversal.
//! Unmatched entries are never evaluated or carried to another page.

use super::{Expression, IntegerTotal, Join, NativeExecutionContext, Operand, Result, failed};
use crate::local_primitives::{
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_relational_index::RowIndex,
    native_relational_matches::Calculation,
};
use shardloom_core::BinaryOp;

#[derive(Clone, Copy, Default)]
struct Bucket {
    rows: u64,
    values: IntegerTotal,
    max_abs: u64,
}

enum Input<'a> {
    Probe(&'a Operand<'a>),
    Build(&'a Operand<'a>),
    Product {
        probe: &'a Operand<'a>,
        build: &'a Operand<'a>,
        operation: &'a Calculation,
    },
}

pub(super) struct Factors<'a> {
    input: Input<'a>,
    slots: ReservedVec<Bucket>,
    build_rows: usize,
    #[cfg(all(test, debug_assertions))]
    pub(super) reused: u64,
}

fn bucket_storage(
    entries: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ReservedVec<Bucket>>> {
    context.check_cancelled()?;
    if !has_headroom(context.memory(), bytes::<Bucket>(entries)?) {
        return Ok(None);
    }
    let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), entries)? else {
        return Ok(None);
    };
    slots.values.resize(entries, Bucket::default());
    Ok(Some(slots))
}

impl<'a> Factors<'a> {
    pub(super) fn bind(
        join: &Join<'_>,
        probes: usize,
        expression: &'a Expression<'a>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let Some(entries) = join.duplicate_entries() else {
            return Ok(None);
        };
        // Require four potential probes per slot. A failed grant
        // leaves the ordinary pair visitor and its reservation unchanged.
        if probes < 512 || entries == 0 || entries > probes / 4 {
            return Ok(None);
        }
        let first = &expression.first;
        let input = match &expression.binary {
            None if first.origin.source == 0 => Input::Probe(&first.values),
            None => Input::Build(&first.values),
            Some((operation, right))
                if operation.op == BinaryOp::Multiply
                    && first.origin.source != right.origin.source =>
            {
                let (probe, build) = if first.origin.source == 0 {
                    (first, right)
                } else {
                    (right, first)
                };
                Input::Product {
                    probe: &probe.values,
                    build: &build.values,
                    operation,
                }
            }
            _ => return Ok(None),
        };
        let Some(slots) = bucket_storage(entries, context)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            input,
            slots,
            build_rows: join.right_table().rows(),
            #[cfg(all(test, debug_assertions))]
            reused: 0,
        }))
    }

    #[inline]
    pub(super) fn apply(
        &mut self,
        row: usize,
        index: &RowIndex,
        entry: usize,
        context: &NativeExecutionContext<'_>,
        total: &mut IntegerTotal,
    ) -> Result<u64> {
        let slot = self
            .slots
            .values
            .get_mut(entry)
            .ok_or_else(|| failed("join entry exceeds its sealed domain"))?;
        let probe = match self.input {
            Input::Probe(values) | Input::Product { probe: values, .. } => values.value(row)?,
            Input::Build(_) => None,
        };
        if slot.rows != 0 && slot.accumulate(&self.input, probe, total) {
            #[cfg(all(test, debug_assertions))]
            {
                self.reused += slot.rows;
            }
            return Ok(slot.rows);
        }

        // A wide bound can be inconclusive, e.g. MIN * 1. Run the
        // original checked multiplication in build order in this case.
        let mut bucket = Bucket::default();
        for build in index.rows(entry)? {
            if bucket.rows.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if build >= self.build_rows {
                return Err(failed("match source ordinal exceeds its native column"));
            }
            let value = match &self.input {
                Input::Probe(_) => probe,
                Input::Build(values) => bucket.observe(values.value(build)?),
                Input::Product {
                    build: values,
                    operation,
                    ..
                } => {
                    let factor = bucket.observe(values.value(build)?);
                    operation.value(probe, factor)?
                }
            };
            if let Some(value) = value {
                total.push(value);
            }
            bucket.rows += 1;
        }
        *slot = bucket;
        Ok(bucket.rows)
    }
}

impl Bucket {
    #[inline]
    fn observe(&mut self, value: Option<i64>) -> Option<i64> {
        if let Some(n) = value {
            self.values.push(n);
            self.max_abs = self.max_abs.max(n.unsigned_abs());
        }
        value
    }

    #[inline]
    fn accumulate(&self, input: &Input<'_>, probe: Option<i64>, total: &mut IntegerTotal) -> bool {
        match input {
            Input::Build(_) => total.add_scaled(self.values, 1),
            Input::Probe(_) => {
                if let Some(n) = probe {
                    total.repeat(n, self.rows);
                }
            }
            Input::Product { operation, .. } => {
                // Prove every product, even when positive and negative
                // factors cancel in the sum. Never infer safety from it.
                let Some(n) = probe else {
                    return operation.dtype.is_nullable();
                };
                if u128::from(n.unsigned_abs()) * u128::from(self.max_abs) > i64::MAX as u128 {
                    return false;
                }
                total.add_scaled(self.values, n);
            }
        }
        true
    }
}

#[test]
fn bucket_slots_are_optional_and_release_on_cancellation() {
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let memory = ctx.memory();
        let before = memory.snapshot();
        let retained = memory.reserve(before.limit_bytes - before.reserved_bytes - 512)?;
        assert!(bucket_storage(1024, ctx)?.is_none());
        drop(retained);
        let slots = bucket_storage(1024, ctx)?.unwrap();
        assert_eq!(slots.values.len(), 1024);
        assert_eq!(
            memory.snapshot().reserved_bytes - before.reserved_bytes,
            bytes::<Bucket>(1024)?
        );
        token.cancel();
        let result = bucket_storage(1024, ctx);
        drop(slots);
        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
        result.map(|_| ())
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
