//! Directly ordered ROWS frames. Each admitted worker owns complete
//! partition identities, including their history across source pages.
//! No row order is published until all pages have passed the order proof.
use super::{
    Aggregate, Arc, Group, KeyColumn, NativeExecutionContext, ReservedVec, Result, Window, Writer,
    failed, frame, native_relational_order::OrderedSubsequences, workers,
};
use crate::{
    local_primitives::{
        native_capacity::has_headroom, native_float_total::Total, prepared_relational::ranges,
    },
    relational_query::{
        VortexRelationalFrameExclusion as Exclusion, VortexRelationalFrameUnit as Unit,
    },
};
use std::ops::Range;

// Both lookups and history are bounded independently of input length.
const MAX_KEYS: usize = 128;
const MAX_HISTORY: usize = 64;

struct Rolling {
    key: usize,
    measure: usize,
    width: usize,
    first: i64,
    span: usize,
    average: bool,
}

#[derive(Clone, Default)]
struct Cursor {
    total: Total,
    next: usize,
}

impl Rolling {
    fn prove(
        window: &Window<'_>,
        group: &Group,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let ([key], [order], [0]) = (&group.partition[..], &group.order[..], &group.functions[..])
        else {
            return Ok(None);
        };
        let [
            Some(frame::Spec {
                function: frame::Function::Aggregate(function @ (Aggregate::Sum | Aggregate::Avg)),
                key: Some(measure),
                secondary_key: None,
                filter_key: None,
                decimal: None,
                frame:
                    frame::Frame {
                        unit: Unit::Rows,
                        start: frame::Bound::Preceding(frame::Offset::Count(preceding)),
                        end: frame::Bound::CurrentRow,
                        exclusion: Exclusion::NoOthers,
                        ..
                    },
                ..
            }),
        ] = window.spec.frames.as_slice()
        else {
            return Ok(None);
        };
        if *preceding >= MAX_HISTORY {
            return Ok(None);
        }
        let Some(order) =
            OrderedSubsequences::prove(&window.table, order.key, order.descending, context)?
        else {
            return Ok(None);
        };
        if order.reversed() {
            return Ok(None);
        }
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        for (_, batch) in window.table.batches() {
            context.check_cancelled()?;
            let (Some(KeyColumn::Numeric(keys)), Some(KeyColumn::Numeric(values))) =
                (batch.key_column(*key), batch.key_column(*measure))
            else {
                return Ok(None);
            };
            if keys.i64_values().is_none()
                || values.i64_values_with_validity().is_none()
                || keys.len() != batch.array.len()
                || values.len() != keys.len()
            {
                return Ok(None);
            }
            let Some((start, length)) =
                keys.bounded_integer_range(MAX_KEYS, context.cancellation())?
            else {
                return Ok(None);
            };
            if length == 0 {
                continue;
            }
            let start = i64::try_from(start).map_err(super::vortex_error)?;
            let end = start
                .checked_add_unsigned((length - 1) as u64)
                .ok_or_else(|| failed("window key range overflow"))?;
            lo = lo.min(start);
            hi = hi.max(end);
            if hi.abs_diff(lo) >= MAX_KEYS as u64 {
                return Ok(None);
            }
        }
        if hi <= lo {
            return Ok(None);
        }
        let span = usize::try_from(hi.abs_diff(lo)).map_err(super::vortex_error)? + 1;
        Ok(Some(Self {
            key: *key,
            measure: *measure,
            width: *preceding + 1,
            first: lo,
            span,
            average: *function == Aggregate::Avg,
        }))
    }

    fn workspace(&self) -> u64 {
        (self.span * (size_of::<Cursor>() + self.width * size_of::<Option<i64>>())) as u64
    }

    /// A worker visits the partition key of every row but only reads and
    /// accumulates values belonging to its assigned keys. Ranges never
    /// share cursors. Exact integer totals have no evaluation-order effect.
    fn visit(
        &self,
        window: &Window<'_>,
        owned: Range<usize>,
        writer: &mut Writer<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<usize> {
        let mut cursors = ReservedVec::with_capacity(context.memory(), owned.len())?;
        cursors.values.resize_with(owned.len(), Cursor::default);
        let slots = self.width * owned.len();
        let mut history = ReservedVec::with_capacity(context.memory(), slots)?;
        history.values.resize(slots, None::<i64>);
        let mut written = 0;
        for (start, batch) in window.table.batches() {
            context.check_cancelled()?;
            let (Some(KeyColumn::Numeric(keys)), Some(KeyColumn::Numeric(values))) =
                (batch.key_column(self.key), batch.key_column(self.measure))
            else {
                return Err(failed("window frame lost its proved input owners"));
            };
            let groups = keys
                .i64_values()
                .ok_or_else(|| failed("window partition domain changed"))?;
            let (numbers, valid) = values
                .i64_values_with_validity()
                .ok_or_else(|| failed("window measure domain changed"))?;
            for (row, &key) in groups.iter().enumerate() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let group =
                    usize::try_from(key.abs_diff(self.first)).map_err(super::vortex_error)?;
                if !owned.contains(&group) {
                    continue;
                }
                let local = group - owned.start;
                let cursor = &mut cursors.values[local];
                let slot = &mut history.values[local * self.width + cursor.next];
                if let Some(old) = *slot {
                    cursor.total.observe_integer(i128::from(old), false)?;
                }
                *slot = valid.value(row).then(|| numbers[row]);
                if let Some(new) = *slot {
                    cursor.total.observe_integer(i128::from(new), true)?;
                }
                cursor.next += 1;
                if cursor.next == self.width {
                    cursor.next = 0;
                }
                let result = frame::Value::Float(cursor.total.finish(self.average)?);
                writer.set_frame(0, start + row, result)?;
                written += 1;
            }
        }
        context.check_cancelled()?;
        Ok(written)
    }
}

pub(super) fn try_evaluate(
    window: &Window<'_>,
    group: &Group,
    writer: &mut Writer<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let rows = window.table.rows();
    let Some(limit) = writer.range_limit() else {
        return Ok(false);
    };
    // Each range reads keys to decide ownership. Keep this bounded to
    // two visits and leave larger grants with the standard scatter.
    if context.cpu_lanes() > 2 || (rows as u64) < ranges::MIN_PARALLEL_ROWS {
        return Ok(false);
    }
    let Some(rolling) = Rolling::prove(window, group, context)? else {
        return Ok(false);
    };
    let Some(prefix) = &window.spec.prefix else {
        return Ok(false);
    };
    // Charge ordinary writer and cursor capacity per worker. Decline
    // without publishing if even a single ordered pass cannot fit.
    let workspace =
        workers::workspace(limit, prefix.order.values.len()).saturating_add(rolling.workspace());
    let lanes = context.cpu_lanes().min(rolling.span);
    if !has_headroom(context.memory(), workspace.saturating_mul(lanes as u64)) {
        return Ok(false);
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|c| {
        c.window_rolling_source_rows += rows as u64;
        c.window_rolling_history_slots += (rolling.width * rolling.span) as u64;
    });
    if let Some(grant) = window.grant.as_ref()
        && context.cpu_lanes() > 1
        && let Some(admission) = ranges::admit(
            grant.session,
            rows as u64,
            rolling.span,
            workspace,
            1,
            context,
        )?
    {
        let workers = admission.workers as u64;
        let spec = Arc::clone(grant.spec);
        let table = Arc::clone(&window.table);
        admission.run::<(), _, _>(
            grant.session,
            context,
            move |range, context, _| {
                let window = Window {
                    spec: &spec,
                    table: Arc::clone(&table),
                    grant: None,
                };
                let mut local = Writer::worker(&window, context)?;
                let written = rolling.visit(&window, range, &mut local, context)?;
                local.partial(written)
            },
            None,
            |partial| writer.merge(partial, context),
        )?;
        grant
            .operator_workers
            .set(grant.operator_workers.get().max(workers));
    } else {
        rolling.visit(window, 0..rolling.span, writer, context)?;
    }
    Ok(true)
}
