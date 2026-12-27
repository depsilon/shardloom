//! A worker leases a complete interval of the same ordered domain. The
//! order and batches remain immutable until all local heaps are merged.
use super::{
    Aggregate, Arc, Group, KeyColumn, NativeExecutionContext, ReservedVec, Result, Spec, Window,
    Writer, frame,
    native_relational_order::{Ordinals, Rows},
    peers::Domain,
};
use crate::{
    local_primitives::prepared_relational::ranges,
    owned_buffers::optional_headroom,
    relational_query::{
        VortexRelationalFrameExclusion as Exclusion, VortexRelationalFrameUnit as Unit,
    },
    resident_session::ResidentVortexSession,
};
use std::cell::Cell;

pub(super) struct Grant<'a> {
    pub(super) spec: &'a Arc<Spec>,
    pub(super) session: &'a ResidentVortexSession,
    pub(super) operator_workers: &'a Cell<u64>,
}

pub(super) struct Work {
    cuts: ReservedVec<usize>,
    admission: ranges::Admission,
}

pub(super) fn workspace(limit: usize, keys: usize) -> u64 {
    // Allow for value and validity growth, heap, both output maps,
    // bound keys, frame state, one page of history and task credit.
    (size_of::<frame::State>() as u64)
        .saturating_add(64 * 1024)
        .saturating_add((limit as u64).saturating_mul(128))
        .saturating_add((keys as u64).saturating_mul(32))
}

impl Grant<'_> {
    pub(super) fn admit(
        &self,
        window: &Window<'_>,
        group: &Group,
        rows: Rows<'_>,
        values: &Writer<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Work>> {
        if context.cpu_lanes() < 2
            || (rows.len() as u64) < ranges::MIN_PARALLEL_ROWS
            || group.partition.is_empty()
        {
            return Ok(None);
        }
        let Some(limit) = values.range_limit() else {
            return Ok(None);
        };
        let Some(frame::Spec {
            function: frame::Function::Aggregate(Aggregate::Sum | Aggregate::Avg),
            key: Some(measure),
            secondary_key: None,
            filter_key: None,
            decimal: None,
            frame:
                frame::Frame {
                    unit: Unit::Rows,
                    start: frame::Bound::Preceding(frame::Offset::Count(_)),
                    end: frame::Bound::CurrentRow,
                    exclusion: Exclusion::NoOthers,
                    ..
                },
            ..
        }) = &self.spec.frames[0]
        else {
            return Ok(None);
        };
        let Some(prefix) = self.spec.prefix.as_ref() else {
            return Ok(None);
        };
        let workspace = workspace(limit, prefix.order.values.len());
        let lanes = ranges::worker_capacity(
            rows.len(),
            workspace,
            optional_headroom(context.memory()),
            context,
        );
        if lanes < 2 {
            return Ok(None);
        }
        // A measure outside the comparison prefix may still be fallible.
        // Only direct integer storage is known safe at every position.
        for (_, batch) in window.table.batches() {
            context.check_cancelled()?;
            if !matches!(batch.key_column(*measure), Some(KeyColumn::Numeric(owner)) if owner.is_integer())
            {
                return Ok(None);
            }
        }
        let Some(mut cuts) = ReservedVec::try_with_capacity(context.memory(), lanes + 1)? else {
            return Ok(None);
        };
        cuts.values.push(0);
        let mut previous = 0;
        // Start with equal row budgets. A skewed partition can cover more
        // than one target. Skip those targets and never split its frame.
        for i in 1..lanes {
            let boundary = (rows.len() / lanes) * i + (rows.len() % lanes).min(i);
            if boundary <= previous {
                continue;
            }
            let end = window.partition_end(
                group,
                Domain::ValidatedResident,
                rows,
                boundary - 1,
                context,
            )?;
            if end == rows.len() {
                break;
            }
            cuts.values.push(end);
            previous = end;
        }
        cuts.values.push(rows.len());
        let Some(admission) = ranges::admit(
            self.session,
            rows.len() as u64,
            cuts.values.len() - 1,
            workspace,
            1,
            context,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(Work { cuts, admission }))
    }
}

impl Work {
    pub(super) fn run(
        self,
        grant: &Grant<'_>,
        window: &Window<'_>,
        order: Ordinals<'static>,
        values: &mut Writer<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let Self { cuts, admission } = self;
        let workers = admission.workers as u64;
        let spec = Arc::clone(grant.spec);
        let table = Arc::clone(&window.table);
        admission.run::<(), _, _>(
            grant.session,
            context,
            move |range, context, _| {
                let rows = order
                    .rows()
                    .slice(cuts.values[range.start]..cuts.values[range.end]);
                let window = Window {
                    spec: &spec,
                    table: Arc::clone(&table),
                    grant: None,
                };
                let mut writer = Writer::worker(&window, context)?;
                window.evaluate_partitions(
                    &spec.groups[0],
                    Domain::ValidatedResident,
                    rows,
                    &mut writer,
                    context,
                )?;
                writer.partial(rows.len())
            },
            None,
            |partial| values.merge(partial, context),
        )?;
        grant
            .operator_workers
            .set(grant.operator_workers.get().max(workers));
        Ok(())
    }
}
