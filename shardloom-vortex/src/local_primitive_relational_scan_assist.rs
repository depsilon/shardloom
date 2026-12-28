// SPDX-License-Identifier: Apache-2.0
//! A reader owns its cursor through EOF. The operator owns one result
//! per range, even when several workers process its batches.
use super::{
    NativeExecutionContext, Operator, PreparedVortexRelational, Read, Reader, Result, Schedule,
    WorkUnit, WorkerScan, columnar, failed, ranges,
};
use crate::{
    local_primitives::native_capacity::{ReservedVec, bytes},
    universal_format_io::demanded::OwnedSourceBatch,
};
use shardloom_exec::live_memory::MemoryLease;

type Portion = ReservedVec<OwnedSourceBatch>;

/// Move the same table, heap and allocation owners between workers.
/// Keep the header off the channel stack and account for it until returned.
struct Partial<S> {
    state: S,
    read: Read,
    _credit: MemoryLease,
}

impl<S> Partial<S> {
    fn start(
        ctx: &NativeExecutionContext<'_>,
        begin: impl FnOnce() -> Result<S>,
    ) -> Result<Box<Self>> {
        let credit = ctx.memory().reserve(bytes::<Self>(1)?)?;
        Ok(Box::new(Self {
            state: begin()?,
            read: Read::default(),
            _credit: credit,
        }))
    }

    fn observe(&mut self, read: Read) -> Result<()> {
        self.read.counts.merge(read.counts)?;
        let next = read
            .input
            .ok_or_else(|| failed("range observations are absent"))?;
        if let Some(first) = &mut self.read.input {
            first.append_reduction(&next)
        } else {
            self.read.input = Some(next);
            Ok(())
        }
    }
}

/// Send the final portion before reporting a later decoder failure.
/// Each handle replaces one of the batches priced at admission.
fn portions<R>(
    ctx: &NativeExecutionContext<'_>,
    read: impl FnOnce(&mut dyn FnMut(OwnedSourceBatch) -> Result<()>) -> Result<R>,
    send: &mut dyn FnMut(Portion) -> Result<()>,
) -> Result<R> {
    let depth = usize::try_from(ranges::ORDERED_BATCHES_PER_READER).expect("batch depth fits");
    let mut portion = Portion::with_capacity(ctx.memory(), depth)?;
    let result = read(&mut |batch| {
        portion.push(batch)?;
        if portion.values.len() == depth {
            let full =
                std::mem::replace(&mut portion, Portion::with_capacity(ctx.memory(), depth)?);
            send(full)?;
        }
        Ok(())
    });
    if !portion.values.is_empty() {
        send(portion)?;
    }
    result
}

impl WorkerScan {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn run_assisted<B: Send + 'static, O: Operator<B>>(
        self,
        input: columnar::OperatorInput,
        ranges: ranges::Admission,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        operator: O,
        accept: &mut impl FnMut((Read, O::State)) -> Result<()>,
    ) -> Result<u64> {
        let Schedule::Assist { ownership, .. } = ranges.schedule else {
            return Err(failed("assisted reduction missing its grant"));
        };
        let exchange = ranges::assist::Exchange::new(context, ranges.workers)?;
        let reader = Reader::Batch(input);
        let mut helpers = 0;
        ranges.run::<(), _, _>(
            &prepared.session,
            context,
            move |range, ctx, _| {
                let reduce = |prior: Option<Box<Partial<O::State>>>, batches: Portion| {
                    let mut partial = match prior {
                        Some(current) => current,
                        None => Partial::start(ctx, || operator.begin(ctx))?,
                    };
                    let unit = WorkUnit {
                        range: 0..1,
                        batch: Some(columnar::Payload::Portion(batches)),
                    };
                    let read = self.read(&reader, unit, ctx, &mut |array| {
                        operator.consume(&mut partial.state, array, ctx, batch_rows, &mut |_| {
                            Err(failed("assisted reduction emitted output"))
                        })
                    })?;
                    partial.observe(read)?;
                    Ok(partial)
                };
                if range.is_empty() {
                    return Ok((None, exchange.help(reduce)?));
                }
                let Reader::Batch(cursor) = &reader else {
                    return Err(failed("assisted reduction lost its input cursor"));
                };
                let (mut report, partial) = exchange.reader().run(
                    ownership,
                    |send| portions(ctx, |deliver| cursor.read_range(range, ctx, deliver), send),
                    reduce,
                    |left, right| {
                        left.observe(right.read)?;
                        operator.combine(&mut left.state, right.state, ctx, batch_rows)
                    },
                )?;
                let (mut read, state) = if let Some(mut partial) = partial {
                    let stats = partial
                        .read
                        .input
                        .take()
                        .ok_or_else(|| failed("range observations are absent"))?;
                    report.append_reduction(&stats)?;
                    (partial.read, partial.state)
                } else {
                    (Read::default(), operator.begin(ctx)?)
                };
                read.input = Some(Box::new(report));
                // A moving state remains open across transfers. No worker
                // can seal the group order or prune an unfinished table.
                let sealed = operator.seal(state, ctx, batch_rows)?;
                exchange.help(reduce)?;
                Ok((Some((read, sealed)), false))
            },
            None,
            |(result, helped)| {
                helpers += u64::from(helped);
                if let Some(partial) = result {
                    accept(partial)?;
                }
                Ok(())
            },
        )?;
        Ok(helpers)
    }
}
