// SPDX-License-Identifier: Apache-2.0
//! A reader owns its cursor through EOF. The operator owns one result
//! per range, even when several workers process its batches.
use super::{
    NativeExecutionContext, Operator, PreparedVortexRelational, Read, Reader, Result, Schedule,
    WorkUnit, WorkerScan, columnar, failed, ranges,
};
use crate::local_primitives::native_capacity::{ReservedVec, bytes};
use columnar::Payload;
use shardloom_exec::live_memory::MemoryLease;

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

/// Deliver whole batches with their original credits. Never allocate the
/// next portion until the ordered owner has accepted this one. A short tail
/// precedes a later decoder failure, but never follows a failed submission.
pub(super) fn portions<T, R>(
    ctx: &NativeExecutionContext<'_>,
    depth: usize,
    read: impl FnOnce(&mut dyn FnMut(T) -> Result<()>) -> Result<R>,
    send: &mut dyn FnMut(Payload<T>) -> Result<()>,
) -> Result<R> {
    if depth <= 1 {
        return read(&mut |batch| send(Payload::One(batch)));
    }
    let mut pending: Option<ReservedVec<T>> = None;
    let mut accept = |batch| {
        ctx.check_cancelled()?;
        let mut part = if let Some(part) = pending.take() {
            part
        } else if let Some(part) = ReservedVec::try_with_capacity(ctx.memory(), depth)? {
            part
        } else {
            return send(Payload::One(batch));
        };
        part.push(batch)?;
        if part.values.len() == depth {
            send(Payload::Portion(part))
        } else {
            pending = Some(part);
            Ok(())
        }
    };
    let mut status = Ok(());
    let result = read(&mut |batch| {
        if status.is_ok() {
            status = accept(batch);
        }
        status.clone()
    });
    status?;
    if let Some(tail) = pending {
        ctx.check_cancelled()?;
        send(Payload::Portion(tail))?;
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
                let reduce = |prior: Option<Box<Partial<O::State>>>, batches: Payload| {
                    let mut partial = match prior {
                        Some(current) => current,
                        None => Partial::start(ctx, || operator.begin(ctx))?,
                    };
                    let unit = WorkUnit {
                        range: 0..1,
                        batch: Some(batches),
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
                    |send| {
                        portions(
                            ctx,
                            usize::try_from(ranges::ASSIST_BATCHES_PER_LANE)
                                .expect("batch depth fits"),
                            |deliver| cursor.read_range(range, ctx, deliver),
                            send,
                        )
                    },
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

#[cfg(test)]
#[path = "local_primitive_relational_scan_assist_tests.rs"]
mod tests;
