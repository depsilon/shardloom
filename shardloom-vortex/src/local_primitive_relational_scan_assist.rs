// SPDX-License-Identifier: Apache-2.0
//! One physical range retains the cursor and commits bounded partials
//! in order. Extra lanes may come and go without splitting the input.
use super::{
    NativeExecutionContext, Operator, PreparedVortexRelational, Read, Reader, Result, WorkUnit,
    WorkerScan, columnar, failed, ranges,
};
use crate::{
    local_primitives::native_capacity::ReservedVec, universal_format_io::demanded::OwnedSourceBatch,
};

type Portion = ReservedVec<OwnedSourceBatch>;
type Partial<S> = (Read, Option<S>);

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
        accept: &mut impl FnMut(Partial<O::State>) -> Result<()>,
    ) -> Result<u64> {
        let exchange = ranges::assist::Exchange::new(context, ranges.workers)?;
        let reader = Reader::Batch(input);
        let mut helpers = 0;
        // Never retain more handles per lane than admission priced.
        let depth =
            usize::try_from(ranges::ORDERED_BATCHES_PER_READER).expect("constant batch depth fits");
        ranges.run::<(), _, _>(
            &prepared.session,
            context,
            move |range, ctx, _| {
                let reduce = |batches: Portion| {
                    let unit = WorkUnit {
                        range: 0..1,
                        batch: Some(columnar::Payload::Portion(batches)),
                    };
                    operator.run_range(&self, &reader, unit, ctx, batch_rows, &mut |_| {
                        Err(failed("assisted reduction emitted output"))
                    })
                };
                if range.is_empty() {
                    return Ok((None, exchange.help(reduce)?));
                }
                let Reader::Batch(cursor) = &reader else {
                    return Err(failed("assisted reduction lost its input cursor"));
                };
                let mut partial: Option<Partial<O::State>> = None;
                let mut commit = |(read, state): Partial<O::State>| {
                    let Some((first, current)) = &mut partial else {
                        partial = Some((read, state));
                        return Ok(());
                    };
                    first.counts.merge(read.counts)?;
                    let (Some(receipt), Some(next)) = (&mut first.input, read.input) else {
                        return Err(failed("assisted reduction lost its observations"));
                    };
                    receipt.append_reduction(&next)?;
                    let (Some(left), Some(right)) = (current, state) else {
                        return Err(failed("assisted reduction lost its state"));
                    };
                    operator.combine(left, right, ctx, batch_rows)
                };
                let mut report = exchange.reader().run(
                    |send| {
                        let mut portion = Portion::with_capacity(ctx.memory(), depth)?;
                        let result = cursor.read_range(range, ctx, &mut |batch| {
                            portion.push(batch)?;
                            if portion.values.len() == depth {
                                let full = std::mem::replace(
                                    &mut portion,
                                    Portion::with_capacity(ctx.memory(), depth)?,
                                );
                                send(full)?;
                            }
                            Ok(())
                        });
                        // Deliver a shorter final portion before a later
                        // decoder failure. A failed send already took its
                        // portion, so it can never be retried here.
                        if !portion.values.is_empty() {
                            send(portion)?;
                        }
                        result
                    },
                    reduce,
                    &mut commit,
                )?;
                let (mut read, state) = match partial {
                    Some((mut read, state)) => {
                        let stats = read
                            .input
                            .take()
                            .ok_or_else(|| failed("range observations are absent"))?;
                        report.append_reduction(&stats)?;
                        (read, state)
                    }
                    None => (
                        Read::default(),
                        Some(operator.seal(operator.begin(ctx)?, ctx, batch_rows)?),
                    ),
                };
                read.input = Some(Box::new(report));
                // This lane has finished its own work. It can now take a
                // later portion from any remaining live physical reader.
                exchange.help(reduce)?;
                Ok((Some((read, state)), false))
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
