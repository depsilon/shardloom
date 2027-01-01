//! Independent block adapter for a held test file. The existing physical
//! cursor remains responsible for bytes and errors. It lends the same
//! values as runs and a nullable dictionary with unused extreme labels.

use super::*;
use arrow_array::{Array, Int64Array};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    None,
    NoCredit,
    Cancel,
    InvalidCode,
    WrongValidity,
    Short,
}

pub(crate) struct ContributionFixture {
    fault: Fault,
    pub(crate) started: AtomicUsize,
    pub(crate) codes: AtomicUsize,
    pub(crate) runs: AtomicUsize,
}

impl ContributionFixture {
    pub(crate) fn new(fault: Fault) -> Self {
        Self {
            fault,
            started: AtomicUsize::new(0),
            codes: AtomicUsize::new(0),
            runs: AtomicUsize::new(0),
        }
    }

    pub(super) fn bind(
        &self,
        source: &PreparedColumnarSource,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>> {
        let [index] = source.projection.as_slice() else {
            return Ok(None);
        };
        if source.source.schema.field(*index).data_type() != &DataType::Int64 {
            return Ok(None);
        }
        if self.fault == Fault::NoCredit {
            return Ok(Some(u64::MAX));
        }
        if let Some(directory) = source.indexed_file_batches {
            return Ok(directory.reader_cost().map(|cost| cost.live(1)));
        }
        Ok(Some(source.bound_workspace(context)?.live(1)))
    }

    pub(super) fn read(
        &self,
        source: &Arc<PreparedColumnarSource>,
        groups: Range<usize>,
        totals: &mut [Destination],
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReadReport> {
        let first = self.started.fetch_add(1, Relaxed) == 0;
        let mut reader = source.open_row_group_range(groups, None, false, false, context)?;
        let [output] = totals else {
            return Err(failed("unexpected fixture projection"));
        };
        while let Some(decoded) = reader.next_import(context)? {
            let values = decoded
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let fault = if first && decoded.first > 0 {
                self.fault
            } else {
                Fault::None
            };
            if fault == Fault::Cancel {
                context.cancellation().cancel();
            }
            context.check_cancelled()?;
            for start in (0..values.len()).step_by(16) {
                let n = (values.len() - start).min(16);
                let mut labels = [i64::MAX; 18];
                labels[0] = i64::MIN;
                let mut codes = [u8::MAX; 16];
                let mut valid = 0;
                for (i, code) in codes[..n].iter_mut().enumerate() {
                    if values.is_valid(start + i) {
                        valid += 1;
                        labels[valid] = values.value(start + i);
                        *code = u8::try_from(valid).unwrap();
                    }
                }
                if decoded.first == 0 {
                    let mut i = 1;
                    while i <= valid {
                        let n = labels[i..=valid]
                            .iter()
                            .take_while(|v| **v == labels[i])
                            .count();
                        output
                            .reduction
                            .repeat::<true>(labels[i], n)
                            .map_err(failed)?;
                        self.runs.fetch_add(n, Relaxed);
                        i += n;
                    }
                } else {
                    if fault == Fault::InvalidCode
                        && let Some(code) = codes[..n].iter_mut().find(|c| **c != u8::MAX)
                    {
                        *code = 99;
                    }
                    output
                        .reduction
                        .codes::<true, _, _>(
                            &codes[..n],
                            &labels,
                            |i| values.is_valid(start + i),
                            |_| true,
                            |v| v,
                        )
                        .map_err(failed)?;
                    self.codes.fetch_add(valid, Relaxed);
                }
                output
                    .account(
                        n - usize::from(fault == Fault::Short && valid < n),
                        valid + usize::from(fault == Fault::WrongValidity),
                    )
                    .map_err(failed)?;
            }
        }
        reader.report()
    }
}
