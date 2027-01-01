//! Exact SUM and AVG inputs. A checked u64 count bounds every prefix
//! of signed 64-bit or narrower unsigned values inside i128. This also
//! applies to a checked i64 expression on an ordered frame of matches.

use super::{Mask, NativeExecutionContext, NativeNumericOwner, NumericAggregateSum, Result, State};
use vortex::array::match_each_integer_ptype;

#[derive(Clone, Copy, Default)]
pub(in crate::local_primitives) struct IntegerTotal {
    pub(in crate::local_primitives) count: u64,
    pub(super) sum: i128,
}

impl IntegerTotal {
    pub(in crate::local_primitives) fn push(&mut self, value: i64) {
        self.count += 1;
        self.sum += i128::from(value);
    }

    // The caller proves each scaled input fits i64 and the total count
    // fits u64. The same prefix bound as push applies to both operations.
    pub(super) fn add_scaled(&mut self, values: Self, scale: i64) {
        self.sum += values.sum * i128::from(scale);
        self.count += values.count;
    }

    pub(super) fn repeat(&mut self, value: i64, rows: u64) {
        self.sum += i128::from(value) * i128::from(rows);
        self.count += rows;
    }
}

impl State {
    pub(super) fn admits_integer_total(&self, rows: usize) -> bool {
        self.count.checked_add(rows as u64).is_some()
            && match self.sum {
                NumericAggregateSum::Ordered(value) => value.to_bits() == 0,
                NumericAggregateSum::ExactInteger(total) => {
                    total.into_i128().unsigned_abs() <= (u128::from(self.count) << 63)
                }
                NumericAggregateSum::Integer { .. } => false,
            }
    }

    pub(super) fn add_integer_total(&mut self, total: IntegerTotal) {
        if total.count != 0 {
            self.count += total.count;
            self.sum.add_i128(total.sum);
        }
    }

    pub(super) fn add_integer_batch(
        &mut self,
        owner: &NativeNumericOwner,
        rows: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.aggregate_integer_total_rows += rows.map_or(owner.len(), <[usize]>::len) as u64;
        });
        if let Some(rows) = rows {
            // Keep the checked owner's index and cancellation order, including
            // the exact prefix before a bad coordinate or cancellation.
            let mut total = IntegerTotal::default();
            let result = owner.visit_selected_integer(rows, |row, value| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if let Some(value) = value {
                    total.count += 1;
                    total.sum += value;
                }
                Ok(())
            });
            self.add_integer_total(total);
            return result;
        }
        match_each_integer_ptype!(owner.ptype(), |P| {
            let values = owner.primitive().as_slice::<P>();
            self.add_integer_blocks(values, owner.validity(), context)
        })
    }

    fn add_integer_blocks<T: Copy + Into<i128>>(
        &mut self,
        values: &[T],
        valid: &Mask,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        // Borrow the native validity words, including the offset of a slice.
        // Never ask for a set of indices or a widened values buffer.
        let bits = valid.values().map(|mask| mask.bit_buffer().as_view());
        for (block, chunk) in values.chunks(1024).enumerate() {
            context.check_cancelled()?;
            let total = if let Some(bits) = bits {
                let start = block * 1024;
                let view = bits.slice(start..start + chunk.len());
                let mut total = IntegerTotal::default();
                for (lanes, mut word) in chunk.chunks(64).zip(view.chunks().iter_padded()) {
                    if word == u64::MAX {
                        total.sum += sum(lanes);
                        total.count += 64;
                    } else {
                        total.count += u64::from(word.count_ones());
                        while word != 0 {
                            total.sum += lanes[word.trailing_zeros() as usize].into();
                            word &= word - 1;
                        }
                    }
                }
                total
            } else if valid.all_true() {
                IntegerTotal {
                    count: chunk.len() as u64,
                    sum: sum(chunk),
                }
            } else {
                continue;
            };
            self.add_integer_total(total);
        }
        Ok(())
    }
}

fn sum<T: Copy + Into<i128>>(values: &[T]) -> i128 {
    values.iter().copied().map(Into::into).sum()
}
