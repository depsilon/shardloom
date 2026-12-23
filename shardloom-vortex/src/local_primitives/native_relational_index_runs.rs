//! Proven physical key order for a completed native build. Each run owns
//! just its key and first row. The next start supplies its exclusive end.
//! Duplicate positions remain in the table in original encounter order.

use super::super::{
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_relational_batch::{Batch, Table, failed},
    native_relational_matches::IntegerKey,
};
use super::{JoinKeys, Ordinals, integer::MIN_KEYS};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::{ops::Range, sync::Arc};

struct Run {
    key: i64,
    start: usize,
}

pub(crate) struct Runs {
    owners: ReservedVec<Run>,
    rows: usize,
}

impl Runs {
    pub(in super::super) fn len(&self) -> usize {
        self.owners.values.len()
    }

    pub(super) fn has_duplicates(&self) -> bool {
        self.rows > self.len()
    }

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    pub(super) fn retained_bytes(&self) -> Result<u64> {
        bytes::<Run>(self.owners.values.capacity())
    }

    pub(in super::super) fn bounds(&self) -> (i64, i64) {
        let first = self.owners.values[0].key;
        let last = self.owners.values[self.len() - 1].key;
        (first.min(last), first.max(last))
    }

    pub(in super::super) fn entry(&self, key: i64) -> Option<usize> {
        let runs = &self.owners.values;
        if runs[0].key < runs[self.len() - 1].key {
            runs.binary_search_by_key(&key, |run| run.key).ok()
        } else {
            runs.binary_search_by(|run| key.cmp(&run.key)).ok()
        }
    }

    pub(in super::super) fn first(&self, entry: usize) -> usize {
        self.owners.values[entry].start
    }

    pub(in super::super) fn range(&self, entry: usize) -> Option<Range<usize>> {
        let runs = &self.owners.values;
        let first = runs.get(entry)?.start;
        let end = runs.get(entry + 1).map_or(self.rows, |r| r.start);
        Some(first..end)
    }
}

/// Only a non-null monotone sequence can be addressed by runs. Count
/// transitions before reserving memory, including across batch boundaries.
/// Until seal the original typed table owns all data for ordinary indexing.
#[derive(Default)]
pub(in super::super) struct Sequence {
    first: Option<i64>,
    last: i64,
    keys: usize,
    rows: usize,
}

impl Sequence {
    pub(in super::super) fn extend(
        &mut self,
        batch: &Batch,
        start: usize,
        end: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if end <= start || batch.array.len() != end - start || start != self.rows {
            return Err(failed("ordered join keys lost their retained row boundary"));
        }
        let Some(key) = IntegerKey::bind(batch)? else {
            return Ok(false);
        };
        for local in 0..batch.array.len() {
            if local.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(value) = key.value(local) else {
                return Ok(false);
            };
            if let Some(first) = self.first {
                if value == self.last {
                    continue;
                }
                if (self.last > first && value < self.last)
                    || (self.last < first && value > self.last)
                {
                    return Ok(false);
                }
            } else {
                self.first = Some(value);
            }
            self.keys += 1;
            self.last = value;
        }
        self.rows = end;
        Ok(true)
    }

    pub(in super::super) fn completed(
        &self,
        right: &Table,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<JoinKeys>> {
        context.check_cancelled()?;
        if self.rows != right.rows() || self.keys < MIN_KEYS {
            return Ok(None);
        }
        let first = self
            .first
            .ok_or_else(|| failed("ordered join build lost its first key"))?;
        if self.keys == self.rows
            && let Some(order) = Ordinals::spanning(first, self.last, self.rows)
        {
            return Ok(Some(JoinKeys::Consecutive(order, self.rows)));
        }
        if !has_headroom(context.memory(), bytes::<Run>(self.keys)?) {
            return Ok(None);
        }
        let Some(mut owners) = ReservedVec::try_with_capacity(context.memory(), self.keys)? else {
            return Ok(None);
        };
        let mut previous = None;
        for (start, batch) in right.batches() {
            let key = IntegerKey::bind(batch)?
                .ok_or_else(|| failed("ordered join key representation changed"))?;
            for i in 0..batch.array.len() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let value = key
                    .value(i)
                    .ok_or_else(|| failed("ordered join key became null"))?;
                if previous != Some(value) {
                    if owners.values.len() == self.keys {
                        return Err(failed("ordered join gained an unexpected key"));
                    }
                    owners.values.push(Run {
                        key: value,
                        start: start + i,
                    });
                    previous = Some(value);
                }
            }
        }
        if owners.values.len() != self.keys {
            return Err(failed("ordered join lost a distinct key"));
        }
        Ok(Some(JoinKeys::Runs(Arc::new(Runs {
            owners,
            rows: self.rows,
        }))))
    }
}
