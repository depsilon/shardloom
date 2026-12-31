//! A completed, unique signed join can lend its exact entry numbers to
//! the next equality. Keep only the remaining key and bucket boundaries.
//! Physical rows are implicit because no row is skipped or reordered.

use super::super::{
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_relational_batch::{SourceRow, Table, failed},
    native_relational_keys::KeyView,
    native_relational_matches::{IntegerKey, ProbeRows},
};
use super::{ProbeMembership, integer::MIN_KEYS, runs::Runs};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use shardloom_exec::live_memory::MemoryLease;
use std::{ops::Range, sync::Arc};

/// Bound the linear search to a cache line of signed keys. A larger
/// bucket, even at the end, returns the entire build to the normal index.
const MAX_BUCKET: usize = 64 / size_of::<i64>();

pub(in crate::local_primitives) struct Prefix {
    parents: Arc<Runs>,
    column: usize,
}

impl Prefix {
    pub(in crate::local_primitives) fn bind(
        membership: &ProbeMembership,
        column: usize,
    ) -> Option<Self> {
        let ProbeMembership::Runs(parents) = membership else {
            return None;
        };
        // Entry == physical row is essential when a predecessor supplies
        // a position instead of a value. A summary is not that proof.
        (column < 2 && parents.physically_ordered() && !parents.has_duplicates()).then(|| Self {
            parents: Arc::clone(parents),
            column,
        })
    }

    pub(in crate::local_primitives) fn complete(
        self,
        table: &Table,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Suffixes>> {
        context.check_cancelled()?;
        let count = table.rows();
        let groups = self.parents.len();
        if count < MIN_KEYS
            || count > u32::MAX as usize
            || groups > count
            || count > groups.saturating_mul(MAX_BUCKET)
        {
            return Ok(None);
        }
        let Some(boundaries) = groups.checked_add(1) else {
            return Ok(None);
        };
        let offset_bytes = bytes::<u32>(boundaries)?;
        let owner_bytes = bytes::<Suffixes>(1)? + bytes::<ProbeMembership>(1)? + bytes::<usize>(2)?;
        let Some(required) = bytes::<i64>(count)?
            .checked_add(offset_bytes)
            .and_then(|n| n.checked_add(owner_bytes))
        else {
            return Ok(None);
        };
        if !has_headroom(context.memory(), required) {
            return Ok(None);
        }
        let Some(mut grant) = context.memory().try_reserve(required)? else {
            return Ok(None);
        };
        let owner = grant.split(owner_bytes)?;
        let mut starts = ReservedVec::from_admitted(grant.split(offset_bytes)?, boundaries)?;
        let mut keys = ReservedVec::from_admitted(grant, count)?;
        let mut last = None;
        let mut start = 0;
        for (_, batch) in table.batches() {
            context.check_cancelled()?;
            let rows = batch.array.len();
            let signed = |column| IntegerKey::from_view(KeyView::Direct(batch.key(column)?), rows);
            let (Some(prefix), Some(suffix)) = (signed(self.column)?, signed(1 - self.column)?)
            else {
                return Ok(None);
            };
            for row in 0..rows {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let (Some(key), Some(value)) = (prefix.value(row), suffix.value(row)) else {
                    return Ok(None);
                };
                if last != Some(key) {
                    let Some(entry) = self.parents.entry(key) else {
                        return Ok(None);
                    };
                    if entry < starts.values.len() {
                        return Ok(None);
                    }
                    start = keys.values.len();
                    starts.values.resize(
                        entry + 1,
                        u32::try_from(start)
                            .map_err(|_| failed("composite bucket offset exceeds its build"))?,
                    );
                    last = Some(key);
                }
                let bucket = &keys.values[start..];
                if bucket.len() == MAX_BUCKET || bucket.contains(&value) {
                    return Ok(None);
                }
                keys.values.push(value);
            }
        }
        if keys.values.len() != count {
            return Err(failed("composite build changed while sealing suffixes"));
        }
        starts.values.resize(
            boundaries,
            u32::try_from(count).map_err(|_| failed("composite suffix count exceeds its build"))?,
        );
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_suffix_build_rows += count as u64;
        });
        Ok(Some(Suffixes {
            prefix: self,
            starts,
            keys,
            _owner: owner,
        }))
    }
}

pub(crate) struct Suffixes {
    prefix: Prefix,
    starts: ReservedVec<u32>,
    keys: ReservedVec<i64>,
    _owner: MemoryLease,
}

impl Suffixes {
    pub(in crate::local_primitives) fn len(&self) -> usize {
        self.keys.values.len()
    }

    pub(in crate::local_primitives) fn follows(&self, parents: &Arc<Runs>) -> bool {
        Arc::ptr_eq(parents, &self.prefix.parents)
    }

    /// The filter borrows both signed keys in bound equality order.
    /// No probe position is inferred from an independently selected scan.
    pub(in crate::local_primitives) fn contains_pair(&self, left: i64, right: i64) -> bool {
        let (parent, suffix) = if self.prefix.column == 0 {
            (left, right)
        } else {
            (right, left)
        };
        self.prefix
            .parents
            .entry(parent)
            .is_some_and(|entry| self.find(entry, suffix).is_some())
    }

    #[inline]
    fn find(&self, entry: usize, value: i64) -> Option<usize> {
        let first = self.starts.values[entry] as usize;
        let end = self.starts.values[entry + 1] as usize;
        self.keys.values[first..end]
            .iter()
            .position(|&key| key == value)
            .map(|i| first + i)
    }

    pub(in crate::local_primitives) fn visit(
        &self,
        left: &impl ProbeRows,
        parents: Option<&[SourceRow]>,
        rows: Range<usize>,
        context: &NativeExecutionContext<'_>,
        mut found: impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_suffix_probes += rows.len() as u64;
            if parents.is_some() {
                counts.join_parent_reuse += rows.len() as u64;
            }
        });
        let mut views = [left.first_key()?, left.second_key()?];
        if self.prefix.column == 1 {
            views.swap(0, 1);
        }
        let [prefix, suffix] = views;
        let suffix = Signed::bind(suffix, left.len())?;
        if let Some(parents) = parents {
            if parents.len() != left.len() {
                return Err(failed("join parent page changed before suffix lookup"));
            }
            return super::super::native_relational_join::visit_rows(rows, context, |row| {
                let entry = parents[row]
                    .get()
                    .filter(|&i| i < self.prefix.parents.len())
                    .ok_or_else(|| failed("missing or invalid composite parent position"))?;
                found(
                    row,
                    suffix.at(row)?.and_then(|value| self.find(entry, value)),
                )
            });
        }
        let prefix = Signed::bind(prefix, left.len())?;
        super::super::native_relational_join::visit_rows(rows, context, |row| {
            let entry = prefix
                .at(row)?
                .and_then(|key| self.prefix.parents.entry(key));
            let value = suffix.at(row)?;
            found(
                row,
                entry
                    .zip(value)
                    .and_then(|(entry, value)| self.find(entry, value)),
            )
        })
    }
}

struct Signed<'a> {
    direct: Option<IntegerKey<'a>>,
    view: KeyView<'a>,
}

impl<'a> Signed<'a> {
    fn bind(view: KeyView<'a>, rows: usize) -> Result<Self> {
        Ok(Self {
            direct: IntegerKey::from_view(view, rows)?,
            view,
        })
    }

    #[inline]
    fn at(&self, row: usize) -> Result<Option<i64>> {
        if let Some(key) = &self.direct {
            return Ok(key.value(row));
        }
        let (key, local) = self.view.at(row)?;
        key.exact_i64(local)
    }
}
