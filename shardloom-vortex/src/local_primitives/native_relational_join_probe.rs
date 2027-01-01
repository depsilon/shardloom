//! Bind the key representation and the sealed build's output contract once per page.

use super::{
    IntegerKey, Join, Kind, MatchEvent, NativeExecutionContext, ProbeRows, Result, Summary, integer,
};
use std::ops::Range;

pub(super) fn visit_rows(
    rows: Range<usize>,
    context: &NativeExecutionContext<'_>,
    mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    for row in rows {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        visit(row)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Output {
    Membership { anti: bool },
    Physical,
    Unique,
    Multiple,
}

/// Physical signed owners use the same tagged integer hash as `KeyColumn`.
/// Wider, segmented, or fallible representations keep the ordinary probe.
struct SignedKeys<'a> {
    first: IntegerKey<'a>,
    second: Option<IntegerKey<'a>>,
}

impl<'a> SignedKeys<'a> {
    fn bind(left: &'a impl ProbeRows, arity: usize) -> Option<Self> {
        let (first, second) = left.probe_pair()?;
        if arity != 1 + usize::from(second.is_some()) {
            return None;
        }
        // A failed optional shape proof must leave validation and its first
        // error to the original, ordered lookup.
        let bind = |view| IntegerKey::from_view(view, left.len()).ok().flatten();
        Some(Self {
            first: bind(first)?,
            second: match second {
                Some(view) => Some(bind(view)?),
                None => None,
            },
        })
    }

    fn hash(&self, row: usize) -> Option<u64> {
        use super::super::native_relational_keys::hash_integer;
        use std::hash::Hasher as _;
        let mut hash = rustc_hash::FxHasher::default();
        hash_integer(i128::from(self.first.value(row)?), &mut hash);
        if let Some(second) = &self.second {
            hash_integer(i128::from(second.value(row)?), &mut hash);
        }
        Some(hash.finish())
    }
}

impl Join<'_> {
    fn probe_output(&self, probe_only: bool) -> Output {
        if probe_only || self.spec.short_circuit() {
            Output::Membership {
                anti: self.spec.kind == Kind::LeftAnti,
            }
        } else if self.index.consecutive().is_some() {
            // A directory of ordered first occurrences alone is insufficient.
            // NULL gaps and duplicates still require physical row resolution.
            Output::Physical
        } else if !self.index.has_duplicates() {
            Output::Unique
        } else {
            Output::Multiple
        }
    }

    pub(super) fn consume_equijoin(
        &self,
        left: &impl ProbeRows,
        rows: Range<usize>,
        context: &NativeExecutionContext<'_>,
        integer: Option<&integer::Probe<'_>>,
        probe_only: bool,
        visit: &mut impl FnMut(MatchEvent<'_>) -> Result<()>,
    ) -> Result<()> {
        if self.spec.kind == Kind::Cross {
            return visit_rows(rows, context, |row| {
                for right in 0..self.right.rows() {
                    visit(MatchEvent::Pair(row, Some(right)))?;
                }
                Ok(())
            });
        }
        if let (Some(Summary::Keys(keys)), None) = (&self.summary, integer) {
            return visit_rows(rows, context, |row| {
                if self
                    .spec
                    .keep_unpaired_left(keys.contains(left, row, context)?)
                {
                    visit(MatchEvent::Pair(row, None))?;
                }
                Ok(())
            });
        }

        let output = self.probe_output(probe_only);
        let preserve = self.spec.null_extends_build();
        let mut apply = |row, entry: Option<usize>| {
            match (output, entry) {
                (Output::Membership { anti }, found) => {
                    if found.is_some() != anti {
                        visit(MatchEvent::Pair(row, None))?;
                    }
                }
                (Output::Physical, Some(right)) => visit(MatchEvent::Pair(row, Some(right)))?,
                (Output::Unique, Some(entry)) => {
                    visit(MatchEvent::Pair(row, Some(self.index.unique_match(entry)?)))?;
                }
                (Output::Multiple, Some(entry)) => visit(MatchEvent::Bucket {
                    probe: row,
                    index: &self.index,
                    entry,
                })?,
                (_, None) if preserve => visit(MatchEvent::Pair(row, None))?,
                (_, None) => {}
            }
            Ok(())
        };
        if let Some(probe) = integer {
            return probe.visit(rows, context, |row, entry| {
                #[cfg(all(test, debug_assertions))]
                if probe_only && !matches!(self.summary, Some(Summary::Keys(_))) {
                    super::super::native_relational_observation::record(|counts| {
                        counts.join_exact_membership_rows += 1;
                    });
                }
                apply(row, entry)
            });
        }
        if let Some(Summary::Signed(keys)) = &self.summary {
            let view = left.first_key()?;
            let direct = IntegerKey::from_view(view, left.len())?;
            return visit_rows(rows, context, |row| {
                let key = if let Some(direct) = &direct {
                    direct.value(row)
                } else {
                    let (key, local) = view.at(row)?;
                    key.exact_i64(local)?
                };
                let entry = match key {
                    Some(key) => keys.lookup(&self.index, key, context)?,
                    None => None,
                };
                apply(row, entry)
            });
        }
        self.consume_index(left, rows, context, apply)
    }

    // Real prefix matches pay for admission. Every row is consumed exactly
    // once, even when a dense prefix gives way to misses or a short tail.
    fn consume_index(
        &self,
        left: &impl ProbeRows,
        mut rows: Range<usize>,
        context: &NativeExecutionContext<'_>,
        mut apply: impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        const SAMPLE: usize = 64;
        const WINDOW: usize = 16;
        if rows.len() >= SAMPLE * 4
            && self.build_finished
            && self.summary.is_none()
            && self.spec.unique_inner(&self.index)
            && let Some(index) = self.index.independent_probes()
            && let Some(keys) = SignedKeys::bind(left, self.spec.left_keys.len())
        {
            let mut hits = 0;
            let split = rows.start + SAMPLE;
            visit_rows(rows.start..split, context, |row| {
                let entry = self.lookup(left, row, context)?;
                hits += usize::from(entry.is_some());
                apply(row, entry)
            })?;
            rows.start = split;
            if hits >= SAMPLE * 7 / 8 {
                return index.visit::<WINDOW>(
                    rows,
                    context.cancellation(),
                    |row| keys.hash(row),
                    |row, right| {
                        let (batch, local) = self.right.locate_batch(right)?;
                        left.equal_batch(row, batch, local, false)
                    },
                    apply,
                );
            }
        }
        visit_rows(rows, context, |row| {
            apply(row, self.lookup(left, row, context)?)
        })
    }
}
