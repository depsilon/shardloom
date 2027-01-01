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
/// Resolve the width at the existing binding, preserving the exact mask and
/// coordinates. A segmented or fallible access still needs ordered lookup.
enum SignedKey<'a> {
    Wide(IntegerKey<'a>),
    Narrow(IntegerKey<'a, i32>),
}

impl SignedKey<'_> {
    fn value(&self, row: usize) -> Option<i64> {
        match self {
            Self::Wide(key) => key.value(row),
            Self::Narrow(key) => key.value(row),
        }
    }
}

struct SignedKeys<'a> {
    first: SignedKey<'a>,
    second: Option<SignedKey<'a>>,
}

impl<'a> SignedKeys<'a> {
    fn bind(left: &'a impl ProbeRows, arity: usize) -> Option<Self> {
        let (first, second) = left.probe_pair()?;
        if arity != 1 + usize::from(second.is_some()) {
            return None;
        }
        // A failed optional shape proof must leave validation and its first
        // error to the original, ordered lookup.
        let bind = |view| match IntegerKey::from_view(view, left.len()).ok()? {
            Some(key) => Some(SignedKey::Wide(key)),
            None => IntegerKey::<i32>::typed(view, left.len())
                .ok()?
                .map(SignedKey::Narrow),
        };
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

    #[cfg(feature = "native-plan-observation")]
    fn record_probe_path(
        &self,
        n: u64,
        directory: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.observe_physical(|work| {
            work.counts.equality_probe_rows = work.counts.equality_probe_rows.saturating_add(n);
            let path = if directory {
                &mut work.probes.directory_rows
            } else if matches!(self.summary, Some(Summary::Keys(_))) {
                &mut work.probes.membership_rows
            } else if matches!(self.summary, Some(Summary::Signed(_))) {
                &mut work.probes.signed_summary_rows
            } else {
                &mut work.probes.index_rows
            };
            *path = path.saturating_add(n);
        })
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
        #[cfg(feature = "native-plan-observation")]
        let mut matched = 0_u64;
        #[cfg(feature = "native-plan-observation")]
        self.record_probe_path(rows.len() as u64, integer.is_some(), context)?;
        if let (Some(Summary::Keys(keys)), None) = (&self.summary, integer) {
            visit_rows(rows, context, |row| {
                let found = keys.contains(left, row, context)?;
                #[cfg(feature = "native-plan-observation")]
                {
                    matched += u64::from(found);
                }
                if self.spec.keep_unpaired_left(found) {
                    visit(MatchEvent::Pair(row, None))?;
                }
                Ok(())
            })?;
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|w| {
                w.probes.matched_rows = w.probes.matched_rows.saturating_add(matched);
            })?;
            return Ok(());
        }

        let output = self.probe_output(probe_only);
        let preserve = self.spec.null_extends_build();
        let mut apply = |row, entry: Option<usize>| {
            #[cfg(feature = "native-plan-observation")]
            {
                matched += u64::from(entry.is_some());
            }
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
            probe.visit(rows, context, |row, entry| {
                #[cfg(all(test, debug_assertions))]
                if probe_only && !matches!(self.summary, Some(Summary::Keys(_))) {
                    super::super::native_relational_observation::record(|counts| {
                        counts.join_exact_membership_rows += 1;
                    });
                }
                apply(row, entry)
            })?;
        } else if let Some(Summary::Signed(keys)) = &self.summary {
            let view = left.first_key()?;
            let direct = IntegerKey::from_view(view, left.len())?;
            visit_rows(rows, context, |row| {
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
            })?;
        } else {
            self.consume_index(left, rows, context, apply)?;
        }
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|w| {
            w.probes.matched_rows = w.probes.matched_rows.saturating_add(matched);
        })?;
        Ok(())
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
        macro_rules! decline {
            ($reason:ident) => {{
                #[cfg(feature = "native-plan-observation")]
                context.observe_physical(|work| {
                    let count = &mut work.probes.$reason;
                    *count = count.saturating_add(1);
                })?;
                None
            }};
        }
        let binding = if rows.len() < SAMPLE * 4 {
            decline!(short_range)
        } else if !self.build_finished {
            decline!(unfinished)
        } else if self.summary.is_some() {
            decline!(summary)
        } else if !self.spec.unique_inner(&self.index) {
            decline!(shape)
        } else if let Some(index) = self.index.independent_probes() {
            let keys = SignedKeys::bind(left, self.spec.left_keys.len());
            #[cfg(feature = "native-plan-observation")]
            if keys.is_none() {
                context.observe_physical(|work| {
                    let count = &mut work.probes.representation;
                    *count = count.saturating_add(1);
                })?;
            }
            keys.map(|keys| (index, keys))
        } else {
            decline!(index)
        };
        if let Some((index, keys)) = binding {
            let mut hits = 0;
            let split = rows.start + SAMPLE;
            visit_rows(rows.start..split, context, |row| {
                let entry = self.lookup(left, row, context)?;
                hits += usize::from(entry.is_some());
                apply(row, entry)
            })?;
            rows.start = split;
            if hits >= SAMPLE * 7 / 8 {
                #[cfg(feature = "native-plan-observation")]
                context.observe_physical(|work| {
                    work.probes.pipeline_rows =
                        work.probes.pipeline_rows.saturating_add(rows.len() as u64);
                })?;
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
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|work| {
                work.probes.sparse_prefix = work.probes.sparse_prefix.saturating_add(1);
            })?;
        }
        visit_rows(rows, context, |row| {
            apply(row, self.lookup(left, row, context)?)
        })
    }
}
