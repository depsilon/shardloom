//! Bind the key representation and the sealed build's output contract once per page.

use super::{
    IntegerKey, Join, Kind, MatchEvent, NativeExecutionContext, ProbeRows, Result, Summary, integer,
};
use std::ops::Range;

pub(in crate::local_primitives) fn visit_rows(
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
pub(super) enum Coordinates<'a> {
    Rows,
    ProbeOnly,
    Parent(&'a [super::SourceRow]),
}

impl Coordinates<'_> {
    pub(super) fn from_probe_only(probe_only: bool) -> Self {
        if probe_only {
            Self::ProbeOnly
        } else {
            Self::Rows
        }
    }
}

#[derive(Clone, Copy)]
enum Output {
    Membership { anti: bool },
    Physical,
    Unique,
    Multiple,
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
        coordinates: Coordinates<'_>,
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

        let probe_only = matches!(coordinates, Coordinates::ProbeOnly);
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
        if let Some(suffixes) = self.index.suffixes() {
            let parents = match coordinates {
                Coordinates::Parent(positions) => Some(positions),
                _ => None,
            };
            return suffixes.visit(left, parents, rows, context, apply);
        }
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
        visit_rows(rows, context, |row| {
            apply(row, self.lookup(left, row, context)?)
        })
    }
}
