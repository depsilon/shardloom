//! Decisions borrow one prepared demand, including its schema, physical
//! generation, projection and charges. They never inspect completed reports.
//! Buffer movement and resizing remain proofs of the current decoder/batch.
use super::{PreparedColumnarSource, SourceDemand, SourceGroup, independent::Coordinates};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    Scan,
    Predicates,
    Ranked,
}

impl Scope {
    pub(super) fn of(demand: &SourceDemand) -> Self {
        if demand.predicates.iter().any(Option::is_some) {
            Self::Predicates
        } else {
            Self::Scan
        }
    }
}

/// A count of rows presented to the operators need not cover the file.
/// The operator must still prove its own cardinality-preserving path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Population {
    Unknown,
    Selected(u64),
    Complete(u64),
}

impl Population {
    fn rows(self) -> Option<u64> {
        match self {
            Self::Unknown => None,
            Self::Selected(rows) | Self::Complete(rows) => Some(rows),
        }
    }

    pub(super) fn complete(self) -> Option<u64> {
        match self {
            Self::Complete(rows) => Some(rows),
            Self::Unknown | Self::Selected(_) => None,
        }
    }
}

/// A paid inventory and an address index can both drive a range read.
/// Only the first already proves exact positions for its selected groups.
pub(super) enum IndependentRegions<'a> {
    Held(&'a [SourceGroup]),
    Indexed(usize),
}

#[derive(Clone, Copy)]
pub(super) struct Evidence<'a>(&'a PreparedColumnarSource);

impl PreparedColumnarSource {
    pub(super) fn evidence(&self) -> Evidence<'_> {
        Evidence(self)
    }

    pub(crate) fn bound_extent(&self) -> Option<u64> {
        self.evidence().population().rows()
    }

    pub(crate) fn complete_output_rows(&self) -> Option<usize> {
        let rows = self.evidence().population().complete()?;
        usize::try_from(rows).ok()
    }

    pub(crate) fn supports_ordered_replay(&self) -> bool {
        let evidence = self.evidence();
        self.max_rows.is_none()
            && self.source.table.is_none()
            && (evidence.held_groups().is_some() || self.indexed_group_count().is_some())
    }
}

impl<'a> Evidence<'a> {
    pub(super) fn held_groups(self) -> Option<&'a [SourceGroup]> {
        let source = &self.0.source;
        (source.regions.held() && source.table.is_none()).then_some(&self.0.row_groups)
    }

    /// Only a validated row directory or a reader's original complete
    /// region boundaries establish coordinates for independent contributions.
    /// Text discovery and record offsets alone cannot provide this proof.
    pub(super) fn exact_groups(self) -> Option<&'a [SourceGroup]> {
        if let Some(index) = self.0.indexed_file_batches {
            return (index.coordinates == Coordinates::Validated).then_some(&self.0.row_groups);
        }
        self.held_groups()
    }

    pub(super) fn independent_regions(self) -> Option<IndependentRegions<'a>> {
        let prepared = self.0;
        if prepared.max_rows.is_some() || prepared.indexed_file_batches.is_some() {
            return None;
        }
        if let Some(groups) = self.held_groups() {
            return (groups.len() > 1).then_some(IndependentRegions::Held(groups));
        }
        prepared
            .indexed_group_count()
            .filter(|&n| n > 1)
            .map(IndependentRegions::Indexed)
    }

    pub(super) fn unrestricted(self) -> bool {
        self.0.max_rows.is_none() && self.0.scope == Scope::Scan && self.0.source.table.is_none()
    }

    pub(super) fn population(self) -> Population {
        let prepared = self.0;
        let source = &prepared.source;
        if source.table.is_some() {
            return Population::Unknown;
        }
        let file = match source.files.as_slice() {
            [file] => Some(file),
            _ => None,
        };
        // A completed discovery checks the generation and counts every
        // framed row. Its cursor verifies that count again at EOF. The
        // presence of optional offsets says nothing about completeness.
        if let Some(text) = file.and_then(|held| held.text.as_ref()) {
            let rows = text.rows() as u64;
            return if self.unrestricted() {
                Population::Complete(rows)
            } else {
                Population::Selected(prepared.max_rows.map_or(rows, |n| n.min(rows)))
            };
        }
        let Some(groups) = self.exact_groups() else {
            return Population::Unknown;
        };
        let directory = prepared.indexed_file_batches;
        let count = directory.map_or(source.row_groups_total, |index| index.total);
        if let Some(file) = file
            && self.unrestricted()
            && groups.len() == count
            && let Some(total) = groups
                .last()
                .map_or(Some(0), |g| g.first_row.checked_add(g.rows))
            && (directory.is_some() || file.confirms_rows(total))
        {
            return Population::Complete(total);
        }
        Population::Selected(prepared.total_selected_rows())
    }

    /// Bind to the actual admitted roots. A hidden runtime column may be
    /// supplied independently even when the result has just one field.
    pub(super) fn key_first(self) -> Option<&'a [usize]> {
        let prepared = self.0;
        (prepared.max_rows.is_none()
            && prepared.source.chunks.is_some()
            && prepared.source.schema.fields().len() > 1
            && !prepared.row_groups.is_empty())
        .then_some(&prepared.projection)
    }
}
