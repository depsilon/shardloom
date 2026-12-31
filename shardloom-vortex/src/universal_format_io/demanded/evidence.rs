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

    pub(super) fn independent_group_count(self) -> Option<usize> {
        let prepared = self.0;
        if prepared.max_rows.is_some() || prepared.indexed_file_batches.is_some() {
            return None;
        }
        self.held_groups()
            .map(<[_]>::len)
            .or_else(|| prepared.indexed_group_count())
            .filter(|&count| count > 1)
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
        let groups = &prepared.row_groups;
        let directory = prepared.indexed_file_batches;
        let count = if let Some(index) = directory {
            if index.coordinates != Coordinates::Validated {
                return Population::Unknown;
            }
            index.total
        } else if self.held_groups().is_some() {
            source.row_groups_total
        } else {
            return Population::Unknown;
        };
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
            && prepared.source.has_column_chunks()
            && prepared.source.schema.fields().len() > 1
            && !prepared.row_groups.is_empty())
        .then_some(&prepared.projection)
    }
}
