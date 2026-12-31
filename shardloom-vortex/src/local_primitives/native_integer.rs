//! Exact values shared by native scalar states, source statistics and
//! borrowed block readers. Only checked populations cross a block boundary.

use super::SignedReduction;
use vortex::array::dtype::PType;

pub(crate) struct IntegerColumn<'a> {
    pub(crate) name: &'a str,
    pub(crate) ptype: PType,
    pub(crate) needs_sum: bool,
    pub(crate) needs_bounds: bool,
    pub(crate) facts: IntegerFacts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IntegerFacts {
    pub(crate) count: u64,
    pub(crate) bounds: Option<(i64, i64)>,
    pub(crate) sum: Option<i128>,
}

impl Default for IntegerFacts {
    fn default() -> Self {
        Self {
            count: 0,
            bounds: None,
            sum: Some(0),
        }
    }
}

impl IntegerFacts {
    pub(crate) fn merge(&mut self, part: Self) -> Option<()> {
        self.count = self.count.checked_add(part.count)?;
        if let Some((lo, hi)) = part.bounds {
            self.bounds = Some(
                self.bounds
                    .map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi))),
            );
        }
        // A checked u64 population of signed i64 values fits in i128.
        self.sum = self.sum.zip(part.sum).map(|(a, b)| a + b);
        Some(())
    }
}

/// A decoder contributes only valid values to a destination. Its separate
/// level or validity stream witnesses the actual number of logical rows.
pub(crate) struct Destination {
    pub(crate) reduction: SignedReduction,
    pub(crate) extrema: bool,
    rows: u64,
    valid: u64,
}

impl Destination {
    pub(crate) fn new(extrema: bool) -> Self {
        Self {
            reduction: SignedReduction::default(),
            extrema,
            rows: 0,
            valid: 0,
        }
    }

    pub(crate) fn account(&mut self, rows: usize, valid: usize) -> Result<(), &'static str> {
        self.rows = self
            .rows
            .checked_add(rows as u64)
            .ok_or("integer population overflow")?;
        self.valid = self
            .valid
            .checked_add(valid as u64)
            .ok_or("integer population overflow")?;
        if valid > rows || self.reduction.facts().count != self.valid {
            return Err("integer population does not match validity");
        }
        Ok(())
    }

    pub(crate) fn finish(&self, rows: u64, nullable: bool) -> Result<IntegerFacts, &'static str> {
        let facts = self.reduction.facts();
        if self.rows != rows
            || facts.count != self.valid
            || (!nullable && self.valid != rows)
            || (self.extrema && (facts.count != 0) != facts.bounds.is_some())
        {
            return Err("integer population does not match the bound column");
        }
        Ok(facts)
    }
}

pub(crate) enum Completion {
    Metadata(u64),
    Encoded(u64),
}

impl Completion {
    pub(crate) fn rows(&self) -> u64 {
        match *self {
            Self::Metadata(rows) | Self::Encoded(rows) => rows,
        }
    }
}
