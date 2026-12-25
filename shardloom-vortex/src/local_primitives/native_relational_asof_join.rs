//! Left-preserving exact as-of lookup over native build owners.

use super::{Batch, NativeExecutionContext, Pairs, ReservedVec, Result, Spec, Table, failed};
use crate::{
    local_primitives::{
        native_relational_keys::Cell,
        native_relational_order::{self, Ordinals, Rows},
    },
    relational_query::{
        VortexRelationalAsOfDirection as Direction, VortexRelationalAsOfOptions as Options,
    },
};
use shardloom_exec::live_memory::LiveMemoryPool;
use std::cmp::Ordering;
use vortex::array::ArrayRef;

#[path = "native_relational_asof_validity.rs"]
mod validity;
use validity::{MISSING, Span, Starts};

#[derive(Clone, Copy)]
pub(in crate::local_primitives) struct Policy {
    pub(in crate::local_primitives) options: Options,
    pub(in crate::local_primitives) valid_from: bool,
}

impl Policy {
    fn index(self, rows: usize, context: &NativeExecutionContext<'_>) -> Result<Option<Starts>> {
        if self.valid_from {
            Starts::admit(rows, context)
        } else {
            Ok(None)
        }
    }
}

#[cfg(feature = "vortex-write")]
#[path = "native_relational_asof_spill.rs"]
pub(in crate::local_primitives) mod spill;

pub(in crate::local_primitives) struct Join<'a> {
    spec: &'a Spec,
    right: Table,
    ordered: Ordinals<'static>,
    policy: Policy,
    starts: Option<Starts>,
    sealed: bool,
}

impl<'a> Join<'a> {
    pub(in crate::local_primitives) fn new(
        spec: &'a Spec,
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        let policy = options(spec)?;
        Ok(Self {
            policy,
            starts: None,
            spec,
            right: Table::new(memory)?,
            ordered: Ordinals::Permutation(ReservedVec::new(memory)?),
            sealed: false,
        })
    }

    pub(in crate::local_primitives) fn build(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let (false, Ordinals::Permutation(ordered)) = (self.sealed, &mut self.ordered) else {
            return Err(failed("as-of build is already sealed"));
        };
        let batch = Batch::for_ordering(array, &self.spec.right_keys, context)?;
        batch.key_checks(self.spec.right_keys.len()).all(context)?;
        ordered.reserve(batch.array.len())?;
        let rows = self.right.push(batch)?;
        ordered.values.extend(rows);
        context.check_cancelled()
    }

    pub(in crate::local_primitives) fn seal(
        &mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.sealed {
            return context.check_cancelled();
        }
        let Ordinals::Permutation(ordered) = &mut self.ordered else {
            return Err(failed("as-of build lost its source coordinates"));
        };
        let keys = self.spec.left_keys.len();
        // build() validated all keys before retaining each immutable batch.
        let checked = native_relational_order::sort_with_order_evidence(
            &mut ordered.values,
            context,
            self.right.has_uniform_order_domain(keys, context)?,
            |a, b| {
                let (left, left_row) = self.right.locate_batch(a)?;
                let (right, right_row) = self.right.locate_batch(b)?;
                Ok(compare(left, left_row, right, right_row, keys)?.then_with(|| a.cmp(&b)))
            },
        )?;
        // Build admission is incremental. A failed earlier seal could have
        // touched the permutation, so verify source coordinates before release.
        if let Some(view) = Ordinals::view(Rows::all(self.right.rows()), checked)
            && ordered.values.iter().copied().eq(view.rows().iter())
        {
            self.ordered = view;
        }
        self.starts = self.policy.index(self.right.rows(), context)?;
        self.sealed = true;
        context.check_cancelled()
    }

    pub(in crate::local_primitives) fn consume(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if !self.sealed {
            return Err(failed("as-of build must be sealed before probing"));
        }
        let left = Batch::for_ordering(array, &self.spec.left_keys, context)?;
        left.key_checks(self.spec.left_keys.len()).all(context)?;
        let mut pairs = Pairs::new(batch_rows, context.memory())?;
        let mut written = 0;
        let mut search = ResidentSearch {
            table: &self.right,
            ordered: self.ordered.rows(),
        };
        for row in 0..left.array.len() {
            context.check_cancelled()?;
            let selected = select(
                self.policy.options,
                self.starts.as_mut(),
                self.spec.left_keys.len(),
                &left,
                row,
                &mut search,
                context,
            )?;
            pairs.push(
                Some(row),
                selected.map(|position| search.ordered.at(position)),
                context,
            )?;
            if pairs.len() == pairs.limit {
                self.spec.flush(
                    &self.right,
                    Some(&left.array),
                    &mut pairs,
                    &mut written,
                    context,
                    consume,
                )?;
            }
        }
        self.spec.flush(
            &self.right,
            Some(&left.array),
            &mut pairs,
            &mut written,
            context,
            consume,
        )?;
        context.check_cancelled()
    }
}

fn options(spec: &Spec) -> Result<Policy> {
    let policy = spec
        .asof
        .ok_or_else(|| failed("as-of selection policy is absent"))?;
    if spec.left_keys.is_empty()
        || spec.left_keys.len() + usize::from(policy.valid_from) != spec.right_keys.len()
        || (policy.valid_from && policy.options.direction != Direction::Backward)
        || spec.kind != super::Kind::Left
        || spec.condition.is_some()
    {
        return Err(failed(
            "as-of join requires one ordering key and a left-preserving native specification",
        ));
    }
    Ok(policy)
}

fn compare(left: &Batch, a: usize, right: &Batch, b: usize, keys: usize) -> Result<Ordering> {
    for key in 0..keys {
        let order = match (left.key_is_null(a, key)?, right.key_is_null(b, key)?) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => left.compare_key(a, right, b, key)?,
        };
        if order != Ordering::Equal {
            return Ok(order);
        }
    }
    Ok(Ordering::Equal)
}

fn ticks(cell: &Cell) -> Result<Option<i128>> {
    Ok(match cell {
        Cell::Null => None,
        Cell::NegativeInteger(value) | Cell::Timestamp(value) | Cell::Temporal(value) => {
            Some(i128::from(*value))
        }
        Cell::NonnegativeInteger(value) => Some(i128::from(*value)),
        Cell::Date(value) => Some(i128::from(*value)),
        _ => {
            return Err(failed(
                "as-of ordering key is not an admitted exact integer or temporal domain",
            ));
        }
    })
}

struct Candidate {
    time: i128,
    start: i128,
}

fn candidate(
    right: &Batch,
    r: usize,
    left: &Batch,
    l: usize,
    keys: usize,
) -> Result<Option<Candidate>> {
    if !right.equal_prefix(r, left, l, keys - 1, false)? {
        return Ok(None);
    }
    let Some(time) = ticks(&right.raw_cell(r, keys - 1)?)? else {
        return Ok(None);
    };
    let start = if right.key_column(keys).is_some() {
        ticks(&right.raw_cell(r, keys)?)?.unwrap_or(MISSING)
    } else {
        i128::MIN
    };
    Ok(Some(Candidate { time, start }))
}

/// Both resident and native-run lookup use this one selection algorithm.
trait Search {
    fn rows(&self) -> Result<usize>;
    fn compare(
        &mut self,
        position: usize,
        left: &Batch,
        row: usize,
        keys: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Ordering>;
    fn candidate(
        &mut self,
        position: usize,
        left: &Batch,
        row: usize,
        keys: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Candidate>>;
}

struct ResidentSearch<'a> {
    table: &'a Table,
    ordered: Rows<'a>,
}
impl Search for ResidentSearch<'_> {
    fn rows(&self) -> Result<usize> {
        Ok(self.ordered.len())
    }
    fn compare(
        &mut self,
        position: usize,
        left: &Batch,
        row: usize,
        keys: usize,
        _: &NativeExecutionContext<'_>,
    ) -> Result<Ordering> {
        let (right, local) = self.table.locate_batch(self.ordered.at(position))?;
        compare(right, local, left, row, keys)
    }
    fn candidate(
        &mut self,
        position: usize,
        left: &Batch,
        row: usize,
        keys: usize,
        _: &NativeExecutionContext<'_>,
    ) -> Result<Option<Candidate>> {
        let (right, local) = self.table.locate_batch(self.ordered.at(position))?;
        candidate(right, local, left, row, keys)
    }
}

fn bound(
    search: &mut impl Search,
    left: &Batch,
    row: usize,
    keys: usize,
    upper: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<usize> {
    let (mut low, mut high) = (0, search.rows()?);
    while low < high {
        context.check_cancelled()?;
        let middle = low + (high - low) / 2;
        let ordering = search.compare(middle, left, row, keys, context)?;
        if ordering.is_lt() || (upper && ordering.is_eq()) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    Ok(low)
}

fn select(
    options: Options,
    mut starts: Option<&mut Starts>,
    keys: usize,
    left: &Batch,
    row: usize,
    search: &mut impl Search,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<usize>> {
    for key in 0..keys {
        if left.key_is_null(row, key)? {
            return Ok(None);
        }
    }
    let Some(value) = ticks(&left.raw_cell(row, keys - 1)?)? else {
        return Ok(None);
    };
    let backward = if options.direction == Direction::Forward {
        None
    } else {
        bound(
            search,
            left,
            row,
            keys,
            options.allow_exact_matches,
            context,
        )?
        .checked_sub(1)
    };
    let forward = if options.direction == Direction::Backward {
        None
    } else {
        let position = bound(
            search,
            left,
            row,
            keys,
            !options.allow_exact_matches,
            context,
        )?;
        (position < search.rows()?).then_some(position)
    };
    let mut best = None;
    let mut end = backward.map_or(0, |index| index + 1);
    // Every earlier candidate is at least as far away. Stop at a different
    // partition, a null key, or the tolerance boundary. Only validity can
    // reject an otherwise eligible row and leave a prior match possible.
    'backward: while let Some(span) = Span::before(starts.as_deref(), end, value) {
        let mut minimum = MISSING;
        for position in (span.first..span.end).rev() {
            context.check_cancelled()?;
            let Some(right) = search.candidate(position, left, row, keys, context)? else {
                break 'backward;
            };
            let distance = value.abs_diff(right.time);
            if options
                .tolerance
                .is_some_and(|limit| distance > u128::from(limit))
            {
                break 'backward;
            }
            if right.start <= value {
                best = Some((position, distance));
                break 'backward;
            }
            minimum = minimum.min(right.start);
        }
        span.record(starts.as_deref_mut(), minimum);
        end = span.first;
    }
    if let Some(position) = forward
        && let Some(right) = search.candidate(position, left, row, keys, context)?
    {
        let distance = value.abs_diff(right.time);
        if options
            .tolerance
            .is_none_or(|limit| distance <= u128::from(limit))
            && best.is_none_or(|(_, prior)| distance < prior)
        {
            return Ok(Some(position));
        }
    }
    Ok(best.map(|(position, _)| position))
}
