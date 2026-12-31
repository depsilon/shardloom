//! Intersect TRUE words only at a filter boundary. Each child still sees
//! every required row, including rows rejected by a preceding segment.
//! Projected Booleans keep their independent FALSE and NULL information.

use super::{
    ArrayRef, BinaryOp, ColumnKind, ColumnOwner, ComparisonOp, Expression, Instruction, Kind,
    MAX_COLUMNS, Mask, NativeExecutionContext, Recipe, Result, tail_mask,
};
use crate::native_mask::{pack_with, read_bit_word};
use vortex::array::memory::HostMemorySessionExt as _;

struct Segments<'a> {
    parts: [Option<&'a Recipe>; MAX_COLUMNS],
    count: usize,
    decimals: usize,
}

impl<'a> Segments<'a> {
    fn append(&mut self, expression: &'a Expression, depth: usize) -> Option<()> {
        if depth == MAX_COLUMNS || self.count == MAX_COLUMNS || expression.reuse_output.is_some() {
            return None;
        }
        // An already prepared subtree must bind its owners as a unit.
        // Do not cross a lazy arm, an unbound cast or a strict float.
        if let Some(recipe) = expression.filter_recipe() {
            for column in recipe.columns[..recipe.column_count].iter().flatten() {
                // A required intermediate normally rejects a live NULL
                // before the parent AND observes it.
                if column.nullable && !expression.dtype.is_nullable() {
                    return None;
                }
                match column.kind {
                    ColumnKind::Float => return None,
                    ColumnKind::Decimal(_) => self.decimals += 1,
                    _ => {}
                }
            }
            self.parts[self.count] = Some(recipe);
            self.count += 1;
            return Some(());
        }
        let Kind::Binary(left, BinaryOp::And, right) = &expression.kind else {
            return None;
        };
        if expression.dtype.is_nullable() != (left.dtype.is_nullable() || right.dtype.is_nullable())
        {
            return None;
        }
        self.append(left, depth + 1)?;
        self.append(right, depth + 1)
    }
}

pub(in super::super) fn ordered_mask(
    expression: &Expression,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Mask>> {
    if !matches!(expression.kind, Kind::Binary(_, BinaryOp::And, _)) {
        return Ok(None);
    }
    let mut terms = Segments {
        parts: [None; MAX_COLUMNS],
        count: 0,
        decimals: 0,
    };
    if terms.append(expression, 0).is_none() || terms.decimals < 2 {
        return Ok(None);
    }
    context.check_cancelled()?;
    let mask = pack_with(
        input.len(),
        &context.native_session().host_allocator(),
        super::super::vortex_error,
        |bytes| {
            for (part, recipe) in terms.parts[..terms.count].iter().flatten().enumerate() {
                let owners = recipe.prepare_owners(input, context)?;
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.predicate_ordered_segments += 1;
                });
                recipe.fill_selection(&owners, bytes, input.len(), part == 0, context)?;
            }
            Ok(())
        },
    )?;
    context.check_cancelled()?;
    Ok(Some(mask))
}

/// The compiler has already reversed literal-first comparisons and
/// converted both literals exactly to this single column's scale.
struct Bounds<'a> {
    owner: &'a super::DecimalColumn,
    low: i128,
    high: i128,
}

impl Recipe {
    pub(super) fn fill_selection(
        &self,
        owners: &[Option<ColumnOwner>; MAX_COLUMNS],
        bytes: &mut [u8],
        rows: usize,
        first: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut write = |start: usize, end: usize, yes: u64| {
            context.check_cancelled()?;
            let bits = &mut bytes[start / 8..end.div_ceil(8)];
            let active = if first {
                tail_mask(end - start)
            } else {
                read_bit_word(bits, 0, 0, end - start)
            };
            bits.copy_from_slice(&(active & yes).to_le_bytes()[..bits.len()]);
            Ok(())
        };
        if let Some(bounds) = self.decimal_bounds(owners) {
            return bounds
                .owner
                .matching_words(|v| bounds.low <= v && v <= bounds.high, write);
        }
        let policy = context.float_policy();
        for start in (0..rows).step_by(64) {
            let end = rows.min(start.saturating_add(64));
            let truth = self.block(owners, start, end, policy)?;
            write(start, end, truth.yes)?;
        }
        Ok(())
    }

    fn decimal_bounds<'a>(
        &self,
        owners: &'a [Option<ColumnOwner>; MAX_COLUMNS],
    ) -> Option<Bounds<'a>> {
        if self.column_count != 1 {
            return None;
        }
        let Some(ColumnOwner::Decimal(owner)) = owners[0].as_ref() else {
            return None;
        };
        let mut range = Bounds {
            owner,
            low: i128::MIN,
            high: i128::MAX,
        };
        match self.instructions[self.root] {
            Instruction::And(a, b) => {
                range.include(self.instructions[usize::from(a)])?;
                range.include(self.instructions[usize::from(b)])?;
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.predicate_paired_bounds += 1;
                });
            }
            other => range.include(other)?,
        }
        Some(range)
    }
}

impl Bounds<'_> {
    fn include(&mut self, term: Instruction) -> Option<()> {
        let Instruction::CompareDecimal {
            column: 0,
            op,
            coefficient,
        } = term
        else {
            return None;
        };
        match op {
            ComparisonOp::Lt => self.high = self.high.min(coefficient.checked_sub(1)?),
            ComparisonOp::LtEq => self.high = self.high.min(coefficient),
            ComparisonOp::Gt => self.low = self.low.max(coefficient.checked_add(1)?),
            ComparisonOp::GtEq => self.low = self.low.max(coefficient),
            ComparisonOp::Eq => {
                self.low = self.low.max(coefficient);
                self.high = self.high.min(coefficient);
            }
            ComparisonOp::NotEq => return None,
        }
        Some(())
    }
}
