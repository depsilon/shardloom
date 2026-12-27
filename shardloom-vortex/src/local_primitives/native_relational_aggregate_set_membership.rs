// SPDX-License-Identifier: Apache-2.0
//! Count two filtered sets in one key space. Each 64-key block stores
//! the evidence for both sides. Combining worker summaries is a pair
//! of bitwise unions, even when matching rows never share a batch.

use super::{
    ArrayRef, KeyColumn, NativeExecutionContext, PType, ReservedVec, Result, failed,
    integer_distinct::key, keys, logical_field_from_native_array, update_count,
};
use crate::{
    local_primitives::{
        native_relational_expression::Expression,
        scalar_distinct_partitions::{bucket, hash_u64},
    },
    native_mask::mask_bit_word,
    relational_query::VortexRelationalSetKind as Kind,
};
use shardloom_exec::live_memory::LiveMemoryPool;
use std::sync::Arc;

#[cfg(test)]
#[path = "native_relational_aggregate_set_membership_tests.rs"]
mod tests;

pub(in crate::local_primitives) struct SetCount {
    pub(in crate::local_primitives) key: String,
    pub(in crate::local_primitives) ptype: PType,
    pub(in crate::local_primitives) kind: Kind,
    pub(in crate::local_primitives) count_null: bool,
    pub(in crate::local_primitives) left: Expression,
    pub(in crate::local_primitives) right: Expression,
}

#[derive(Clone, Copy, Default)]
struct Word {
    index: u64,
    left: u64,
    right: u64,
}

impl Word {
    fn empty(self) -> bool {
        self.left | self.right == 0
    }

    fn count(self, kind: Kind) -> u64 {
        let bits = match kind {
            Kind::Intersect => self.left & self.right,
            Kind::Except => self.left & !self.right,
            Kind::UnionDistinct => self.left | self.right,
            Kind::UnionAll => unreachable!("multiplicities bypass membership"),
        };
        u64::from(bits.count_ones())
    }

    fn combine(&mut self, other: Self, kind: Kind, count: &mut u64) -> Result<()> {
        // EXCEPT can lose members when a later right range arrives.
        let before = self.count(kind);
        self.left |= other.left;
        self.right |= other.right;
        *count = count
            .checked_sub(before)
            .ok_or_else(|| failed("set count underflow"))?;
        update_count(count, self.count(kind))
    }
}

pub(super) struct State {
    plan: Arc<SetCount>,
    words: ReservedVec<Word>,
    used: usize,
    nulls: Word,
    count: u64,
}

impl State {
    pub(super) fn new(plan: &Arc<SetCount>, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            plan: Arc::clone(plan),
            words: ReservedVec::new(memory)?,
            used: 0,
            nulls: Word::default(),
            count: 0,
        })
    }

    fn find(words: &[Word], index: u64, context: &NativeExecutionContext<'_>) -> Result<usize> {
        let mut slot = bucket(hash_u64(index), words.len());
        let mut probes = 0_usize;
        while !words[slot].empty() && words[slot].index != index {
            probes += 1;
            if probes.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            slot = (slot + 1) & (words.len() - 1);
        }
        Ok(slot)
    }

    fn grow(&mut self, context: &NativeExecutionContext<'_>) -> Result<()> {
        let capacity = self
            .words
            .values
            .len()
            .max(8)
            .checked_mul(2)
            .ok_or_else(|| failed("set membership extent overflow"))?;
        let mut next = ReservedVec::with_capacity(context.memory(), capacity)?;
        for base in (0..capacity).step_by(1024) {
            context.check_cancelled()?;
            next.values
                .resize((base + 1024).min(capacity), Word::default());
        }
        for (i, word) in self.words.values.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if !word.empty() {
                let slot = Self::find(&next.values, word.index, context)?;
                next.values[slot] = *word;
            }
        }
        self.words = next;
        Ok(())
    }

    fn insert(&mut self, word: Word, context: &NativeExecutionContext<'_>) -> Result<()> {
        if self.words.values.is_empty() {
            self.grow(context)?;
        }
        let mut slot = Self::find(&self.words.values, word.index, context)?;
        if self.words.values[slot].empty() {
            if self.used >= self.words.values.len() / 2 {
                self.grow(context)?;
                slot = Self::find(&self.words.values, word.index, context)?;
            }
            self.words.values[slot].index = word.index;
            self.used += 1;
        }
        self.words.values[slot].combine(word, self.plan.kind, &mut self.count)
    }

    pub(super) fn consume(
        &mut self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        let left = self.plan.left.filter_mask(input, context)?;
        let right = self.plan.right.filter_mask(input, context)?;
        if left.len() != input.len() || right.len() != input.len() {
            return Err(failed("set filter extent changed"));
        }
        let column = logical_field_from_native_array(input, &self.plan.key)?;
        let KeyColumn::Numeric(values) = keys(&column, context)? else {
            return Err(failed("set count requires integer values"));
        };
        if values.ptype() != self.plan.ptype || values.len() != input.len() {
            return Err(failed("set count key type or extent changed"));
        }
        vortex::array::match_each_integer_ptype!(values.ptype(), |T| {
            self.consume_words(
                values.primitive().as_slice::<T>(),
                values.validity(),
                &left,
                &right,
                context,
            )
        })
    }

    fn consume_words<T: Copy + Into<i128>>(
        &mut self,
        values: &[T],
        valid: &vortex::mask::Mask,
        left: &vortex::mask::Mask,
        right: &vortex::mask::Mask,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        let mut pending = Word::default();
        for start in (0..values.len()).step_by(64) {
            if start.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let end = (start + 64).min(values.len());
            let a = mask_bit_word(left, start, end);
            let b = mask_bit_word(right, start, end);
            if a | b == 0 {
                continue;
            }
            let present = mask_bit_word(valid, start, end);
            if self.plan.kind == Kind::UnionAll {
                let mask = if self.plan.count_null {
                    u64::MAX
                } else {
                    present
                };
                update_count(
                    &mut self.count,
                    u64::from((a & mask).count_ones() + (b & mask).count_ones()),
                )?;
                continue;
            }
            if self.plan.count_null && (a | b) & !present != 0 {
                self.nulls.combine(
                    Word {
                        index: 0,
                        left: u64::from(a & !present != 0),
                        right: u64::from(b & !present != 0),
                    },
                    self.plan.kind,
                    &mut self.count,
                )?;
            }
            let mut live = (a | b) & present;
            while live != 0 {
                let row = start + live.trailing_zeros() as usize;
                let selected = live & live.wrapping_neg();
                live &= live - 1;
                let l = u64::from(a & selected != 0);
                let r = u64::from(b & selected != 0);
                let code = key(values[row].into(), self.plan.ptype)?;
                let index = code >> 6;
                if pending.index != index {
                    if !pending.empty() {
                        self.insert(pending, context)?;
                    }
                    pending = Word {
                        index,
                        ..Word::default()
                    };
                }
                pending.left |= l << (code & 63);
                pending.right |= r << (code & 63);
            }
        }
        if !pending.empty() {
            self.insert(pending, context)?;
        }
        context.check_cancelled()?;
        Ok(self.count)
    }

    pub(super) fn merge(
        &mut self,
        other: &Self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        context.check_cancelled()?;
        if !Arc::ptr_eq(&self.plan, &other.plan) {
            return Err(failed("set counts have different bindings"));
        }
        if self.plan.kind == Kind::UnionAll {
            update_count(&mut self.count, other.count)?;
        } else {
            self.nulls
                .combine(other.nulls, self.plan.kind, &mut self.count)?;
            for (i, word) in other.words.values.iter().enumerate() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if !word.empty() {
                    self.insert(*word, context)?;
                }
            }
        }
        Ok(self.count)
    }
}
