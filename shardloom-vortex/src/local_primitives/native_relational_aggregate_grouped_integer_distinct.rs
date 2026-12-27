// SPDX-License-Identifier: Apache-2.0
//! Exact grouped integer cardinality. Local ordinals never cross a range
//! boundary. Rebind each occupied block once, then union the full mask.

use super::{
    GroupOrdinals, KeyColumn, NativeExecutionContext, PType, Result, failed,
    integer_distinct::key,
    membership_blocks::{Block, Directory},
};
use crate::local_primitives::scalar_distinct_partitions::hash_u64;
use shardloom_exec::live_memory::LiveMemoryPool;

#[derive(Clone, Copy, Default)]
struct Word {
    group: usize,
    index: u64,
    bits: u64,
}

impl Block for Word {
    fn empty(self) -> bool {
        self.bits == 0
    }

    fn hash(self) -> u64 {
        hash_u64(self.index ^ (self.group as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))
    }

    fn matches(self, other: Self) -> bool {
        self.group == other.group && self.index == other.index
    }

    fn vacant(self) -> Self {
        Self { bits: 0, ..self }
    }
}

pub(super) struct GroupedSet {
    ptype: PType,
    words: Directory<Word>,
}

impl GroupedSet {
    pub(super) fn new(ptype: PType, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            ptype,
            words: Directory::new(memory)?,
        })
    }

    #[inline]
    fn insert(&mut self, word: Word, context: &NativeExecutionContext<'_>) -> Result<u64> {
        let target = self.words.entry(word, context)?;
        let added = word.bits & !target.bits;
        target.bits |= word.bits;
        Ok(u64::from(added.count_ones()))
    }

    pub(super) fn consume(
        &mut self,
        values: &KeyColumn,
        ordinals: &GroupOrdinals<'_>,
        context: &NativeExecutionContext<'_>,
        mut add: impl FnMut(usize, u64) -> Result<()>,
    ) -> Result<()> {
        context.check_cancelled()?;
        let KeyColumn::Numeric(values) = values else {
            return Err(failed("grouped integer distinct requires numeric storage"));
        };
        if values.ptype() != self.ptype {
            return Err(failed("grouped integer distinct input type changed"));
        }
        ordinals.visit_integer(values, None, context, |group, value| {
            let code = key(value, self.ptype)?;
            let word = Word {
                group,
                index: code >> 6,
                bits: 1 << (code & 63),
            };
            let added = self.insert(word, context)?;
            if added != 0 {
                add(group, added)?;
            }
            Ok(())
        })?;
        context.check_cancelled()
    }

    pub(super) fn merge(
        &mut self,
        source: &Self,
        group_mapping: &[usize],
        context: &NativeExecutionContext<'_>,
        mut add: impl FnMut(usize, u64) -> Result<()>,
    ) -> Result<()> {
        if self.ptype != source.ptype {
            return Err(failed("grouped integer distinct domains cannot merge"));
        }
        source.words.visit(context, |word| {
            let group = *group_mapping
                .get(word.group)
                .ok_or_else(|| failed("distinct source group ordinal exceeds merge map"))?;
            let added = self.insert(Word { group, ..word }, context)?;
            if added != 0 {
                add(group, added)?;
            }
            Ok(())
        })
    }
}
