//! A mixed key uses a verified label position and an integer offset.
//! Only the ordinary `RowSet` index can assign a group. The compact slots
//! remember those assignments even when a later dictionary reorders codes.

use super::{
    Batch, Domain, NativeExecutionContext, ReservedVec, Result,
    dictionary::{MAX_EPOCH_DOMAIN_COMPARE_LEN, MAX_EPOCH_DOMAIN_LEN, Snapshot},
    failed,
    integer::Axis,
};
use crate::local_primitives::{
    compound_count_partial::{bucket, string_hash},
    native_capacity::bytes,
    native_numeric_owner::NativeNumericOwner,
    native_relational_keys::{KeyColumn, VariableDomain, dictionary_position, ordinal},
};
use shardloom_exec::live_memory::MemoryLease;
use vortex::mask::Mask;

// One fixed bound per operator. Smaller products fit the batch directory.
// Never retain a reference to a dictionary, its codes or its parent file.
pub(super) struct Directory {
    labels: Snapshot,
    binary: bool,
    axis: Axis,
    buckets: ReservedVec<u32>,
    translate: ReservedVec<u32>,
    groups: ReservedVec<u32>,
    _credit: MemoryLease,
}

pub(super) struct Pair<'a> {
    labels: &'a VariableDomain,
    valid: &'a Mask,
    binary: bool,
    codes: &'a NativeNumericOwner,
    number: &'a NativeNumericOwner,
}

impl<'a> Pair<'a> {
    pub(super) fn bind(batch: &'a Batch) -> Option<Self> {
        let ((KeyColumn::Variable(text), KeyColumn::Numeric(number))
        | (KeyColumn::Numeric(number), KeyColumn::Variable(text))) =
            (batch.key_column(0)?, batch.key_column(1)?)
        else {
            return None;
        };
        let (labels, valid, codes, binary) = text.dict_epoch()?;
        // Only fully admitted domains can be examined before the row
        // visitor. In particular, never inspect borrowed offset tails.
        (matches!(labels, VariableDomain::Views(_))
            && (1..=MAX_EPOCH_DOMAIN_COMPARE_LEN).contains(&labels.len())
            && number.is_integer()
            && labels.len() == valid.len()
            && codes.len() == number.len()
            && codes.len() == batch.array.len()
            && batch.key_column(2).is_none())
        .then_some(Self {
            labels,
            valid,
            binary,
            codes,
            number,
        })
    }

    pub(super) fn admit(
        &self,
        previous: Option<Domain>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Box<Directory>>> {
        if let Some(Domain::Mixed(mut old)) = previous
            && self.binary == old.binary
            && self.labels.len() <= old.translate.values.len()
        {
            old.translate_codes(self, context)?;
            return Ok(Some(old));
        }
        let n = self.labels.len();
        // A full dictionary may span many input pages. Bound the initial
        // product by the observed population as well as the absolute cap.
        let limit = MAX_EPOCH_DOMAIN_LEN.min(self.codes.len().saturating_mul(32));
        if self.codes.len() < 1024 || n > self.codes.len() {
            return Ok(None);
        }
        let Some(axis) = Axis::bounded(self.number, limit / (n + 1), context)? else {
            return Ok(None);
        };
        let slots = (n + 1) * axis.slots;
        if slots <= 512 {
            return Ok(None);
        }
        let capacity = (n * 2).next_power_of_two();
        let state = bytes::<Directory>(1)?;
        let additional = bytes::<u32>(capacity + n + slots)? + state;
        let Some(labels) =
            Snapshot::capture(self.labels, self.valid, self.binary, additional, context)?
        else {
            return Ok(None);
        };
        let memory = context.memory();
        let Some(credit) = memory.try_reserve(state)? else {
            return Ok(None);
        };
        let Some(mut buckets) = ReservedVec::try_with_capacity(memory, capacity)? else {
            return Ok(None);
        };
        let Some(mut translate) = ReservedVec::try_with_capacity(memory, n)? else {
            return Ok(None);
        };
        let Some(mut groups) = ReservedVec::try_with_capacity(memory, slots)? else {
            return Ok(None);
        };
        buckets.values.resize(capacity, 0);
        translate.values.resize(n, 0);
        groups.values.resize(slots, 0);
        let mut directory = Box::new(Directory {
            labels,
            binary: self.binary,
            axis,
            buckets,
            translate,
            groups,
            _credit: credit,
        });
        for code in 0..n {
            if code.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(value) = directory.labels.value(code) {
                let bucket = directory.locate(value, context)?;
                let label = &mut directory.buckets.values[bucket];
                if *label == 0 {
                    *label = u32::try_from(code + 1).expect("bounded dictionary");
                }
                directory.translate.values[code] = *label;
            }
        }
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.mixed_directory_builds += 1;
            counts.key_cache_slots += slots as u64;
        });
        Ok(Some(directory))
    }

    pub(super) fn visit(
        &self,
        directory: &mut Directory,
        context: &NativeExecutionContext<'_>,
        mut resolve: impl FnMut(usize) -> Result<Option<usize>>,
        mut mapping: Option<&mut ReservedVec<usize>>,
    ) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.key_cache_batches += 1;
            counts.mixed_directory_rows += self.codes.len() as u64;
        });
        let numbers = self.number.bind_column();
        self.codes.visit_integer(|row, value| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            // Check every code in row order, even after a cache hit. A
            // validity-masked label and a NULL code share the zero row.
            let code = dictionary_position(value, self.labels.len(), self.valid)?;
            let label = code.map_or(0, |i| directory.translate.values[i]);
            let number = directory.axis.position(ordinal(numbers, row)?);
            let entry = if label == u32::MAX {
                None
            } else {
                number.map(|offset| {
                    &mut directory.groups.values[(label as usize) * directory.axis.slots + offset]
                })
            };
            let group = if let Some(&known) = entry.as_deref()
                && known != 0
            {
                #[cfg(all(test, debug_assertions))]
                super::super::native_relational_observation::record(|counts| {
                    counts.key_cache_hits += 1;
                });
                (known - 1) as usize
            } else {
                let group =
                    resolve(row)?.ok_or_else(|| failed("null-equal group has no ordinal"))?;
                if let Some(slot) = entry
                    && let Some(next) = group.checked_add(1).and_then(|g| u32::try_from(g).ok())
                {
                    *slot = next;
                }
                group
            };
            if let Some(mapping) = &mut mapping {
                mapping.values.push(group);
            }
            Ok(())
        })
    }
}

impl Directory {
    // The table is at most half full. Compare actual bytes on every
    // collision, including empty labels and binary values with embedded NULs.
    fn locate(&self, value: &[u8], context: &NativeExecutionContext<'_>) -> Result<usize> {
        let table = &self.buckets.values;
        let mut slot = bucket(string_hash(value), table.len());
        let mut probes = 0_usize;
        loop {
            let entry = table[slot];
            if entry == 0 || self.labels.value((entry - 1) as usize) == Some(value) {
                return Ok(slot);
            }
            probes += 1;
            if probes.is_multiple_of(256) {
                context.check_cancelled()?;
            }
            slot = (slot + 1) & (table.len() - 1);
        }
    }

    fn translate_codes(
        &mut self,
        pair: &Pair<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        for code in 0..pair.labels.len() {
            if code.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            self.translate.values[code] = if pair.valid.value(code) {
                let value = pair.labels.borrowed_bytes(code)?;
                let bucket = self.locate(value, context)?;
                match self.buckets.values[bucket] {
                    // New labels never alias NULL or a previous occupant.
                    0 => u32::MAX,
                    label => label,
                }
            } else {
                0
            };
        }
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.mixed_label_remaps += pair.labels.len() as u64;
        });
        Ok(())
    }
}
