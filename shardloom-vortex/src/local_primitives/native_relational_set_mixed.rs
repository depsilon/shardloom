//! A mixed key uses a verified label position and an integer offset.
//! Only the ordinary `RowSet` index can assign a group. The compact slots
//! remember those assignments even when later batches reorder or omit codes.

use super::{
    Batch, Domain, NativeExecutionContext, ReservedVec, Result,
    dictionary::{Labels, MAX_EPOCH_DOMAIN_COMPARE_LEN, MAX_EPOCH_DOMAIN_LEN},
    failed,
    integer::Axis,
};
use crate::local_primitives::{
    compound_count_partial::{bucket, string_hash},
    native_capacity::{bytes, has_headroom},
    native_numeric_owner::NativeNumericOwner,
    native_relational_keys::{KeyColumn, VariableDomain, ordinal, visit_dictionary_positions},
};
use shardloom_exec::live_memory::MemoryLease;
use vortex::mask::Mask;

// One fixed bound per operator. Smaller products fit the batch directory.
// Never retain a reference to a dictionary, its codes or its parent file.
pub(super) struct Directory {
    labels: Labels,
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
    codes: Option<&'a NativeNumericOwner>,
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
        let (labels, valid, codes, binary) = text.membership_domain();
        // The complete view domain has passed normal key preparation.
        // Never sample borrowed offset tails or unselected match positions.
        (matches!(labels, VariableDomain::Views(_))
            && number.is_integer()
            && labels.len() == valid.len()
            && codes.map_or(labels.len(), NativeNumericOwner::len) == number.len()
            && number.len() == batch.array.len()
            && (codes.is_none() || (1..=MAX_EPOCH_DOMAIN_COMPARE_LEN).contains(&labels.len()))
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
        if let Some(Domain::Mixed(old)) = previous
            && self.binary == old.binary
            && (self.codes.is_none() || self.labels.len() <= old.translate.values.len())
        {
            context.check_cancelled()?;
            return Ok(Some(old));
        }
        let rows = self.number.len();
        if rows < 1024 {
            return Ok(None);
        }
        context.check_cancelled()?;
        let limit = MAX_EPOCH_DOMAIN_LEN.min(rows.saturating_mul(128));
        let (axis, n, payload) = if self.codes.is_some() {
            let n = self.labels.len();
            if n > rows.saturating_mul(4) {
                return Ok(None);
            }
            let Some(axis) = Axis::bounded(self.number, limit / (n + 1), context)? else {
                return Ok(None);
            };
            if (n + 1) * axis.slots <= 512 {
                return Ok(None);
            }
            let Some(payload) = Labels::payload(self.labels, self.valid, context)? else {
                return Ok(None);
            };
            (axis, n, payload)
        } else {
            let Some((width, sample_capacity)) = self.repeated_labels()? else {
                return Ok(None);
            };
            let Some(axis) = Axis::bounded(self.number, limit / 64, context)? else {
                return Ok(None);
            };
            let n = (limit / axis.slots - 1)
                .min(sample_capacity)
                .min(rows.saturating_mul(2));
            // Keep short, highly repetitive pairs in the inline cache.
            if width <= 12 && (sample_capacity <= 256 || (n + 1) * axis.slots <= 512) {
                return Ok(None);
            }
            (axis, n, n * width.clamp(16, 128))
        };
        let slots = (n + 1) * axis.slots;
        let capacity = (n * 2).next_power_of_two();
        let state = bytes::<Directory>(1)?;
        let additional = bytes::<u32>(capacity + n + slots)? + state;
        let Some(labels) = Labels::reserve(n, payload, additional, context)? else {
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
        let directory = Box::new(Directory {
            labels,
            binary: self.binary,
            axis,
            buckets,
            translate,
            groups,
            _credit: credit,
        });
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.mixed_directory_builds += 1;
            counts.key_cache_slots += slots as u64;
        });
        Ok(Some(directory))
    }

    /// A sample can justify allocating a bounded directory. It cannot
    /// publish a position, prove a value absent or skip any input row.
    fn repeated_labels(&self) -> Result<Option<(usize, usize)>> {
        const SAMPLE: usize = 512;
        let mut prior = [0_u16; SAMPLE];
        let mut repeats = 0;
        let mut width = 0;
        let mut null_seen = false;
        for row in 0..SAMPLE {
            if self.valid.value(row) {
                let value = self.labels.borrowed_bytes(row)?;
                let slot = &mut prior[bucket(string_hash(value), SAMPLE)];
                if *slot != 0 && self.labels.borrowed_bytes(usize::from(*slot) - 1)? == value {
                    repeats += 1;
                }
                *slot = u16::try_from(row + 1).expect("bounded label sample");
                width = width.max(value.len());
            } else {
                repeats += usize::from(null_seen);
                null_seen = true;
            }
        }
        // A small hot vocabulary needs only a few label slots. On less
        // repetitive inputs use the product bound and available credit.
        let capacity = if repeats >= SAMPLE * 3 / 4 {
            (SAMPLE - repeats).max(16) * 2
        } else {
            MAX_EPOCH_DOMAIN_COMPARE_LEN
        };
        Ok((repeats >= SAMPLE / 32).then_some((width, capacity)))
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
            counts.mixed_directory_rows += self.number.len() as u64;
            if self.codes.is_none() {
                counts.mixed_plain_rows += self.number.len() as u64;
            }
        });
        let mut visit = |row, directory: &mut Directory, label: u32, value: Option<i128>| {
            let entry = directory.entry(label, value, context)?;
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
        };
        if let Some(codes) = self.codes {
            // Positions belong to this batch alone. In particular a selection
            // can leave a large dictionary intact while retaining few codes.
            // Reuse the storage, never the preceding code assignments.
            directory.translate.values[..self.labels.len()].fill(0);
            let numbers = self.number.bind_column();
            visit_dictionary_positions(
                codes,
                self.labels.len(),
                self.valid,
                context.cancellation(),
                |row, position| {
                    // Both a NULL code and a code pointing at NULL use zero.
                    let label = match position {
                        Some(code) => directory.translated_label(self, code)?,
                        None => 0,
                    };
                    visit(row, directory, label, ordinal(numbers, row)?)
                },
            )
        } else {
            self.number.visit_integer(|row, value| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let label = if self.valid.value(row) {
                    directory.label(self, row)?
                } else {
                    0
                };
                visit(row, directory, label, value)
            })
        }
    }
}

impl Directory {
    /// The same exact bytes identify a label whether a reader supplies
    /// codes or views. Long probe chains and excess labels use the
    /// ordinary full key. No hash or sample establishes identity.
    fn label(&mut self, pair: &Pair<'_>, index: usize) -> Result<u32> {
        debug_assert!(pair.valid.value(index));
        let value = pair.labels.borrowed_bytes(index)?;
        let Some(slot) = self.label_slot(value) else {
            return Ok(u32::MAX);
        };
        let position = self.buckets.values[slot];
        if position != 0 {
            return Ok(position);
        }
        let Some(new) = self.labels.append(value) else {
            return Ok(u32::MAX);
        };
        self.buckets.values[slot] = new;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.mixed_stored_labels += 1;
        });
        Ok(new)
    }

    fn label_slot(&self, value: &[u8]) -> Option<usize> {
        let table = &self.buckets.values;
        let mut slot = bucket(string_hash(value), table.len());
        for _ in 0..32 {
            let position = table[slot];
            if position == 0 || self.labels.value(position) == value {
                return Some(slot);
            }
            slot = (slot + 1) & (table.len() - 1);
        }
        None
    }

    /// Match bytes once per label. Aligned integer axes then identify pairs
    /// exactly, including the independent NULL row and NULL column. A hole in
    /// either directory proves nothing and needs the ordinary membership index.
    pub(super) fn match_groups(
        &self,
        source: &Self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ReservedVec<usize>>> {
        let width = self.axis.slots;
        if self.binary != source.binary
            || self.axis != source.axis
            || rows < 512
            || (source.labels.len() + 1) * width > rows.saturating_mul(4)
            || !has_headroom(context.memory(), bytes::<usize>(rows)?)
        {
            return Ok(None);
        }
        let Some(mut mapping) = ReservedVec::try_with_capacity(context.memory(), rows)? else {
            return Ok(None);
        };
        mapping.values.resize(rows, usize::MAX);
        let mut hits = 0;
        for label in 0..=source.labels.len() {
            if label.is_multiple_of(256) {
                context.check_cancelled()?;
            }
            let target = if label == 0 {
                0
            } else {
                let position =
                    u32::try_from(label).map_err(|_| failed("mixed label position overflow"))?;
                let Some(slot) = self.label_slot(source.labels.value(position)) else {
                    continue;
                };
                let position = self.buckets.values[slot];
                if position == 0 {
                    continue;
                }
                position as usize
            };
            let from = &source.groups.values[label * width..][..width];
            let to = &self.groups.values[target * width..][..width];
            for (offset, (&local, &global)) in from.iter().zip(to).enumerate() {
                if offset.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if local != 0 && global != 0 {
                    mapping.values[(local - 1) as usize] = (global - 1) as usize;
                    hits += 1;
                }
            }
        }
        Ok((hits > 0).then_some(mapping))
    }

    /// The caller has checked both the code and its value's validity.
    /// Stored labels start at one. A full dictionary returns MAX, which
    /// still sends each row to the exact index, even on a cache hit.
    #[inline]
    fn translated_label(&mut self, pair: &Pair<'_>, code: usize) -> Result<u32> {
        let known = self.translate.values[code];
        if known != 0 {
            return Ok(known);
        }
        let label = self.label(pair, code)?;
        debug_assert_ne!(label, 0);
        self.translate.values[code] = label;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.mixed_label_remaps += 1;
        });
        Ok(label)
    }

    #[inline]
    fn entry(
        &mut self,
        label: u32,
        value: Option<i128>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<&mut u32>> {
        if label == u32::MAX {
            return Ok(None);
        }
        let offset = if let Some(offset) = self.axis.position(value) {
            offset
        } else {
            if !self.widen(value.expect("NULL has a reserved slot"), context)? {
                return Ok(None);
            }
            self.axis.position(value).expect("expanded integer domain")
        };
        Ok(Some(
            &mut self.groups.values[(label as usize) * self.axis.slots + offset],
        ))
    }

    #[cold]
    fn widen(&mut self, value: i128, context: &NativeExecutionContext<'_>) -> Result<bool> {
        let rows = self.translate.values.len() + 1;
        let Some((next, shift)) = self.axis.extend(value, MAX_EPOCH_DOMAIN_LEN / rows) else {
            return Ok(false);
        };
        let slots = rows * next.slots;
        if !has_headroom(context.memory(), bytes::<u32>(slots)?) {
            return Ok(false);
        }
        let Some(mut replacement) = ReservedVec::try_with_capacity(context.memory(), slots)? else {
            return Ok(false);
        };
        replacement.values.resize(slots, 0);
        for (row, old) in self.groups.values.chunks_exact(self.axis.slots).enumerate() {
            if row.is_multiple_of(256) {
                context.check_cancelled()?;
            }
            let start = row * next.slots;
            replacement.values[start] = old[0];
            let base = start + 1 + shift;
            replacement.values[base..base + old.len() - 1].copy_from_slice(&old[1..]);
        }
        self.axis = next;
        self.groups = replacement;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.mixed_axis_extensions += 1;
        });
        Ok(true)
    }
}
