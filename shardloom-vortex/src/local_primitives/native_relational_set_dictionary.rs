//! Dictionary code reuse during exact row membership. Only a bounded owned
//! snapshot can carry slot identities across input batches.

use super::{NativeExecutionContext, ReservedVec, Result, failed};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_numeric_owner::NativeNumericOwner,
    native_relational_keys::{VariableDomain, visit_dictionary_positions},
};
use vortex::mask::Mask;

pub(super) const MAX_EPOCH_DOMAIN_LEN: usize = 262_144;
pub(super) const MAX_EPOCH_DOMAIN_COMPARE_LEN: usize = 8_192;

fn mask_word(valid: &Mask, domain_len: usize, word_idx: usize) -> u64 {
    let base = word_idx * 64;
    let bits = (domain_len - base).min(64);
    let mut word = 0_u64;
    for bit in 0..bits {
        if valid.value(base + bit) {
            word |= 1_u64 << bit;
        }
    }
    word
}

/// Alignment-free label bytes. Both dictionary snapshots and mixed
/// keys own only the bytes they keep, independent of any input buffer.
pub(super) struct Labels {
    offsets: ReservedVec<u32>,
    bytes: ReservedVec<u8>,
}

impl Labels {
    pub(super) fn payload(
        domain: &VariableDomain,
        valid: &Mask,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        let mut total = 0_usize;
        for idx in 0..domain.len() {
            if idx.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if valid.value(idx) {
                let Some(next) = total.checked_add(domain.borrowed_bytes(idx)?.len()) else {
                    return Ok(None);
                };
                total = next;
            }
        }
        Ok(u32::try_from(total).is_ok().then_some(total))
    }

    pub(super) fn reserve(
        count: usize,
        payload: usize,
        additional: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let Some(entries) = count.checked_add(1) else {
            return Ok(None);
        };
        let needed = bytes::<u32>(entries)?
            .checked_add(bytes::<u8>(payload)?)
            .and_then(|total| total.checked_add(additional));
        let memory = context.memory();
        if needed.is_none_or(|total| !has_headroom(memory, total)) {
            return Ok(None);
        }
        let Some(mut offsets) = ReservedVec::try_with_capacity(memory, entries)? else {
            return Ok(None);
        };
        let Some(bytes) = ReservedVec::try_with_capacity(memory, payload)? else {
            return Ok(None);
        };
        offsets.values.push(0);
        Ok(Some(Self { offsets, bytes }))
    }

    /// One-based positions leave zero free for NULL. Never reallocate
    /// for a new value outside the admitted domain.
    pub(super) fn append(&mut self, value: &[u8]) -> Option<u32> {
        let end = self.bytes.values.len().checked_add(value.len())?;
        if self.offsets.values.len() == self.offsets.values.capacity()
            || end > self.bytes.values.capacity()
        {
            return None;
        }
        let position = u32::try_from(self.offsets.values.len()).ok()?;
        let end = u32::try_from(end).ok()?;
        self.bytes.values.extend_from_slice(value);
        self.offsets.values.push(end);
        Some(position)
    }

    pub(super) fn len(&self) -> usize {
        self.offsets.values.len() - 1
    }

    pub(super) fn value(&self, position: u32) -> &[u8] {
        let end = position as usize;
        let offsets = &self.offsets.values;
        &self.bytes.values[offsets[end - 1] as usize..offsets[end] as usize]
    }
}

struct Snapshot {
    labels: Labels,
    valid_words: ReservedVec<u64>,
    domain_len: usize,
    binary: bool,
}

impl Snapshot {
    fn capture(
        domain: &VariableDomain,
        valid: &Mask,
        binary: bool,
        additional: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let domain_len = domain.len();
        let word_len = domain_len.div_ceil(64);
        let Some(payload) = Labels::payload(domain, valid, context)? else {
            return Ok(None);
        };
        let Some(required) = bytes::<u64>(word_len)?.checked_add(additional) else {
            return Ok(None);
        };
        let Some(mut labels) = Labels::reserve(domain_len, payload, required, context)? else {
            return Ok(None);
        };
        let Some(mut valid_words) = ReservedVec::try_with_capacity(context.memory(), word_len)?
        else {
            return Ok(None);
        };
        for word_idx in 0..word_len {
            valid_words
                .values
                .push(mask_word(valid, domain_len, word_idx));
        }
        for idx in 0..domain_len {
            if idx.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let value = if valid.value(idx) {
                domain.borrowed_bytes(idx)?
            } else {
                &[]
            };
            labels
                .append(value)
                .ok_or_else(|| failed("epoch domain bytes overflow"))?;
        }
        Ok(Some(Self {
            labels,
            valid_words,
            domain_len,
            binary,
        }))
    }

    fn matches(
        &self,
        domain: &VariableDomain,
        valid: &Mask,
        binary: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if self.domain_len != domain.len() || self.binary != binary {
            return Ok(false);
        }
        for (word_idx, &expected) in self.valid_words.values.iter().enumerate() {
            if mask_word(valid, self.domain_len, word_idx) != expected {
                return Ok(false);
            }
        }
        for idx in 0..self.domain_len {
            if idx.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if (self.valid_words.values[idx >> 6] >> (idx & 63)) & 1 != 0 {
                let position = u32::try_from(idx + 1).expect("bounded dictionary");
                if domain.borrowed_bytes(idx)? != self.labels.value(position) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// Slots are local to one dictionary unless an exact snapshot is retained.
pub(super) struct EpochDomainMap {
    snapshot: Option<Snapshot>,
    slots: ReservedVec<u32>,
    null_group: Option<usize>,
}

impl EpochDomainMap {
    pub(super) fn admit(
        previous: Option<Self>,
        domain: &VariableDomain,
        valid: &Mask,
        binary: bool,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let len = domain.len();
        if domain.is_empty() || len > MAX_EPOCH_DOMAIN_LEN {
            return Ok(None);
        }
        if let Some(old) = previous
            && let Some(snapshot) = &old.snapshot
            && snapshot.matches(domain, valid, binary, context)?
        {
            return Ok(Some(old));
        }
        // Release a changed epoch before checking headroom for its successor.
        let snapshot = if len <= MAX_EPOCH_DOMAIN_COMPARE_LEN {
            let Some(snapshot) =
                Snapshot::capture(domain, valid, binary, bytes::<u32>(len)?, context)?
            else {
                return Ok(None);
            };
            Some(snapshot)
        } else if len > rows || !has_headroom(context.memory(), bytes::<u32>(len)?) {
            return Ok(None);
        } else {
            None
        };
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), len)? else {
            return Ok(None);
        };
        slots.values.resize(len, u32::MAX);
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            if snapshot.is_none() {
                counts.key_transient_domain_slots += len as u64;
            }
        });
        Ok(Some(Self {
            snapshot,
            slots,
            null_group: None,
        }))
    }

    pub(super) fn into_reusable(self) -> Option<Self> {
        self.snapshot.is_some().then_some(self)
    }

    /// Probe distinct codes through the original-width owner. Resolve a miss by
    /// comparing the complete key in the same index as every other set input.
    pub(super) fn visit(
        &mut self,
        codes: &NativeNumericOwner,
        valid: &Mask,
        nulls_equal: bool,
        context: &NativeExecutionContext<'_>,
        mut resolve: impl FnMut(usize) -> Result<Option<usize>>,
        mut mapping: Option<&mut ReservedVec<usize>>,
    ) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.key_cache_batches += 1;
        });
        visit_dictionary_positions(
            codes,
            self.slots.values.len(),
            valid,
            context.cancellation(),
            |row, code| {
                let known = match code {
                    Some(code) => {
                        let slot = self.slots.values[code];
                        (slot != u32::MAX).then_some(slot as usize)
                    }
                    None if nulls_equal => self.null_group,
                    None => return Ok(()),
                };
                let group = if let Some(group) = known {
                    #[cfg(all(test, debug_assertions))]
                    super::super::native_relational_observation::record(|counts| {
                        counts.key_cache_hits += 1;
                    });
                    group
                } else {
                    let Some(group) = resolve(row)? else {
                        return Ok(());
                    };
                    if let Some(code) = code {
                        if let Ok(slot) = u32::try_from(group)
                            && slot != u32::MAX
                        {
                            self.slots.values[code] = slot;
                        }
                    } else {
                        self.null_group = Some(group);
                    }
                    group
                };
                if let Some(mapping) = &mut mapping {
                    mapping.values.push(group);
                }
                Ok(())
            },
        )
    }
}
