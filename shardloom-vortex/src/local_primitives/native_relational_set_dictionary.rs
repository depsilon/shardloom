//! Dictionary code reuse during exact row membership. Only a bounded owned
//! snapshot can carry slot identities across input batches.

use super::{NativeExecutionContext, ReservedVec, Result, failed};
use crate::local_primitives::{
    native_capacity::bytes, native_numeric_owner::NativeNumericOwner,
    native_relational_keys::VariableDomain, vortex_error,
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

/// Owned snapshot of a small dictionary domain under the operator memory pool;
/// retains zero input `ArrayRef`, `BufferHandle`, or `MemoryLease` aliases.
struct Snapshot {
    offsets: ReservedVec<u32>,
    bytes: ReservedVec<u8>,
    valid_words: ReservedVec<u64>,
    domain_len: usize,
    binary: bool,
}

impl Snapshot {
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
                let start = self.offsets.values[idx] as usize;
                let end = self.offsets.values[idx + 1] as usize;
                if domain.borrowed_bytes(idx)? != &self.bytes.values[start..end] {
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
        if len <= MAX_EPOCH_DOMAIN_COMPARE_LEN {
            return Self::with_snapshot(domain, valid, binary, context);
        }
        let memory = context.memory().snapshot();
        let available = memory.limit_bytes.saturating_sub(memory.reserved_bytes);
        if len > rows || bytes::<u32>(len)? > available / 16 {
            return Ok(None);
        }
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), len)? else {
            return Ok(None);
        };
        slots.values.resize(len, u32::MAX);
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.key_transient_domain_slots += len as u64;
        });
        Ok(Some(Self {
            snapshot: None,
            slots,
            null_group: None,
        }))
    }

    pub(super) fn into_reusable(self) -> Option<Self> {
        self.snapshot.is_some().then_some(self)
    }

    fn with_snapshot(
        domain: &VariableDomain,
        valid: &Mask,
        binary: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let domain_len = domain.len();
        let word_len = domain_len.div_ceil(64);
        let Some(offsets_len) = domain_len.checked_add(1) else {
            return Ok(None);
        };
        let mut total_bytes = 0_usize;
        for idx in 0..domain_len {
            if idx.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if valid.value(idx) {
                let Some(next) = total_bytes.checked_add(domain.borrowed_bytes(idx)?.len()) else {
                    return Ok(None);
                };
                total_bytes = next;
            }
        }
        if u32::try_from(total_bytes).is_err() {
            return Ok(None);
        }
        let offsets_bytes = bytes::<u32>(offsets_len)?;
        let payload_bytes = bytes::<u8>(total_bytes)?;
        let valid_bytes = bytes::<u64>(word_len)?;
        let slot_bytes = bytes::<u32>(domain_len)?;
        let needed = offsets_bytes
            .checked_add(payload_bytes)
            .and_then(|total| total.checked_add(valid_bytes))
            .and_then(|total| total.checked_add(slot_bytes));
        let snapshot = context.memory().snapshot();
        let available = snapshot.limit_bytes.saturating_sub(snapshot.reserved_bytes);
        if needed.is_none_or(|total| total > available / 16) {
            return Ok(None);
        }
        let Some(mut offsets) = ReservedVec::try_with_capacity(context.memory(), offsets_len)?
        else {
            return Ok(None);
        };
        let Some(mut bytes_buf) = ReservedVec::try_with_capacity(context.memory(), total_bytes)?
        else {
            return Ok(None);
        };
        let Some(mut valid_words) = ReservedVec::try_with_capacity(context.memory(), word_len)?
        else {
            return Ok(None);
        };
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), domain_len)? else {
            return Ok(None);
        };
        for word_idx in 0..word_len {
            valid_words
                .values
                .push(mask_word(valid, domain_len, word_idx));
        }
        offsets.values.push(0);
        for idx in 0..domain_len {
            if idx.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if valid.value(idx) {
                bytes_buf
                    .values
                    .extend_from_slice(domain.borrowed_bytes(idx)?);
            }
            let end = u32::try_from(bytes_buf.values.len())
                .map_err(|_| failed("epoch domain bytes overflow"))?;
            offsets.values.push(end);
        }
        slots.values.resize(domain_len, u32::MAX);
        Ok(Some(Self {
            snapshot: Some(Snapshot {
                offsets,
                bytes: bytes_buf,
                valid_words,
                domain_len,
                binary,
            }),
            slots,
            null_group: None,
        }))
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
        codes.visit_integer(|row, value| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let code = match value {
                None => None,
                Some(value) => {
                    let code = usize::try_from(value).map_err(vortex_error)?;
                    if code >= self.slots.values.len() {
                        return Err(super::super::native_relational_keys::failed(
                            "dictionary code exceeds its value domain",
                        ));
                    }
                    valid.value(code).then_some(code)
                }
            };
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
        })
    }
}
