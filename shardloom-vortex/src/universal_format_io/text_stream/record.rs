//! Resolve duplicate names before discovery, projection or typed coercion.

use super::{HashMap, Result, ScalarValue, TextFieldCoercion};

/// Belongs to one discovery pass or one reader. Its monotonically increasing
/// record ordinal lets a bound name reuse its slot without clearing the whole
/// schema for sparse rows.
#[derive(Default)]
pub(super) struct Occurrence(Option<(usize, usize)>);

impl Occurrence {
    pub(super) fn position(&mut self, record: usize, next: usize) -> usize {
        if let Some((row, slot)) = self.0
            && row == record
        {
            return slot;
        }
        self.0 = Some((record, next));
        next
    }
}

/// Resolve a completely parsed record before schema observation or coercion.
/// Later duplicate values replace earlier values while first-name order stays
/// stable. Parsing and validation of discarded syntax remain the decoder's duty.
#[must_use]
pub fn resolve_record_fields(fields: Vec<(String, ScalarValue)>) -> Vec<(String, ScalarValue)> {
    resolve(fields, |_, _| None)
}

pub(super) fn decode(
    fields: Vec<(String, ScalarValue)>,
    coerce: Option<&TextFieldCoercion>,
    bound: impl FnMut(&str, usize) -> Option<usize>,
) -> Result<Vec<(String, ScalarValue)>> {
    let mut fields = resolve(fields, bound);
    if let Some(coerce) = coerce {
        for (name, value) in &mut fields {
            let raw = std::mem::replace(value, ScalarValue::Null);
            *value = coerce(name, raw)?;
        }
    }
    Ok(fields)
}

/// Every name belongs either to the stable binding or to this one record.
/// Borrow the latter's names until the first pass finishes. A row of distinct
/// bound names needs neither a temporary name table nor a permutation.
pub(super) fn resolve(
    mut fields: Vec<(String, ScalarValue)>,
    mut bound: impl FnMut(&str, usize) -> Option<usize>,
) -> Vec<(String, ScalarValue)> {
    if fields.len() < 2 {
        return fields;
    }
    let mut new_names = HashMap::new();
    let mut winners = Vec::new();
    for (index, (name, _)) in fields.iter().enumerate() {
        let next = if winners.is_empty() {
            index
        } else {
            winners.len()
        };
        let slot =
            bound(name, next).unwrap_or_else(|| *new_names.entry(name.as_str()).or_insert(next));
        if slot == next {
            if !winners.is_empty() {
                winners.push(index);
            }
        } else {
            if winners.is_empty() {
                winners.extend(0..index);
            }
            winners[slot] = index;
        }
    }
    if !winners.is_empty() {
        // Each winning index is unique and at least its destination. Moving
        // it to this slot cannot overwrite a winner needed by a later slot.
        for (slot, &source) in winners.iter().enumerate() {
            fields.swap(slot, source);
        }
        fields.truncate(winners.len());
    }
    fields
}
