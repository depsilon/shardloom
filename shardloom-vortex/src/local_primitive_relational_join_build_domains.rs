//! An inferred disjunction can narrow a held dictionary at index construction.
//! The original join still checks equality, multiplicity and its residual.
//! A proof covers only one delivered record. A failed speculative check
//! must publish neither a partial selection nor a new value diagnostic.

use super::{DType, Node, ProbeRuntimeFilter, Side, Spec, remap, safe_storage};
use crate::{
    local_primitives::{
        logical_field_from_native_array,
        native_capacity::ReservedVec,
        native_payload,
        native_relational_expression::keys,
        native_relational_keys::{KeyColumn, visit_dictionary_positions},
        vortex_error,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::{PredicateExpr, Result, StatValue};
use std::sync::Arc;
use vortex::{
    array::{
        ArrayRef,
        arrays::{Dict, VarBin, VarBinView, dict::DictArraySlotsExt as _},
    },
    buffer::{BitBuffer, BitBufferMutView},
    layout::arrays::shared::Shared,
    mask::Mask,
};

// Index a small repeated domain only. The keys and their validated
// coordinates stay local to this delivery, including on parallel ranges.
const LABELS: usize = 256;

#[derive(Clone)]
pub(in super::super) struct Domains(Arc<[ProbeRuntimeFilter]>);

impl Domains {
    pub(super) fn bind(spec: &Spec, right: &Node) -> Option<Self> {
        let domains = spec.domains.as_ref()?;
        let mut filters = Vec::new();
        // Every text field must participate. In particular, do not skip
        // an unobserved invalid value on another payload or hidden key.
        for (name, dtype) in &right.fields {
            if safe_storage(dtype) {
                continue;
            }
            if !matches!(dtype, DType::Utf8(_)) || filters.len() == domains.len() {
                return None;
            }
            let filter = domains.iter().find_map(|filter| {
                let mapped = remap(filter, spec, Side::Right)?;
                let PredicateExpr::InList {
                    column,
                    values,
                    negated: false,
                } = mapped.key_predicate.as_ref()?
                else {
                    return None;
                };
                (column.as_str() == name
                    && !values.is_empty()
                    && values.iter().all(|v| matches!(v, StatValue::Utf8(_)))
                    && mapped.membership.is_none())
                .then_some(mapped)
            })?;
            filters.push(filter);
        }
        (!filters.is_empty()).then(|| Self(filters.into()))
    }

    pub(in super::super) fn select(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        let attempt = self.try_select(&array, context);
        context.check_cancelled()?;
        let Ok(Some((output, labels))) = attempt else {
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|work| {
                let counts = &mut work.join_filters;
                counts.dictionary_build_declined = counts
                    .dictionary_build_declined
                    .saturating_add(array.len() as u64);
            })?;
            return Ok(array);
        };
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            let counts = &mut work.join_filters;
            counts.dictionary_build_inputs = counts
                .dictionary_build_inputs
                .saturating_add(array.len() as u64);
            counts.dictionary_build_selected = counts
                .dictionary_build_selected
                .saturating_add(output.len() as u64);
            counts.dictionary_build_labels = counts.dictionary_build_labels.saturating_add(labels);
        })?;
        #[cfg(not(feature = "native-plan-observation"))]
        let _ = labels;
        Ok(output)
    }

    fn try_select(
        &self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(ArrayRef, u64)>> {
        let rows = array.len();
        if rows == 0
            || rows > super::super::BATCH_ROWS
            || !crate::owned_buffers::has_headroom(context.memory(), rows as u64 * 16)
        {
            return Ok(None);
        }
        let bytes = rows.div_ceil(8);
        let Some(mut bits) = ReservedVec::try_with_capacity(context.memory(), bytes)? else {
            return Ok(None);
        };
        bits.values.resize(bytes, u8::MAX);
        let mut selected = BitBufferMutView::new(&mut bits.values, rows);
        let mut labels = 0;
        for filter in self.0.iter() {
            let Some(PredicateExpr::InList { column, values, .. }) = &filter.key_predicate else {
                return Ok(None);
            };
            let field = logical_field_from_native_array(array, column.as_str())?;
            if field.len() != rows || !matches!(field.dtype(), DType::Utf8(_)) {
                return Ok(None);
            }
            let Some(checked) = check_column(&field, values, context, &mut selected)? else {
                return Ok(None);
            };
            labels += checked;
        }
        let (bytes, lease) = bits.into_parts();
        let owner = crate::owned_buffers::retain_credit(bytes.into(), lease);
        let mask = Mask::from(BitBuffer::new(owner, rows));
        // A weak restriction would retain both the page and a gather.
        if mask.true_count() > rows / 2 {
            return Ok(Some((array.clone(), labels)));
        }
        Ok(Some((array.filter(mask).map_err(vortex_error)?, labels)))
    }
}

fn check_column(
    field: &ArrayRef,
    alternatives: &[StatValue],
    context: &NativeExecutionContext<'_>,
    selected: &mut BitBufferMutView<'_>,
) -> Result<Option<u64>> {
    let Some((leaf, range)) = native_payload::resident_leaf(field) else {
        return Ok(None);
    };
    let Some(dict) = leaf.as_opt::<Dict>() else {
        return Ok(None);
    };
    let domain = dict.values();
    if leaf.dtype() != field.dtype()
        || range.len() != field.len()
        || !(1..=LABELS).contains(&domain.len())
        || domain.len() >= field.len()
        || !dict.codes().dtype().is_int()
        || dict.codes().len() != leaf.len()
        || domain
            .dtype()
            .union_nullability(dict.codes().dtype().nullability())
            != *field.dtype()
        || !(domain.is::<VarBinView>() || domain.is::<VarBin>() || domain.is::<Shared>())
    {
        return Ok(None);
    }
    let sliced = if range.len() == leaf.len() {
        leaf.clone()
    } else {
        leaf.slice(range).map_err(vortex_error)?
    };
    let KeyColumn::Variable(column) = keys(&sliced, context)? else {
        return Ok(None);
    };
    let Some((values, valid, codes, false)) = column.dict_epoch() else {
        return Ok(None);
    };
    if values.len() != domain.len() || codes.len() != field.len() {
        return Ok(None);
    }
    let mut seen = [None; LABELS];
    let mut checked = 0;
    // Never short-circuit a later field after a rejection. Its original
    // code and text validation are still required for the entire build.
    visit_dictionary_positions(
        codes,
        values.len(),
        valid,
        context.cancellation(),
        |row, code| {
            let mut keep = false;
            if let Some(index) = code {
                if let Some(result) = seen[index] {
                    keep = result;
                } else {
                    let label = values.text_bytes(index)?;
                    keep = alternatives
                        .iter()
                        .any(|v| matches!(v, StatValue::Utf8(s) if s.as_bytes() == label));
                    seen[index] = Some(keep);
                    checked += 1;
                }
            }
            if !keep {
                selected.unset(row);
            }
            Ok(())
        },
    )?;
    Ok(Some(checked))
}

#[cfg(test)]
#[path = "local_primitive_relational_join_build_domains_tests.rs"]
mod tests;
