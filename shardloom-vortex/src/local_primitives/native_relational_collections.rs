//! Group collections retain compact native segments and credited row selections.

use super::{Function, GroupOrdinals, Measure, Spec, failed};
use crate::{
    local_primitives::{
        logical_field_from_native_array,
        native_capacity::ReservedVec,
        native_collection_result,
        native_local_selection::LocalSelection,
        native_payload,
        native_relational_batch::{Batch, Table as Batches, copy_batch},
        native_relational_expression::parent_validity,
        native_relational_order::{self, Ordinals, Rows},
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use std::{cmp::Ordering, ops::Range};
use vortex::array::{ArrayRef, dtype::DType};

#[path = "native_relational_distinct_collections.rs"]
mod distinct;

struct State {
    batches: Batches,
    groups: ReservedVec<ReservedVec<usize>>,
}

pub(super) struct Table {
    states: ReservedVec<Option<State>>,
    ordered: bool,
}

impl Table {
    pub(super) fn new(spec: &Spec, memory: &LiveMemoryPool, ordered: bool) -> Result<Option<Self>> {
        if !spec
            .measures
            .iter()
            .any(|measure| measure.function.is_collection())
        {
            return Ok(None);
        }
        let mut states = ReservedVec::new(memory)?;
        states.reserve(spec.measures.len())?;
        for measure in &spec.measures {
            states.values.push(if measure.function.is_collection() {
                Some(State {
                    batches: Batches::new(memory)?,
                    groups: ReservedVec::new(memory)?,
                })
            } else {
                None
            });
        }
        let mut table = Self { states, ordered };
        if spec.groups.is_empty() {
            table.reserve_groups(1, memory)?;
        }
        Ok(Some(table))
    }

    pub(super) fn reserve_groups(&mut self, count: usize, memory: &LiveMemoryPool) -> Result<()> {
        for state in self.states.values.iter_mut().flatten() {
            state
                .groups
                .reserve(count.saturating_sub(state.groups.values.len()))?;
            while state.groups.values.len() < count {
                state.groups.values.push(ReservedVec::new(memory)?);
            }
        }
        Ok(())
    }

    pub(super) fn consume(
        &mut self,
        index: usize,
        measure: &Measure,
        groups: &GroupOrdinals,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let spec = measure
            .selection
            .as_ref()
            .ok_or_else(|| failed("collection input is absent"))?;
        let state = self.states.values[index]
            .as_mut()
            .ok_or_else(|| failed("collection state is absent"))?;
        let selected = if measure.function == Function::StringAgg {
            let validity = parent_validity(
                &logical_field_from_native_array(
                    array,
                    measure
                        .column
                        .as_deref()
                        .ok_or_else(|| failed("collection value is absent"))?,
                )?,
                context,
            )?;
            LocalSelection::from_mask(&validity, context)?
        } else {
            LocalSelection::all(array.len())
        };
        if selected.is_empty() {
            return Ok(());
        }
        // Stored records have already been ordered. Retain only their values;
        // rebuilding comparison keys would defeat the bounded external sort.
        let fields = if self.ordered {
            &spec.fields[..1]
        } else {
            &spec.fields
        };
        let names = if self.ordered { &[][..] } else { &spec.names };
        let compact = copy_batch(
            &selected.select(array, context)?,
            fields,
            None,
            native_payload::CopyPolicy::ValidateValues,
            &[],
            context,
        )?;
        let batch = Batch::for_ordering(compact, names, context)?;
        if !self.ordered {
            batch.aggregate_checks(&spec.order, false).all(context)?;
        }
        let range = state.batches.push(batch)?;
        for (local, row) in selected.iter().enumerate() {
            if local.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            state.groups.values[groups.at(row)].push(range.start + local)?;
        }
        Ok(())
    }

    /// Prove each retained state's immutable key domains before output batching.
    /// A single stack boolean conservatively declines all collection shortcuts
    /// if any state is unproven; no per-measure cache or allocation is needed.
    pub(super) fn order_domains_prevalidated(
        &self,
        spec: &Spec,
        distinct: &[Option<super::Distinct<'_>>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if self.ordered {
            return Ok(false);
        }
        for (index, measure) in spec.measures.iter().enumerate() {
            context.check_cancelled()?;
            if !measure.function.is_collection() {
                continue;
            }
            if measure.function == Function::CollectSet {
                let Some(Some(super::Distinct::Rows(rows))) = distinct.get(index) else {
                    return Ok(false);
                };
                // Keys are (group ordinal, value). Value order must be
                // comparable across all retained segments of this directory.
                if !rows.table().has_uniform_order_domain(2, context)? {
                    return Ok(false);
                }
                continue;
            }
            let Some(selection) = &measure.selection else {
                return Ok(false);
            };
            if selection.order.is_empty() {
                continue;
            }
            let Some(Some(state)) = self.states.values.get(index) else {
                return Ok(false);
            };
            if !state
                .batches
                .has_uniform_order_domain(selection.order.len(), context)?
            {
                return Ok(false);
            }
        }
        context.check_cancelled()?;
        Ok(true)
    }

    pub(super) fn finish(
        &self,
        index: usize,
        measure: &Measure,
        groups: Range<usize>,
        retained: Option<&Batches>,
        comparisons_prevalidated: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let state = self.states.values[index]
            .as_ref()
            .ok_or_else(|| failed("collection state is absent"))?;
        let spec = measure
            .selection
            .as_ref()
            .ok_or_else(|| failed("collection input is absent"))?;
        let (batches, column) = if let Some(table) = retained {
            // Exact membership already owns (group, value) pairs. Reuse
            // their payload columns and order just the per-group positions.
            (table, "value")
        } else {
            let name = measure
                .column
                .as_deref()
                .ok_or_else(|| failed("collection value is absent"))?;
            (&state.batches, name)
        };
        let source_dtype = match &measure.dtype {
            DType::List(child, _) => child.as_ref(),
            dtype => dtype,
        };
        // One-row results retain their own native buffers; the shared output
        // boundary compacts them into a single typed column under a new grant.
        let mut results = ReservedVec::new(context.memory())?;
        results.reserve(groups.len())?;
        // consume() validated values and NULL policies before retention. The
        // caller proved immutable domains once before producing any output chunk.
        for group in groups {
            context.check_cancelled()?;
            let positions = &state.groups.values[group].values;
            // consume appends strictly increasing retained coordinates. Equal
            // endpoint distance therefore proves every row in between is here.
            let input = match (positions.first(), positions.last()) {
                (Some(&first), Some(&last)) if last - first == positions.len() - 1 => Rows::Range {
                    first,
                    len: positions.len(),
                },
                _ => Rows::Positions(positions),
            };
            let order = if retained.is_some() {
                native_relational_order::order_source(
                    input,
                    context,
                    || Ok(comparisons_prevalidated),
                    |left, right| batches.pair(left, right)?.compare(1),
                    |_| Ok(false),
                )?
            } else if self.ordered || spec.order.is_empty() {
                Ordinals::Preserved(input)
            } else {
                native_relational_order::order_source(
                    input,
                    context,
                    || Ok(comparisons_prevalidated),
                    |left, right| {
                        let pair = state.batches.pair(left, right)?;
                        for (key, order) in spec.order.iter().enumerate() {
                            let order = pair.ordered(key, order.descending, order.nulls)?;
                            if order != Ordering::Equal {
                                return Ok(order);
                            }
                        }
                        Ok(left.cmp(&right))
                    },
                    |_| Ok(false),
                )?
            };
            let values = batches.gather_ordered(order.rows(), context)?.column(
                column,
                source_dtype,
                context,
            )?;
            results.values.push(native_collection_result::build(
                values,
                &measure.dtype,
                measure.separator.as_deref(),
                context,
            )?);
        }
        native_payload::retained_column(&measure.dtype, results.values.len(), context, |row| {
            Ok(Some(results.values[row].clone()))
        })
    }
}
