//! Key-first policy for held, independently projected input. The same
//! predicate and probe obligations apply before any payload is skipped.

#[path = "early_filter_binding.rs"]
mod binding;
#[path = "early_filter_inventory.rs"]
mod inventory;
pub(super) use inventory::{Grant, ProjectionCost};
#[path = "early_filter_keys.rs"]
mod keys;
use keys::KeyBatch;
pub(super) use keys::StagedKeyStream;

use super::{
    ColumnarReader, NativeExecutionContext, ResidentMemorySource, ResidentVortexSession, Result,
    SourceFilterSatisfaction, SourceGroup, failed, predicate_columns,
    selection::{GroupRows, GroupSelection},
};
use crate::local_primitives::{
    native_capacity::ReservedVec,
    native_relational_batch::{mask_run, take_column, take_indices},
    native_relational_probe_filter::{ProbeSelection, apply_membership_mask, exact_probe_interval},
    typed_scan_filter,
};
use arrow_schema::Schema;
use shardloom_core::{FloatPolicy, PredicateExpr};
use std::collections::BTreeSet;
use vortex::{
    array::{
        ArrayRef, VortexSessionExecute as _,
        arrays::{Struct, struct_::StructArrayExt as _},
        dtype::DType,
    },
    mask::{AllOr, Mask},
};

enum ColumnSlot {
    Key(usize),
    Payload(usize),
    PartitionValue(Option<String>),
    MissingNull(DType),
}

pub(super) struct EarlyFilterPlan {
    pub(super) key_indices: Vec<usize>,
    pub(super) payload_indices: Vec<usize>,
    retained_keys: Vec<usize>,
    slots: Vec<ColumnSlot>,
    projected_names: Vec<String>,
    mandatory_predicate_evaluated: bool,
}

pub(super) struct Stage1Result {
    pub(super) payload_indices: Vec<usize>,
    pub(super) positions: GroupSelection,
    pub(super) staged: StagedKeyStream,
}

/// The provider proves that the same held rows and schema are addressable
/// in independent key and payload projections. No reader identity enters
/// the logical admission or predicate evaluation.
#[derive(Clone, Copy)]
pub(super) struct InputColumns<'a> {
    pub(super) logical: &'a Schema,
    pub(super) physical: &'a Schema,
    pub(super) decoded: &'a Schema,
    pub(super) projection: &'a [usize],
    pub(super) partitions: &'a [(String, Option<String>)],
}

impl ColumnarReader {
    pub(super) fn filter_plan(
        &self,
        rows: u64,
        columns: InputColumns<'_>,
        float_policy: FloatPolicy,
    ) -> Option<EarlyFilterPlan> {
        if self.early_filter_disabled
            || (self.probe_filters.is_empty() && rows < 4_096)
            || (self.cursor.mandatory_predicate.is_none()
                && self.cursor.runtime_predicate.is_none()
                && self.probe_filters.is_empty())
        {
            return None;
        }
        let projected = |name: &str| {
            columns
                .projection
                .iter()
                .any(|&index| columns.logical.field(index).name() == name)
        };
        let mut names = BTreeSet::new();
        let mut mandatory = false;
        if let Some((predicate, complete)) = &self.cursor.mandatory_predicate {
            predicate_columns(predicate, &mut names);
            mandatory = *complete && names.iter().all(|name| projected(name));
        }
        if let Some(predicate) = &self.cursor.runtime_predicate {
            predicate_columns(predicate, &mut names);
        }
        for filter in self.probe_filters.iter() {
            if filter.probe_columns.is_empty() || (filter.empty_build && self.residual_present) {
                return None;
            }
            for column in &filter.probe_columns {
                if !projected(column.as_str()) {
                    return None;
                }
                names.insert(column.as_str());
            }
        }
        if names.is_empty() {
            return None;
        }
        columns.bind(&names, mandatory, float_policy)
    }

    fn record_key_selection(&mut self, rows: u64, selected: u64) -> Result<()> {
        self.key_filter_rows_decoded = self
            .key_filter_rows_decoded
            .checked_add(rows)
            .ok_or_else(|| failed("key filter decoded rows overflow"))?;
        self.key_filter_rows_selected = self
            .key_filter_rows_selected
            .checked_add(selected)
            .ok_or_else(|| failed("key filter selected rows overflow"))?;
        self.early_filter_groups_evaluated += 1;
        if self.early_filter_groups_evaluated >= 2
            && self.key_filter_rows_decoded >= 32_768
            && (u128::from(self.key_filter_rows_selected) * 100)
                > (u128::from(self.key_filter_rows_decoded) * 85)
        {
            self.early_filter_disabled = true;
        }
        Ok(())
    }
}

fn bind_filter(
    predicate: Option<&PredicateExpr>,
    dtype: &DType,
) -> Result<Option<vortex::expr::BoundExpression>> {
    predicate
        .map(|p| {
            typed_scan_filter(p, dtype)?
                .bind(dtype)
                .and_then(|bound| bound.optimize_recursive())
                .map_err(failed)
        })
        .transpose()
}

pub(super) fn run_stage1(
    reader: &mut ColumnarReader,
    plan: EarlyFilterPlan,
    mut grant: Grant,
    source_group: SourceGroup,
    session: &ResidentVortexSession,
    context: &NativeExecutionContext<'_>,
    mut next_keys: impl FnMut(
        &mut super::batch_work::Sizing,
    ) -> Result<Option<(ResidentMemorySource, u64)>>,
) -> Result<Stage1Result> {
    let mut predicates = None;
    let mut pending_probes = reader.probe_filters.as_ref();
    let allocator = session.native_allocator();
    let mut exec_ctx = context.native_session().create_execution_ctx();
    let mut positions = GroupRows::new(source_group.rows, context)?;
    let mut retained = grant.descriptors()?;
    let mut all_filters_satisfied = true;

    loop {
        context.check_cancelled()?;
        grant.begin_window()?;
        let Some((key_source, first_row)) = next_keys(&mut reader.key_sizing)? else {
            break;
        };
        grant.check_window()?;
        let batch_first = first_row
            .checked_sub(source_group.first_row)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| failed("invalid stage 1 source coordinate"))?;
        let n = key_source.row_count();
        if n == 0 {
            continue;
        }
        let key_array = key_source.batch_array(context)?;

        // Bind every obligation before deciding whether the first mask
        // already disproves the entire batch.
        let bound = if let Some(bound) = &predicates {
            bound
        } else {
            let mandatory = bind_filter(
                reader.cursor.mandatory_predicate.as_ref().map(|(p, _)| p),
                key_array.dtype(),
            )?;
            let predicate = reader.cursor.runtime_predicate.as_ref();
            let mut runtime = bind_filter(predicate, key_array.dtype())?;
            if exact_probe_interval(pending_probes, predicate, key_array.dtype()).is_some() {
                // Match Vortex ScanBuilder's fused comparison on this key
                // batch. Only the installed filter discharges membership.
                runtime = runtime
                    .map(vortex::functions::between::find_between)
                    .transpose()
                    .map_err(failed)?;
                pending_probes = &[];
            }
            predicates.insert([mandatory, runtime])
        };
        let mut pred_mask: Option<Mask> = None;
        for filter in bound.iter().flatten() {
            if pred_mask.as_ref().is_some_and(Mask::all_false) {
                break;
            }
            pred_mask = Some(crate::native_mask::bound_predicate(
                key_array,
                filter,
                pred_mask.as_ref(),
                &mut exec_ctx,
                &allocator,
                failed,
            )?);
        }

        let selection = apply_membership_mask(key_array, pending_probes, pred_mask, context)?;
        all_filters_satisfied &= matches!(selection, ProbeSelection::Complete(_));
        let selected = selection.into_mask();
        let count = selected.true_count();
        if selected.len() != n {
            return Err(failed("Stage 1 selection changed the key batch extent"));
        }
        positions.append(batch_first, &selected, session, context)?;
        if count != 0 && !plan.retained_keys.is_empty() {
            let columns = retain_keys(key_array, &selected, &plan.retained_keys, context)?;
            retained.push(KeyBatch {
                rows: count,
                columns,
                metadata_bytes: key_source.columnar_metadata_bytes(),
            })?;
        }
    }
    let positions = positions.finish()?;
    if positions.count() != 0 && plan.retained_keys.is_empty() {
        // Filter-only keys have no payload lifetime. One logical extent
        // verifies composition across all key and payload batch boundaries.
        retained.push(KeyBatch {
            rows: usize::try_from(positions.count()).map_err(failed)?,
            columns: ReservedVec::new(context.memory())?,
            metadata_bytes: 0,
        })?;
    }
    let staged = StagedKeyStream::new(
        retained,
        plan.slots,
        plan.projected_names,
        SourceFilterSatisfaction {
            mandatory_predicate_satisfied: plan.mandatory_predicate_evaluated,
            probe_filters_satisfied: all_filters_satisfied,
        },
    );

    reader.record_key_selection(source_group.rows, positions.count())?;
    Ok(Stage1Result {
        payload_indices: plan.payload_indices,
        positions,
        staged,
    })
}

fn retain_keys(
    array: &ArrayRef,
    selected: &Mask,
    keys: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ReservedVec<ArrayRef>> {
    let key_struct = array
        .as_opt::<Struct>()
        .ok_or_else(|| failed("Stage 1 key batch is not a native struct array"))?;
    let n = array.len();
    let count = selected.true_count();
    let mut filtered_cols = ReservedVec::new(context.memory())?;
    filtered_cols.reserve(keys.len())?;
    if selected.all_true() {
        for &k in keys {
            filtered_cols.push(key_struct.unmasked_field(k).clone())?;
        }
    } else if let Some(range) = mask_run(selected) {
        for &k in keys {
            filtered_cols.push(
                key_struct
                    .unmasked_field(k)
                    .slice(range.clone())
                    .map_err(failed)?,
            )?;
        }
    } else if let AllOr::Some(bits) = selected.bit_buffer() {
        let mut positions = bits.set_indices();
        let indices = take_indices(n, count, false, context, |_| {
            positions
                .next()
                .map(Some)
                .ok_or_else(|| failed("Stage 1 mask ended early"))
        })?;
        for &k in keys {
            let col = key_struct.unmasked_field(k);
            filtered_cols.push(take_column(col, &indices, col.dtype(), context)?)?;
        }
    } else {
        return Err(failed("selected keys have no surviving rows"));
    }
    Ok(filtered_cols)
}
