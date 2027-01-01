//! Exact grouping and distinct membership over native keys. Additive measures
//! retain ordered floating inputs and compensate integer-input additions, with
//! separate exact decimal totals.

#[cfg(all(test, feature = "native-plan-observation", feature = "vortex-write"))]
#[path = "native_relational_aggregate_capture.rs"]
pub(super) mod capture;

#[cfg(test)]
#[path = "native_relational_aggregate_reuse_tests.rs"]
mod reuse_tests;

#[cfg(test)]
#[path = "native_relational_aggregate_numeric_tests.rs"]
mod numeric_tests;

#[cfg(test)]
#[path = "native_relational_aggregate_numeric_reuse_tests.rs"]
mod numeric_reuse_tests;

#[path = "native_relational_aggregate_numeric_reuse.rs"]
mod numeric_reuse;

#[path = "native_relational_aggregate_inputs.rs"]
mod inputs;

#[path = "native_relational_aggregate_integer_totals.rs"]
mod integer_totals;
pub(super) use integer_totals::IntegerTotal;

#[path = "native_relational_aggregate_integer_blocks.rs"]
mod integer_blocks;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(crate) use integer_blocks::SignedReduction;

#[path = "native_relational_aggregate_span.rs"]
mod span;
pub(super) use span::ListSpan;

#[path = "native_relational_aggregate_key_bound.rs"]
mod key_bound;

#[path = "native_relational_aggregate_rank.rs"]
mod rank;

#[path = "native_relational_aggregate_prefix.rs"]
mod prefix;
#[path = "native_relational_aggregate_range_prefix.rs"]
mod range_prefix;
use super::native_relational_order::CompletedPrefix;

#[path = "native_relational_aggregate_output.rs"]
mod output;

#[path = "native_relational_aggregate_compact.rs"]
mod compact;

#[path = "native_relational_aggregate_count_owners.rs"]
mod count_owners;

#[path = "native_relational_aggregate_count_weights.rs"]
mod count_weights;

#[path = "native_relational_aggregate_count_partial.rs"]
mod count_partial;

#[path = "native_relational_aggregate_grouped_integer_distinct.rs"]
mod grouped_integer_distinct;
#[path = "native_relational_aggregate_integer_distinct.rs"]
mod integer_distinct;
#[path = "native_relational_aggregate_membership_blocks.rs"]
mod membership_blocks;
use integer_distinct::Distinct;
#[path = "native_relational_aggregate_set_membership.rs"]
mod set_membership;
pub(super) use set_membership::SetCount;

#[path = "native_relational_aggregate_distinct_merge.rs"]
mod distinct_merge;

#[cfg(test)]
#[path = "native_relational_aggregate_distinct_merge_tests.rs"]
mod distinct_merge_tests;

#[path = "native_relational_aggregate_runs.rs"]
mod runs;
pub(super) use runs::{CompletedGroups, OrderedGroups};

#[path = "native_relational_aggregate_group_products.rs"]
mod group_products;
#[path = "native_relational_aggregate_match_fold.rs"]
mod match_fold;
#[path = "native_relational_aggregate_matches.rs"]
mod matches;
pub(super) use group_products::ProductDomain;

#[cfg(test)]
#[path = "native_relational_aggregate_compact_tests.rs"]
mod compact_tests;

#[cfg(test)]
#[path = "native_relational_ordered_output_tests.rs"]
mod ordered_output_tests;

#[path = "native_relational_aggregate_extrema.rs"]
mod extrema;

#[path = "native_relational_aggregate_extrema_pair.rs"]
mod extrema_pair;

#[path = "native_relational_collections.rs"]
mod collections;
#[path = "native_relational_aggregate_filter.rs"]
pub(super) mod filter;
#[path = "native_relational_quantiles.rs"]
mod quantiles;
#[path = "native_relational_selections.rs"]
mod selections;
#[path = "native_relational_statistics.rs"]
mod statistics;

pub(super) use super::native_relational_aggregate_kind::Function;
pub(super) use selections::Spec as SelectionSpec;

use super::{
    NumericAggregateSum, logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_decimal_reduce,
    native_numeric_owner::NativeNumericOwner,
    native_payload,
    native_relational_batch::failed,
    native_relational_expression::{keys, parent_validity},
    native_relational_keys::{Cell, KeyColumn, compare_cells, validate_finite_scalar},
    native_relational_set::{RowSet, SharedRef},
    result_batch::{self, Value},
    vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use std::{borrow::Cow, sync::Arc};
#[cfg(test)]
use vortex::array::IntoArray as _;
use vortex::{
    array::{
        ArrayRef, VortexSessionExecute as _,
        arrays::StructArray,
        dtype::{DType, DecimalDType, FieldNames, Nullability, PType},
        memory::HostMemorySessionExt as _,
        validity::Validity,
    },
    buffer::Alignment,
    mask::Mask,
};

pub(super) struct Measure {
    pub(super) function: Function,
    pub(super) column: Option<String>,
    pub(super) secondary_column: Option<String>,
    pub(super) quantile_level: Option<crate::query_primitive::VortexQuantileLevel>,
    pub(super) separator: Option<String>,
    pub(super) filter_column: Option<String>,
    pub(super) selection: Option<SelectionSpec>,
    pub(super) dtype: DType,
    /// Physical input proven by binding; absent for unconstrained internal specs.
    pub(super) input_ptype: Option<PType>,
    pub(super) decimal_source: Option<DecimalDType>,
    pub(super) decimal_output: Option<shardloom_core::decimal_output::DecimalOutput>,
    pub(super) distinct_fields: Arc<[(String, DType)]>,
}

impl Measure {
    pub(super) fn input_columns(&self) -> impl Iterator<Item = &str> {
        self.column
            .iter()
            .chain(self.secondary_column.iter())
            .chain(self.filter_column.iter())
            .map(String::as_str)
            .chain(
                self.selection
                    .iter()
                    .flat_map(|spec| spec.order.iter().map(|key| key.column.as_str())),
            )
    }
}
pub(super) struct Spec {
    pub(super) fields: Vec<(String, DType)>,
    pub(super) groups: Arc<[(String, DType)]>,
    pub(super) group_names: Arc<[String]>,
    pub(super) measures: Vec<Measure>,
}

impl Spec {
    /// The same exact integer membership owner can count a scalar or
    /// grouped domain. A mixed request retains its complete binding.
    pub(in crate::local_primitives) fn owns_integer_distinct(&self) -> bool {
        !self.measures.is_empty()
            && self
                .measures
                .iter()
                .all(|measure| Distinct::integer_type(measure).is_some())
            && self.admits_parallel_range_merge()
    }

    pub(super) fn admits_count_partial(&self, fields: &[(String, DType)]) -> bool {
        count_partial::admitted(self, |name| {
            fields
                .iter()
                .find(|(field, _)| field == name)
                .map(|(_, dtype)| dtype.clone())
        })
    }

    pub(super) fn admits_parallel_range_merge(&self) -> bool {
        if self.measures.is_empty() {
            return !self.groups.is_empty() && self.groups.len() == self.group_names.len();
        }
        self.measures.iter().all(|measure| {
            let exact_distinct = distinct_merge::admitted(measure);
            (!measure.function.is_distinct() || exact_distinct)
                && !measure.function.is_quantile()
                && !measure.function.uses_statistics()
                && !measure.function.is_selector()
                && !measure.function.is_collection()
                && (measure.distinct_fields.is_empty() || exact_distinct)
                && measure.quantile_level.is_none()
                && measure.selection.is_none()
                && measure.separator.is_none()
                && measure.secondary_column.is_none()
                && !native_payload::is_nested(&measure.dtype)
                && match measure.function {
                    Function::Count | Function::CountDistinct => {
                        measure.dtype
                            == DType::Primitive(
                                PType::U64,
                                vortex::array::dtype::Nullability::NonNullable,
                            )
                    }
                    Function::Sum | Function::Avg => {
                        measure.decimal_source.is_some()
                            || measure
                                .input_ptype
                                .is_some_and(|ptype| ptype.is_int() && ptype != PType::F16)
                    }
                    Function::Min | Function::Max => measure.column.is_some(),
                    _ => false,
                }
        })
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn is_scalar_count_all(&self) -> bool {
        self.groups.is_empty()
            && self.group_names.is_empty()
            && !self.measures.is_empty()
            && self.fields.len() == self.measures.len()
            && self.measures.iter().all(|measure| {
                measure.function == Function::Count
                    && measure.column.is_none()
                    && measure.secondary_column.is_none()
                    && measure.filter_column.is_none()
                    && measure.selection.is_none()
                    && matches!(measure.dtype, DType::Primitive(PType::U64, _))
                    && !measure.dtype.is_nullable()
            })
    }
}

#[derive(Clone, Default)]
struct State {
    count: u64,
    sum: NumericAggregateSum,
    specials: super::native_float_total::Specials,
    extreme: Option<Cell>,
}

struct NativeExtreme {
    array: ArrayRef,
    key: KeyColumn,
}

#[path = "native_relational_aggregate_decimal_blocks.rs"]
mod decimal_blocks;
#[path = "native_relational_aggregate_ordinals.rs"]
mod ordinals;
use ordinals::{CountValidity, GroupOrdinals};

/// One prepared input for one immutable delivery and filter domain.
/// A repeated named input refers to the same logical field on this array.
/// Distinct names must resolve to the same physical view to share values.
struct PreparedColumn<'a> {
    name: &'a str,
    filter: Option<&'a str>,
    hashable: bool,
    source: ArrayRef,
    values: Option<KeyColumn>,
    validity: Option<Mask>,
    completed_numeric_policy: Option<shardloom_core::FloatPolicy>,
}

impl PreparedColumn<'_> {
    fn matches(
        &self,
        measure: &Measure,
        column: &ArrayRef,
        count_validity: bool,
        need_hash: bool,
    ) -> bool {
        (measure.column.as_deref() == Some(self.name) || ArrayRef::ptr_eq(&self.source, column))
            && measure.filter_column.as_deref() == self.filter
            && self.validity.is_some() == count_validity
            && (!need_hash || self.hashable)
    }
}

/// One frozen declaration for caller and range states. Only the measure state
/// and owned input vary between ranges. A merge requires this exact binding.
#[derive(Clone)]
pub(super) struct Program {
    spec: Arc<Spec>,
    slots: Option<Arc<[usize]>>,
    inputs: inputs::Uses,
    set_count: Option<Arc<SetCount>>,
    pub(super) mergeable: bool,
    pub(super) prefix: Option<CompletedPrefix>,
}

impl std::ops::Deref for Program {
    type Target = Spec;

    fn deref(&self) -> &Spec {
        &self.spec
    }
}

impl Program {
    pub(super) fn new(spec: Spec) -> Self {
        Self::with_projection(spec, |_, _| false)
    }

    pub(super) fn with_projection(
        spec: Spec,
        same_projection: impl Fn(&str, &str) -> bool,
    ) -> Self {
        let slots = compute_canonical_slots(&spec.measures);
        let inputs = inputs::Uses::bind(&spec.measures, slots.as_deref(), same_projection);
        let mergeable = spec.admits_parallel_range_merge();
        Self {
            spec: Arc::new(spec),
            slots,
            inputs,
            set_count: None,
            mergeable,
            prefix: None,
        }
    }

    /// Raw measures alone cannot represent the two filter and membership obligations.
    pub(super) fn plain_measures(&self) -> Option<&Spec> {
        self.set_count.is_none().then_some(&self.spec)
    }

    /// A filtered count still owes membership even on a metadata-only source.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn is_scalar_count_all(&self) -> bool {
        self.plain_measures().is_some_and(Spec::is_scalar_count_all)
    }

    pub(super) fn bind_set_count(&mut self, count: SetCount) {
        self.set_count = Some(Arc::new(count));
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn restore_set_input(&mut self) {
        self.set_count = None;
    }

    /// Binding may fold aliases while this program still has a single owner.
    /// Neither measure identity nor the merge proof depends on output names.
    pub(super) fn unique_output_fields(&mut self) -> Option<&mut [(String, DType)]> {
        Some(Arc::get_mut(&mut self.spec)?.fields.as_mut_slice())
    }

    pub(super) fn start(&self, memory: &LiveMemoryPool) -> Result<Aggregate<'static>> {
        Aggregate::with_distinct_sets(
            SharedRef::Shared(Arc::clone(&self.spec)),
            memory,
            true,
            Some(self),
        )
    }
}

// The retained pair is always keyed by the internal group ordinal and value.
// Ordinary measures do not need to allocate or carry these two strings.
static DISTINCT_NAMES: std::sync::LazyLock<Arc<[String]>> =
    std::sync::LazyLock::new(|| Arc::from([String::from("group"), String::from("value")]));

fn compute_canonical_slots(measures: &[Measure]) -> Option<Arc<[usize]>> {
    let mut slots: Option<Vec<usize>> = None;
    let is_shared_additive = |measure: &Measure| {
        matches!(measure.function, Function::Sum | Function::Avg)
            && measure.column.is_some()
            && measure.decimal_source.is_none()
            && measure.decimal_output.is_none()
            && measure.secondary_column.is_none()
            && measure.quantile_level.is_none()
            && measure.separator.is_none()
            && measure.selection.is_none()
            && measure.dtype == DType::Primitive(PType::F64, Nullability::Nullable)
    };
    let is_shared_count_distinct = |measure: &Measure| {
        measure.function == Function::CountDistinct
            && measure.column.is_some()
            && measure.decimal_source.is_none()
            && measure.decimal_output.is_none()
            && measure.secondary_column.is_none()
            && measure.quantile_level.is_none()
            && measure.separator.is_none()
            && measure.selection.is_none()
    };
    for idx in 0..measures.len() {
        let current = &measures[idx];
        if is_shared_additive(current) {
            if let Some(canonical) = (0..idx).find(|&prev| {
                slots.as_ref().is_none_or(|slots| slots[prev] == prev)
                    && is_shared_additive(&measures[prev])
                    && measures[prev].column == current.column
                    && measures[prev].filter_column == current.filter_column
                    && measures[prev].input_ptype == current.input_ptype
            }) {
                slots.get_or_insert_with(|| (0..measures.len()).collect())[idx] = canonical;
            }
        } else if is_shared_count_distinct(current)
            && let Some(canonical) = (0..idx).find(|&prev| {
                slots.as_ref().is_none_or(|slots| slots[prev] == prev)
                    && is_shared_count_distinct(&measures[prev])
                    && measures[prev].column == current.column
                    && measures[prev].filter_column == current.filter_column
                    && measures[prev].distinct_fields == current.distinct_fields
            })
        {
            slots.get_or_insert_with(|| (0..measures.len()).collect())[idx] = canonical;
        }
    }
    slots.map(Arc::from)
}

pub(super) struct Aggregate<'a> {
    spec: SharedRef<'a, Spec>,
    groups: Option<RowSet<'a>>,
    products: group_products::Pending,
    key_bound: Option<key_bound::Bound>,
    states: ReservedVec<State>,
    compact: Option<compact::Table>,
    specialize: bool,
    distinct: ReservedVec<Option<Distinct<'a>>>,
    canonical_slots: Option<Arc<[usize]>>,
    inputs: inputs::Uses,
    mergeable: bool,
    nested_extrema: Option<ReservedVec<Option<NativeExtreme>>>,
    decimal_totals: Option<ReservedVec<native_decimal_reduce::Total>>,
    decimal_width: usize,
    statistics: Option<statistics::Table>,
    quantiles: Option<quantiles::Table>,
    selections: Option<selections::Table>,
    collections: Option<collections::Table>,
}

impl<'a> Aggregate<'a> {
    pub(super) fn new(spec: &'a Spec, memory: &LiveMemoryPool) -> Result<Self> {
        Self::with_distinct_sets(SharedRef::Borrowed(spec), memory, true, None)
    }

    /// The source lifecycle proves exact cardinality before this scalar update.
    /// Reuse ordinary count overflow handling and native output construction.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn add_metadata_count(
        &mut self,
        rows: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if !self.spec.is_scalar_count_all() || self.groups.is_some() {
            return Err(failed(
                "metadata count requires only scalar COUNT(*) measures",
            ));
        }
        for state in &mut self.states.values {
            context.check_cancelled()?;
            add_count(state, rows)?;
        }
        context.check_cancelled()
    }

    /// Install exact partials only into fresh scalar states, after the
    /// source has proved every input. Finalization stays identical to scans.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn from_integer_facts(
        spec: &'a Spec,
        rows: u64,
        columns: &[crate::local_primitives::native_integer::IntegerColumn<'_>],
        slots: &[Option<usize>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let mut aggregate = Self::new(spec, context.memory())?;
        if aggregate.groups.is_some() || slots.len() != spec.measures.len() {
            return Err(failed(
                "metadata requires one scalar aggregate state per measure",
            ));
        }
        for ((state, measure), slot) in aggregate
            .states
            .values
            .iter_mut()
            .zip(&spec.measures)
            .zip(slots)
        {
            context.check_cancelled()?;
            let Some(slot) = slot else {
                if measure.function != Function::Count || measure.column.is_some() {
                    return Err(failed("metadata measure is missing its column"));
                }
                add_count(state, rows)?;
                continue;
            };
            SignedReduction::apply_facts(columns[*slot].facts, state, measure.function)?;
        }
        Ok(aggregate)
    }

    /// The ordered executor supplies exact distinct counts and one scalar group.
    #[cfg(feature = "vortex-write")]
    pub(super) fn new_ordered(spec: &'a Spec, memory: &LiveMemoryPool) -> Result<Self> {
        if !spec.group_names.is_empty() || !spec.groups.is_empty() {
            return Err(failed("ordered reducer requires one scalar group"));
        }
        Self::with_distinct_sets(SharedRef::Borrowed(spec), memory, false, None)
    }

    fn canonical_slot(&self, index: usize) -> usize {
        self.canonical_slots
            .as_ref()
            .map_or(index, |slots| slots[index])
    }

    fn is_canonical_follower(&self, index: usize) -> bool {
        self.canonical_slot(index) != index
    }

    fn with_distinct_sets(
        spec: SharedRef<'a, Spec>,
        memory: &LiveMemoryPool,
        track_distinct: bool,
        program: Option<&Program>,
    ) -> Result<Self> {
        let canonical_slots = program.and_then(|binding| binding.slots.clone());
        let mut states = ReservedVec::new(memory)?;
        let groups = if spec.group_names.is_empty() {
            states.reserve(spec.measures.len())?;
            for _ in &spec.measures {
                states.values.push(State::default());
            }
            None
        } else {
            Some(RowSet::new_shared(
                Arc::clone(&spec.groups),
                Arc::clone(&spec.group_names),
                memory,
            )?)
        };
        let mut distinct = ReservedVec::new(memory)?;
        distinct.reserve(spec.measures.len())?;
        for (measure_index, measure) in spec.measures.iter().enumerate() {
            let is_leader = canonical_slots
                .as_ref()
                .is_none_or(|slots| slots[measure_index] == measure_index);
            distinct.values.push(
                if let Some(count) = program.and_then(|p| p.set_count.as_ref()) {
                    Some(Distinct::SetCount(set_membership::State::new(
                        count, memory,
                    )?))
                } else if track_distinct && measure.function.is_distinct() && is_leader {
                    if let Some(set) = Distinct::for_integer(measure, groups.is_some(), memory)? {
                        Some(set)
                    } else {
                        Some(Distinct::Rows(RowSet::new_shared(
                            Arc::clone(&measure.distinct_fields),
                            Arc::clone(&DISTINCT_NAMES),
                            memory,
                        )?))
                    }
                } else {
                    None
                },
            );
        }
        let nested_extrema = if spec.measures.iter().any(|measure| {
            native_payload::is_nested(&measure.dtype)
                && matches!(measure.function, Function::Min | Function::Max)
        }) {
            let mut values = ReservedVec::new(memory)?;
            values.reserve(states.values.len())?;
            values.values.resize_with(states.values.len(), || None);
            Some(values)
        } else {
            None
        };
        let decimal_width = spec
            .measures
            .iter()
            .filter(|measure| measure.decimal_source.is_some())
            .count();
        let decimal_totals = if decimal_width == 0 {
            None
        } else {
            let mut totals = ReservedVec::new(memory)?;
            if groups.is_none() {
                totals.reserve(decimal_width)?;
                totals
                    .values
                    .resize(decimal_width, native_decimal_reduce::Total::default());
            }
            Some(totals)
        };
        let statistics = statistics::Table::new(&spec, memory)?;
        let quantiles = quantiles::Table::new(&spec, memory, !track_distinct)?;
        let selections = selections::Table::new(&spec, memory)?;
        let collections = collections::Table::new(&spec, memory, !track_distinct)?;
        observe_computation!(aggregate_states_created += 1);
        Ok(Self {
            spec,
            groups,
            products: group_products::Pending::default(),
            states,
            compact: None,
            specialize: true,
            distinct,
            canonical_slots,
            inputs: program
                .map(|binding| binding.inputs.clone())
                .unwrap_or_default(),
            mergeable: program.is_some_and(|binding| binding.mergeable),
            key_bound: program.and_then(key_bound::Bound::new),
            nested_extrema,
            decimal_totals,
            decimal_width,
            statistics,
            quantiles,
            selections,
            collections,
        })
    }

    pub(crate) fn partial_group_count(&self) -> u64 {
        self.groups
            .as_ref()
            .map_or(1, |groups| groups.rows() as u64)
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn merge_from(
        &mut self,
        mut other: Self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<u64> {
        context.check_cancelled()?;
        if !matches!((&self.spec, &other.spec),
            (SharedRef::Shared(target), SharedRef::Shared(source)) if Arc::ptr_eq(target, source)
        ) {
            return Err(failed("partial states must use the same bound aggregate"));
        }
        if !self.mergeable || !other.mergeable {
            return Err(failed(
                "aggregate specification does not admit contiguous-range state merge",
            ));
        }
        if let Some(groups) = &mut self.groups {
            groups.release_short_groups();
        }
        if let Some(groups) = &mut other.groups {
            groups.release_short_groups();
        }
        self.complete_products(context)?;
        other.complete_products(context)?;
        // Capacity arriving at this merge, including moves. Excludes key owners,
        // variable payloads and scratch. It is neither traffic nor a peak.
        observe_computation!(
            partial_measure_capacity_bytes += other.states.reserved_bytes()
                + other
                    .decimal_totals
                    .as_ref()
                    .map_or(0, ReservedVec::reserved_bytes)
                + other
                    .compact
                    .as_ref()
                    .map_or(0, compact::Table::reserved_bytes)
        );
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            work.counts.partial_merges = work.counts.partial_merges.saturating_add(1);
            work.counts.partial_groups = work
                .counts
                .partial_groups
                .saturating_add(other.partial_group_count());
        })?;
        if self.groups.is_none() {
            if other.groups.is_some() {
                return Err(failed("grouped and scalar aggregate states cannot merge"));
            }
            if let [Some(Distinct::SetCount(target))] = self.distinct.values.as_mut_slice() {
                let [Some(Distinct::SetCount(source))] = other.distinct.values.as_slice() else {
                    return Err(failed("set count partial is absent"));
                };
                self.states.values[0].count = target.merge(source, context)?;
                return Ok(1);
            }
            let mut decimal_index = 0_usize;
            for (measure_index, measure) in self.spec.measures.iter().enumerate() {
                if self.is_canonical_follower(measure_index) {
                    continue;
                }
                if measure.function == Function::CountDistinct {
                    let target = self.distinct.values[measure_index]
                        .as_mut()
                        .ok_or_else(|| failed("distinct target set absent during merge"))?;
                    let source = other.distinct.values[measure_index]
                        .as_mut()
                        .ok_or_else(|| failed("distinct source set absent during merge"))?;
                    let added = distinct_merge::merge_scalar(target, source, context, batch_rows)?;
                    add_count(&mut self.states.values[measure_index], added)?;
                } else if measure.decimal_source.is_some() {
                    let slot = decimal_index;
                    decimal_index += 1;
                    let src_totals = other
                        .decimal_totals
                        .as_ref()
                        .ok_or_else(|| failed("decimal source total absent during merge"))?;
                    let dst_totals = self
                        .decimal_totals
                        .as_mut()
                        .ok_or_else(|| failed("decimal target total absent during merge"))?;
                    dst_totals.values[slot].merge(&src_totals.values[slot])?;
                } else {
                    merge_plain_state(
                        &mut self.states.values[measure_index],
                        &other.states.values[measure_index],
                        measure,
                        context,
                    )?;
                }
            }
            return context.check_cancelled().map(|()| 1);
        }
        let other_rows = other
            .groups
            .as_ref()
            .ok_or_else(|| failed("grouped and scalar aggregate states cannot merge"))?
            .rows();
        if other_rows == 0 {
            return Ok(0);
        }
        let other_count =
            u64::try_from(other_rows).map_err(|_| failed("partial group count overflow"))?;
        if self
            .groups
            .as_ref()
            .is_some_and(|groups| groups.rows() == 0)
        {
            *self = other;
            return context.check_cancelled().map(|()| other_count);
        }
        if batch_rows != 0 && self.append_ordered_totals(&mut other, other_rows, context)? {
            return context.check_cancelled().map(|()| other_count);
        }
        let other_groups = other
            .groups
            .as_ref()
            .ok_or_else(|| failed("grouped source rows absent during merge"))?;
        let spec = self.spec.clone();
        let groups = self
            .groups
            .as_mut()
            .ok_or_else(|| failed("grouped target rows absent during merge"))?;
        #[cfg(feature = "native-plan-observation")]
        let prior_groups = groups.rows();
        let partial = groups.match_partial_groups(other_groups, context)?;
        let matched = partial.is_some();
        if !matched {
            groups.release_transient_caches();
        }
        // Distinct state keys embed worker-local group ordinals. Retain one
        // charged map until their exact sets have been unioned in global order.
        let single_count = matches!(&spec.measures[..], [m] if m.function == Function::Count && m.decimal_source.is_none());
        let keep_mapping = spec
            .measures
            .iter()
            .any(|measure| measure.function == Function::CountDistinct);
        let mut mapped = match partial {
            Some(map) => map,
            None => ReservedVec::new(context.memory())?,
        };
        for batch in other_groups.indexed_batches()? {
            let batch_start = batch.start();
            context.check_cancelled()?;
            let groups = self
                .groups
                .as_mut()
                .ok_or_else(|| failed("grouped target rows absent during merge"))?;
            let targets = if matched {
                let targets = &mut mapped.values[batch_start..][..batch.batch().array.len()];
                groups.complete_partial_groups(batch, targets, context, batch_rows)?;
                &*targets
            } else {
                if !keep_mapping {
                    mapped.values.clear();
                }
                let prior = mapped.values.len();
                groups.intern_merged_batch(
                    batch,
                    context,
                    batch_rows,
                    (!spec.measures.is_empty()).then_some(&mut mapped),
                )?;
                &mapped.values[prior..]
            };
            if spec.measures.is_empty() {
                continue;
            }
            observe_computation!(merge_mapping_entries += targets.len() as u64);
            let total_groups = groups.rows();
            self.reserve_states_for_merged(total_groups, context)?;
            if single_count {
                self.merge_count_range(&other, batch_start, targets, context)?;
                continue;
            }
            for (local_row, &target_group) in targets.iter().enumerate() {
                if local_row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                self.merge_group_measures(
                    &other,
                    &spec,
                    batch_start + local_row,
                    target_group,
                    context,
                )?;
            }
        }
        #[cfg(feature = "native-plan-observation")]
        if let Some(groups) = &self.groups {
            // Each source ordinal is unique within its own partial.
            observe_computation!(
                existing_group_matches += (other_rows - (groups.rows() - prior_groups)) as u64,
                merge_mapping_capacity_bytes += mapped.reserved_bytes(),
            );
        }
        if keep_mapping {
            distinct_merge::merge_grouped(self, &other, &mapped.values, context, batch_rows)?;
        }
        context.check_cancelled().map(|()| other_count)
    }

    /// Ordinary contiguous batches and a range's selected positions both
    /// merge the same original group states, including shared measure slots.
    fn merge_group_measures(
        &mut self,
        other: &Self,
        spec: &Spec,
        src_group: usize,
        target_group: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut decimal_index = 0_usize;
        for (measure_index, measure) in spec.measures.iter().enumerate() {
            if self.is_canonical_follower(measure_index) {
                continue;
            }
            if measure.function == Function::CountDistinct {
                // Partial counts overlap. Only the set union below may
                // update this accumulator, after group remapping.
                continue;
            }
            if measure.decimal_source.is_some() {
                let slot = decimal_index;
                decimal_index += 1;
                let src_total = other
                    .decimal_totals
                    .as_ref()
                    .ok_or_else(|| failed("decimal source total absent during merge"))?
                    .values[src_group * other.decimal_width + slot];
                let dst_totals = self
                    .decimal_totals
                    .as_mut()
                    .ok_or_else(|| failed("decimal target total absent during merge"))?;
                dst_totals.values[target_group * self.decimal_width + slot].merge(&src_total)?;
            } else if let (Some(target), Some(input)) = (&mut self.compact, &other.compact)
                && target.merge_additive(input, measure_index, target_group, src_group)?
            {
                observe_computation!(typed_measure_merges += 1);
            } else {
                observe_computation!(general_measure_merges += 1);
                let src_state = other.extract_group_state(measure_index, src_group)?;
                self.merge_group_state(measure_index, measure, target_group, &src_state, context)?;
            }
        }
        Ok(())
    }

    fn only_decimal_totals(&self) -> bool {
        self.decimal_width != 0
            && self.decimal_width == self.spec.measures.len()
            && self
                .spec
                .measures
                .iter()
                .all(|measure| matches!(measure.function, Function::Sum | Function::Avg))
    }

    /// Compact group ordinals and decimal states have the same order. If both
    /// workers already proved it, concatenate closed totals and combine only
    /// the open boundary. Other measures keep their ordinary state merge.
    fn append_ordered_totals(
        &mut self,
        other: &mut Self,
        source_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if !self.only_decimal_totals() {
            return Ok(false);
        }
        let groups = self
            .groups
            .as_mut()
            .ok_or_else(|| failed("ordered target groups absent"))?;
        let rows = groups.rows();
        let Some(shared) = groups.append_ordered_groups(&mut other.groups, context)? else {
            return Ok(false);
        };
        let width = self.decimal_width;
        let (Some(target), Some(source)) = (&mut self.decimal_totals, &other.decimal_totals) else {
            return Err(failed("ordered decimal partial state absent"));
        };
        if rows.checked_mul(width) != Some(target.values.len())
            || source_rows.checked_mul(width) != Some(source.values.len())
        {
            return Err(failed("ordered decimal state extent changed"));
        }
        let incoming = if shared {
            let (first, rest) = source.values.split_at(width);
            for (open, next) in target.values[(rows - 1) * width..].iter_mut().zip(first) {
                open.merge(next)?;
            }
            rest
        } else {
            &source.values[..]
        };
        target.reserve(incoming.len())?;
        for block in incoming.chunks(4096) {
            context.check_cancelled()?;
            target.values.extend_from_slice(block);
        }
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.ordered_groups_appended += (source_rows - usize::from(shared)) as u64;
            counts.ordered_group_boundaries += u64::from(shared);
        });
        Ok(true)
    }

    /// Input batches and remapped worker groups use the same storage decision.
    /// Only an input batch can establish a new typed representation.
    fn reserve_group_states(
        &mut self,
        groups: usize,
        input: Option<&DType>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        // Plain decimal sums and means update, merge and finalize exclusively
        // from decimal_totals. DISTINCT needs the ordinary ordinal slots too.
        if self.only_decimal_totals() {
            return Ok(());
        }
        let count = groups
            .checked_mul(self.spec.measures.len())
            .ok_or_else(|| failed("aggregate state cardinality overflow"))?;
        if let Some(table) = &mut self.compact {
            table.reserve_groups(groups, context)?;
        } else if self.specialize
            && self.states.values.is_empty()
            && let Some(dtype) = input
            && let Some(table) =
                compact::Table::specialize_dtype(&self.spec, dtype, groups, context)?
        {
            self.compact = Some(table);
        } else if let Some(table) =
            compact::Table::promote(&self.spec, &self.states.values, groups, context)?
        {
            self.compact = Some(table);
            // The new pages own complete old totals before these credits drop.
            self.states = ReservedVec::new(context.memory())?;
        } else {
            self.states.reserve(count - self.states.values.len())?;
            self.states.values.resize_with(count, State::default);
        }
        Ok(())
    }

    fn reserve_decimal_totals(&mut self, groups: usize) -> Result<()> {
        if let Some(totals) = &mut self.decimal_totals {
            let count = groups
                .checked_mul(self.decimal_width)
                .ok_or_else(|| failed("decimal aggregate state cardinality overflow"))?;
            totals.reserve(count - totals.values.len())?;
            totals
                .values
                .resize(count, native_decimal_reduce::Total::default());
        }
        Ok(())
    }

    fn reserve_states_for_merged(
        &mut self,
        groups: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.reserve_group_states(groups, None, context)?;
        self.reserve_decimal_totals(groups)
    }

    fn extract_group_state(&self, measure_index: usize, group: usize) -> Result<State> {
        if let Some(table) = &self.compact {
            return Ok(table.extract_state(measure_index, group));
        }
        let width = self.spec.measures.len();
        self.states
            .values
            .get(group * width + measure_index)
            .cloned()
            .ok_or_else(|| failed("source aggregate state index absent during merge"))
    }

    fn merge_group_state(
        &mut self,
        measure_index: usize,
        measure: &Measure,
        target_group: usize,
        src_state: &State,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Some(table) = &mut self.compact {
            if table.merge_state(measure_index, measure, target_group, src_state, context)? {
                return Ok(());
            }
            table.restore(&self.spec, &mut self.states, context)?;
            self.compact = None;
            self.specialize = false;
        }
        let width = self.spec.measures.len();
        merge_plain_state(
            &mut self.states.values[target_group * width + measure_index],
            src_state,
            measure,
            context,
        )
    }

    fn reserve_states(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.reserve_states_dtype(array.dtype(), context)
    }

    fn reserve_states_dtype(
        &mut self,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        #[cfg(test)]
        let _cost = super::native_relational_grouped_cost::scope(
            super::native_relational_grouped_cost::Phase::StateReservation,
        );
        let groups = self.groups.as_ref().map_or(1, RowSet::rows);
        if self.groups.is_some() {
            self.reserve_group_states(groups, Some(dtype), context)?;
        }
        if let Some(extrema) = &mut self.nested_extrema {
            extrema.reserve(self.states.values.len() - extrema.values.len())?;
            extrema
                .values
                .resize_with(self.states.values.len(), || None);
        }
        self.reserve_decimal_totals(groups)?;
        if let Some(statistics) = &mut self.statistics {
            statistics.reserve_groups(groups)?;
        }
        if let Some(quantiles) = &mut self.quantiles {
            quantiles.reserve_groups(groups)?;
        }
        if let Some(selections) = &mut self.selections {
            selections.reserve_groups(groups)?;
        }
        if let Some(collections) = &mut self.collections {
            collections.reserve_groups(groups, context.memory())?;
        }
        Ok(())
    }

    pub(super) fn consume(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        self.consume_inner(array, context, batch_rows, true)?;
        #[cfg(all(test, feature = "native-plan-observation", feature = "vortex-write"))]
        capture::completed(&self.spec, array, context)?;
        Self::record_delivery(array.len(), context)
    }

    fn record_delivery(rows: usize, context: &NativeExecutionContext<'_>) -> Result<()> {
        #[cfg(not(feature = "native-plan-observation"))]
        let _ = (rows, context);
        observe_computation!(aggregate_batches += 1);
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            work.counts.aggregate_value_rows =
                work.counts.aggregate_value_rows.saturating_add(rows as u64);
        })?;
        Ok(())
    }

    /// An admitted range contributes only a capacity estimate. Key bounds,
    /// order and uniqueness come from the first completed input batch.
    pub(super) fn consume_range_batch(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        count_partial: bool,
        range_rows: usize,
    ) -> Result<()> {
        // A wider physical input must not change the first sample's
        // density. Repeated keys later in the same reader batch can otherwise
        // suppress the checked directory before it sees the next key span.
        const SAMPLE_ROWS: usize = 2048;
        observe_computation!(
            aggregate_range_deliveries += 1,
            aggregate_range_rows += array.len() as u64
        );
        let sample = range_rows != 0
            && self
                .groups
                .as_ref()
                .is_some_and(|groups| groups.rows() == 0)
            && matches!(&self.spec.groups[..], [(_, DType::Primitive(p, _))] if p.is_int())
            && matches!(&self.spec.measures[..], [m] if m.function == Function::Count && m.filter_column.is_none());
        if !sample {
            return self.consume_batch(array, context, batch_rows, count_partial);
        }
        let wide = batch_rows > SAMPLE_ROWS && array.len() > SAMPLE_ROWS;
        let first = if wide {
            &array.slice(0..SAMPLE_ROWS).map_err(vortex_error)?
        } else {
            array
        };
        self.consume_batch(first, context, batch_rows, count_partial)?;
        if let Some(groups) = &mut self.groups {
            groups.review_count_sample(first.len(), range_rows, context)?;
        }
        if wide {
            let tail = array
                .slice(SAMPLE_ROWS..array.len())
                .map_err(vortex_error)?;
            self.consume_batch(&tail, context, batch_rows, count_partial)?;
        }
        Ok(())
    }

    /// Ordinary and range-local producers honor the same bound ordering proof.
    pub(super) fn consume_batch(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        count_partial: bool,
    ) -> Result<()> {
        if count_partial {
            return self.consume_reordered_count(array, context, batch_rows);
        }
        if let (Some(bound), Some(groups)) = (&mut self.key_bound, &self.groups)
            && let Some(selected) = bound.select(&self.spec, groups.table(), array, context)?
        {
            if selected.is_empty() {
                return context.check_cancelled();
            }
            let subset = selected.select(array, context)?;
            drop(selected);
            return self.consume(&subset, context, batch_rows);
        }
        self.consume(array, context, batch_rows)
    }

    /// Only an immediate total sort consumer may change first-seen group order.
    /// Spill and ordinary callers keep `consume` and its existing ordering.
    pub(super) fn consume_reordered_count(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        if count_partial::try_consume(self, array, context, batch_rows)? {
            Ok(())
        } else {
            self.consume(array, context, batch_rows)
        }
    }

    fn prepare_compact(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.prepare_compact_dtype(array.dtype(), context)
    }

    fn prepare_compact_dtype(
        &mut self,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Some(table) = &self.compact
            && !table.accepts_dtype(&self.spec, dtype, context)
        {
            // Keep old state and credit until ordinary storage is ready.
            table.restore(&self.spec, &mut self.states, context)?;
            self.compact = None;
            self.specialize = false;
        }
        Ok(())
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn consume_ordered_base(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        self.consume_inner(array, context, batch_rows, false)
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn add_ordered_distinct(&mut self, measure: usize, count: u64) -> Result<()> {
        if self.groups.is_some()
            || self.spec.measures.get(measure).map(|value| value.function)
                != Some(Function::CountDistinct)
            || self
                .distinct
                .values
                .get(measure)
                .is_none_or(Option::is_some)
        {
            return Err(failed("ordered distinct counter has incompatible state"));
        }
        let state = self
            .states
            .values
            .get_mut(measure)
            .ok_or_else(|| failed("ordered distinct accumulator is absent"))?;
        state.count = state
            .count
            .checked_add(count)
            .ok_or_else(|| failed("distinct count overflow"))?;
        Ok(())
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn add_ordered_quantiles(
        &mut self,
        measures: &[usize],
        values: &KeyColumn,
        rows: std::ops::Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if measures
            .iter()
            .any(|&index| self.spec.measures[index].function.is_quantile())
        {
            self.quantiles
                .as_mut()
                .ok_or_else(|| failed("ordered quantile state is absent"))?
                .consume_ordered(&self.spec, measures, values, rows, context)?;
        }
        Ok(())
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn add_ordered_collection(
        &mut self,
        measure: usize,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let specification = self
            .spec
            .measures
            .get(measure)
            .ok_or_else(|| failed("ordered collection measure is absent"))?;
        self.collections
            .as_mut()
            .ok_or_else(|| failed("ordered collection state is absent"))?
            .consume(
                measure,
                specification,
                &GroupOrdinals::Scalar(array.len()),
                array,
                context,
            )
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn add_ordered_set(
        &mut self,
        index: usize,
        column: &ArrayRef,
        selected: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if selected.is_empty() {
            return Ok(());
        }
        self.collections
            .as_mut()
            .ok_or_else(|| failed("ordered set state is absent"))?
            .append_set(index, &self.spec.measures[index], column, selected, context)
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn add_ordered_distinct_values(
        &mut self,
        measure: usize,
        values: &KeyColumn,
        rows: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let specification = self
            .spec
            .measures
            .get(measure)
            .ok_or_else(|| failed("ordered distinct measure is absent"))?;
        if self.groups.is_some()
            || !matches!(
                specification.function,
                Function::SumDistinct | Function::AvgDistinct
            )
            || self
                .distinct
                .values
                .get(measure)
                .is_none_or(Option::is_some)
        {
            return Err(failed("ordered distinct values have incompatible state"));
        }
        let decimal_index = self.spec.measures[..measure]
            .iter()
            .filter(|measure| measure.decimal_source.is_some())
            .count();
        for (offset, &row) in rows.iter().enumerate() {
            if offset.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let decimal = if specification.decimal_source.is_some() {
                Some(
                    self.decimal_totals
                        .as_mut()
                        .ok_or_else(|| failed("ordered distinct decimal state absent"))?
                        .values
                        .get_mut(decimal_index)
                        .ok_or_else(|| failed("ordered distinct decimal slot absent"))?,
                )
            } else {
                None
            };
            update_distinct(
                &mut self.states.values[measure],
                decimal,
                specification,
                Some(values.raw_cell(row)?),
                context,
            )?;
        }
        Ok(())
    }

    fn consume_inner(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        accumulate_distinct_values: bool,
    ) -> Result<()> {
        #[cfg(test)]
        let _cost = super::native_relational_grouped_cost::scope(
            super::native_relational_grouped_cost::Phase::AggregateRemainder,
        );
        context.check_cancelled()?;
        if let [Some(Distinct::SetCount(state))] = self.distinct.values.as_mut_slice() {
            self.states.values[0].count = state.consume(array, context)?;
            return Ok(());
        }
        if self.spec.measures.is_empty()
            && let Some(groups) = &mut self.groups
        {
            groups.insert_batch(array.clone(), None, context, batch_rows, None)?;
            return context.check_cancelled();
        }
        self.prepare_compact(array, context)?;
        let mut slots;
        let all_ordinals = if let Some(groups) = &mut self.groups {
            // Reuse the first allocation's worth of established positions on
            // the stack. A miss still resolves the full span in source order.
            slots = [0; 8];
            match groups.intern_delivery(array, context, batch_rows, &mut slots)? {
                Some(mapping) => GroupOrdinals::Grouped(mapping),
                None => GroupOrdinals::Known(&slots[..array.len()]),
            }
        } else {
            GroupOrdinals::Scalar(array.len())
        };
        self.reserve_states(array, context)?;
        if let Some(table) = &mut self.compact
            && table.consume_companions(&self.spec, array, &all_ordinals, context)?
        {
            return Ok(());
        }
        self.consume_measures(
            array,
            &all_ordinals,
            context,
            batch_rows,
            accumulate_distinct_values,
        )
    }

    #[allow(clippy::too_many_lines)] // Keep the shared typed measure update loop and its ordering contract together.
    fn consume_measures(
        &mut self,
        array: &ArrayRef,
        all_ordinals: &GroupOrdinals<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        accumulate_distinct_values: bool,
    ) -> Result<()> {
        let mut decimal_index = 0;
        let mut prepared: Option<PreparedColumn<'_>> = None;
        let mut inputs = self.inputs.start();
        let mut selection_groups = None;
        let mut selected_filter = None;
        let mut selected = None;
        let mut numeric_reuse_from = None;
        let mut completed_end = 0;
        for (measure_index, measure) in self.spec.measures.iter().enumerate() {
            context.check_cancelled()?;
            if measure_index < completed_end {
                continue;
            }
            if self.is_canonical_follower(measure_index) {
                if matches!(measure.function, Function::Sum | Function::Avg) && !array.is_empty() {
                    numeric_reuse::record_copy(array.len(), context)?;
                }
                continue;
            }
            if let Some(inputs) = &mut inputs {
                inputs.advance(measure_index, &mut prepared, context)?;
            }
            let reuse_from = numeric_reuse_from.take();
            let filter = measure.filter_column.as_deref();
            if selected_filter != Some(filter) {
                // Release the old domain and its value owners before preparing
                // a different selection. Only completed identical domains are reused.
                prepared = None;
                drop(selected.take());
                selected = filter::select(array, all_ordinals, measure, context)?;
                selected_filter = Some(filter);
            }
            let (array, ordinals) = selected
                .as_ref()
                .map_or((array, all_ordinals), |input| (&input.array, &input.groups));
            if measure.function.is_collection() && !measure.function.is_distinct() {
                if accumulate_distinct_values {
                    self.collections
                        .as_mut()
                        .ok_or_else(|| failed("collection aggregate state is absent"))?
                        .consume(measure_index, measure, ordinals, array, context)?;
                }
                prepared = None;
                continue;
            }
            if measure.function.is_selector() {
                let filtered_groups;
                let groups = if selected.is_some() {
                    filtered_groups = selections::Groups::new(ordinals, context)?;
                    &filtered_groups
                } else {
                    if selection_groups.is_none() {
                        selection_groups = Some(selections::Groups::new(all_ordinals, context)?);
                    }
                    selection_groups.as_ref().expect("bound selector groups")
                };
                self.selections
                    .as_mut()
                    .ok_or_else(|| failed("selector aggregate state is absent"))?
                    .consume(measure_index, measure, groups, array, context)?;
                prepared = None;
                continue;
            }
            let decimal_slot = measure.decimal_source.map(|_| {
                let slot = decimal_index;
                decimal_index += 1;
                slot
            });
            if measure.function.uses_statistics()
                && self
                    .statistics
                    .as_ref()
                    .is_some_and(|table| !table.needs_input(measure_index))
            {
                continue;
            }
            if measure.function.is_quantile()
                && self
                    .quantiles
                    .as_ref()
                    .is_some_and(|table| !table.needs_input(measure_index))
            {
                continue;
            }
            if !accumulate_distinct_values && measure.function.is_distinct() {
                prepared = None;
                continue;
            }
            #[cfg(test)]
            let preparation_cost = super::native_relational_grouped_cost::scope(
                super::native_relational_grouped_cost::Phase::MeasurePreparation,
            );
            let column = measure
                .column
                .as_ref()
                .map(|name| logical_field_from_native_array(array, name))
                .transpose()?;
            observe_computation!(aggregate_column_resolutions += u64::from(column.is_some()));
            if matches!(ordinals, GroupOrdinals::Scalar(_))
                && self.compact.is_none()
                && matches!(
                    measure.function,
                    Function::Sum | Function::Avg | Function::Min | Function::Max
                )
                && decimal_slot.is_none()
                && reuse_from.is_none()
                && let Some(source) = &column
                && let Some(end) = integer_blocks::consume_encoded_integer(
                    &self.spec.measures,
                    self.canonical_slots.as_deref(),
                    &mut self.states.values,
                    measure_index,
                    source,
                    context,
                )?
            {
                completed_end = end;
                prepared = None;
                continue;
            }
            let count_validity = measure.function == Function::Count && column.is_some();
            let need_hash = measure.function.is_distinct();
            let reused = prepared.as_ref().is_some_and(|prior| {
                column
                    .as_ref()
                    .is_some_and(|column| prior.matches(measure, column, count_validity, need_hash))
            });
            observe_computation!(aggregate_column_reuses += u64::from(reused));
            if !reused {
                prepared = None;
                if let (Some(name), Some(array)) = (measure.column.as_deref(), &column) {
                    let (validity, values, hashable) = if count_validity {
                        observe_computation!(aggregate_validity_preparations += 1);
                        (Some(parent_validity(array, context)?), None, false)
                    } else {
                        observe_computation!(also_debug; aggregate_value_preparations += 1);
                        let prepared_keys = if need_hash {
                            KeyColumn::for_membership_with_float_policy(
                                array,
                                &mut context.native_session().create_execution_ctx(),
                                context.memory(),
                                context.cancellation(),
                                context.float_policy(),
                            )?
                        } else {
                            keys(array, context)?
                        };
                        (None, Some(prepared_keys), need_hash)
                    };
                    prepared = Some(PreparedColumn {
                        name,
                        filter: measure.filter_column.as_deref(),
                        hashable,
                        source: array.clone(),
                        values,
                        validity,
                        completed_numeric_policy: None,
                    });
                }
            }
            if let Some(inputs) = &mut inputs {
                inputs.completed(measure_index, prepared.as_ref());
            }
            let values = prepared.as_ref().and_then(|column| column.values.as_ref());
            let validity = prepared
                .as_ref()
                .and_then(|column| column.validity.as_ref());
            #[cfg(test)]
            drop(preparation_cost);
            let next_is_canonical = self
                .spec
                .measures
                .get(measure_index + 1)
                .is_some_and(|_| !self.is_canonical_follower(measure_index + 1));
            if let Some(table) = &mut self.compact {
                #[cfg(test)]
                let _cost = super::native_relational_grouped_cost::scope(
                    super::native_relational_grouped_cost::Phase::TypedUpdates,
                );
                if matches!(measure.function, Function::Min | Function::Max)
                    && let Some(KeyColumn::Numeric(owner)) = values
                {
                    let input = prepared.as_ref().expect("numeric column is prepared");
                    if let Some(end) = table.consume_pair(
                        &self.spec,
                        measure_index,
                        ordinals,
                        &input.source,
                        owner,
                        input.completed_numeric_policy,
                        context,
                    )? {
                        completed_end = end;
                        if end == measure_index + 3 {
                            let valid = owner.validity().clone();
                            let input = prepared.as_mut().expect("numeric column is prepared");
                            input.values = None;
                            input.validity = Some(valid);
                            input.completed_numeric_policy = None;
                        }
                        continue;
                    }
                }
                let reuse_next = matches!(measure.function, Function::Sum | Function::Avg)
                    && next_is_canonical
                    && matches!(values, Some(KeyColumn::Numeric(owner)) if owner.len() != 0)
                    && table.admit_next(
                        &self.spec,
                        measure_index,
                        array,
                        column.as_ref().expect("numeric input column is bound"),
                        context,
                    )?;
                if let Some(source) = reuse_from {
                    table.copy_completed(source, measure_index, ordinals.len(), context)?;
                } else {
                    table.consume(measure_index, measure, ordinals, values, validity, context)?;
                }
                numeric_reuse_from = reuse_next.then_some(measure_index);
                if matches!(measure.function, Function::Sum | Function::Avg)
                    && matches!(values, Some(KeyColumn::Numeric(_)))
                {
                    prepared
                        .as_mut()
                        .expect("numeric column is prepared")
                        .completed_numeric_policy = Some(context.float_policy());
                }
                continue;
            }
            #[cfg(test)]
            let _cost = super::native_relational_grouped_cost::scope(
                super::native_relational_grouped_cost::Phase::OtherUpdates,
            );
            if measure.function.is_quantile() {
                self.quantiles
                    .as_mut()
                    .ok_or_else(|| failed("quantile aggregate state is absent"))?
                    .consume(
                        measure_index,
                        ordinals,
                        values.ok_or_else(|| failed("quantile input is absent"))?,
                        context,
                    )?;
                continue;
            }
            if measure.function.uses_statistics() {
                let secondary = measure
                    .secondary_column
                    .as_deref()
                    .map(|name| keys(&logical_field_from_native_array(array, name)?, context))
                    .transpose()?;
                self.statistics
                    .as_mut()
                    .ok_or_else(|| failed("statistical aggregate state is absent"))?
                    .consume(
                        measure_index,
                        ordinals,
                        values.ok_or_else(|| failed("statistical input column is absent"))?,
                        secondary.as_ref(),
                        context,
                    )?;
                continue;
            }
            if measure.function == Function::Count {
                let width = self.spec.measures.len();
                ordinals.count_runs(
                    column.is_some(),
                    validity.map(CountValidity::Mask),
                    None,
                    context,
                    |group, run| {
                        run.apply(&mut self.states.values[group * width + measure_index].count)
                    },
                )?;
                continue;
            }
            if let Some(distinct) = self.distinct.values[measure_index].as_mut() {
                let states = &mut self.states.values;
                let distinct = match distinct {
                    Distinct::Integer(set) => {
                        if batch_rows == 0 || !matches!(ordinals, GroupOrdinals::Scalar(_)) {
                            return Err(failed("invalid scalar distinct input"));
                        }
                        let added = set.consume(
                            values.ok_or_else(|| failed("distinct input is absent"))?,
                            ordinals.len(),
                            context,
                        )?;
                        add_count(&mut states[measure_index], added)?;
                        continue;
                    }
                    Distinct::GroupedInteger(set) => {
                        if batch_rows == 0 || matches!(ordinals, GroupOrdinals::Scalar(_)) {
                            return Err(failed("invalid grouped distinct input"));
                        }
                        let width = self.spec.measures.len();
                        set.consume(
                            values.ok_or_else(|| failed("distinct input is absent"))?,
                            ordinals,
                            context,
                            |group, added| {
                                distinct_merge::record(states, width, measure_index, group, added)
                            },
                        )?;
                        continue;
                    }
                    Distinct::Rows(set) => set,
                    Distinct::SetCount(_) => {
                        return Err(failed("set membership requires its scalar input"));
                    }
                };
                if measure.function == Function::CollectSet {
                    self.collections
                        .as_mut()
                        .ok_or_else(|| failed("collect_set state is absent"))?
                        .insert_distinct(
                            measure_index,
                            distinct,
                            &super::native_relational_rows::DistinctMeasureRows {
                                measure_column: column
                                    .as_ref()
                                    .ok_or_else(|| failed("collect_set input is absent"))?,
                                measure_values: values
                                    .ok_or_else(|| failed("collect_set keys are absent"))?,
                                group_count: states.len() / self.spec.measures.len(),
                                group_at: |row| Ok((ordinals.at(row), None)),
                            },
                            context,
                            batch_rows,
                        )?;
                    continue;
                }
                let decimal_totals = &mut self.decimal_totals;
                let width = self.spec.measures.len();
                let decimal_width = self.decimal_width;
                accumulate_distinct(
                    distinct,
                    ordinals,
                    column.as_ref().expect("bound distinct column"),
                    values.expect("bound distinct values"),
                    states.len() / width,
                    measure.function != Function::CountDistinct,
                    context,
                    batch_rows,
                    &mut |group, value| {
                        let index = group
                            .checked_mul(width)
                            .and_then(|index| index.checked_add(measure_index))
                            .ok_or_else(|| failed("distinct state index overflow"))?;
                        let state = states
                            .get_mut(index)
                            .ok_or_else(|| failed("distinct group has no accumulator"))?;
                        let decimal = decimal_slot
                            .map(|slot| {
                                let index = group
                                    .checked_mul(decimal_width)
                                    .and_then(|index| index.checked_add(slot))
                                    .ok_or_else(|| {
                                        failed("distinct decimal state index overflow")
                                    })?;
                                decimal_totals
                                    .as_mut()
                                    .ok_or_else(|| failed("distinct decimal state absent"))?
                                    .values
                                    .get_mut(index)
                                    .ok_or_else(|| failed("distinct decimal slot absent"))
                            })
                            .transpose()?;
                        update_distinct(state, decimal, measure, value, context)
                    },
                )?;
                continue;
            }
            if let Some(source) = measure.decimal_source {
                let totals = self
                    .decimal_totals
                    .as_mut()
                    .ok_or_else(|| failed("decimal aggregate state absent"))?;
                decimal_blocks::accumulate(
                    &mut totals.values,
                    ordinals,
                    values.ok_or_else(|| failed("decimal aggregate input absent"))?,
                    self.decimal_width,
                    decimal_slot.ok_or_else(|| failed("decimal aggregate slot absent"))?,
                    source,
                    context,
                )?;
                continue;
            }
            if matches!(measure.function, Function::Sum | Function::Avg)
                && let Some(KeyColumn::Numeric(owner)) = values
            {
                let reuse_next = owner.len() != 0
                    && self
                        .spec
                        .measures
                        .get(measure_index + 1)
                        .is_some_and(|_| !self.is_canonical_follower(measure_index + 1))
                    && numeric_reuse::admit_next(
                        &self.spec,
                        measure_index,
                        array,
                        column.as_ref().expect("numeric input column is bound"),
                        &self.states.values,
                        context,
                    )?;
                if let Some(source) = reuse_from {
                    numeric_reuse::copy_completed(
                        &mut self.states.values,
                        self.spec.measures.len(),
                        source,
                        measure_index,
                        owner.len(),
                        context,
                    )?;
                } else {
                    accumulate_numeric(
                        &mut self.states.values,
                        ordinals,
                        self.spec.measures.len(),
                        measure_index,
                        owner,
                        None,
                        context,
                    )?;
                }
                numeric_reuse_from = reuse_next.then_some(measure_index);
                prepared
                    .as_mut()
                    .expect("numeric column is prepared")
                    .completed_numeric_policy = Some(context.float_policy());
                continue;
            }
            if matches!(measure.function, Function::Min | Function::Max)
                && let Some(KeyColumn::Numeric(owner)) = values
            {
                if let Some(end) = extrema_pair::accumulate(
                    &self.spec,
                    measure_index,
                    &mut self.states.values,
                    ordinals,
                    &prepared
                        .as_ref()
                        .expect("numeric column is prepared")
                        .source,
                    owner,
                    context,
                )? {
                    completed_end = end;
                    if end == measure_index + 3 {
                        // COUNT would replace value preparation with this same
                        // source's executed mask. Keep that ownership/reuse state.
                        let valid = owner.validity().clone();
                        let prepared = prepared.as_mut().expect("numeric column is prepared");
                        prepared.values = None;
                        prepared.validity = Some(valid);
                    }
                    continue;
                }
                extrema::accumulate(
                    &mut self.states.values,
                    ordinals,
                    self.spec.measures.len(),
                    measure_index,
                    measure.function == Function::Min,
                    owner,
                    context,
                )?;
                continue;
            }
            for (row, group) in ordinals.iter() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let state_index = group * self.spec.measures.len() + measure_index;
                if let Some(extrema) = &mut self.nested_extrema
                    && native_payload::is_nested(&measure.dtype)
                {
                    update_native_extreme(
                        &mut extrema.values[state_index],
                        measure,
                        column
                            .as_ref()
                            .ok_or_else(|| failed("nested extremum column absent"))?,
                        values.ok_or_else(|| failed("nested extremum keys absent"))?,
                        row,
                        context,
                    )?;
                    continue;
                }
                let state = &mut self.states.values[state_index];
                let value = values.map(|values| values.raw_cell(row)).transpose()?;
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|counts| {
                    counts.aggregate_row_updates += 1;
                });
                update(state, measure, value, context)?;
            }
        }
        context.check_cancelled()
    }
}

fn update_integer_parts(count: &mut u64, sum: &mut NumericAggregateSum, value: i128) -> Result<()> {
    update_count(count, 1)?;
    sum.add_i128(value);
    if !sum.is_finite() {
        return Err(failed("aggregate sum became nonfinite"));
    }
    Ok(())
}

fn update_numeric(
    state: &mut State,
    value: f64,
    integer: bool,
    policy: shardloom_core::FloatPolicy,
) -> Result<()> {
    update_numeric_parts(
        &mut state.count,
        &mut state.sum,
        &mut state.specials,
        value,
        integer,
        policy,
    )
}

fn update_numeric_parts(
    count: &mut u64,
    sum: &mut NumericAggregateSum,
    specials: &mut super::native_float_total::Specials,
    value: f64,
    integer: bool,
    policy: shardloom_core::FloatPolicy,
) -> Result<()> {
    // raw_cell validated a nonfinite input before update changed the count.
    if !policy.admits(value) {
        validate_finite_scalar(value)?;
    }
    update_count(count, 1)?;
    if specials.add(value)? {
        return Ok(());
    }
    sum.add(value, integer);
    if !sum.is_finite() {
        return Err(failed("aggregate sum became nonfinite"));
    }
    Ok(())
}

fn accumulate_numeric(
    states: &mut [State],
    ordinals: &GroupOrdinals,
    width: usize,
    measure_index: usize,
    owner: &NativeNumericOwner,
    rows: Option<&[usize]>,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    if owner.is_integer() {
        if let GroupOrdinals::Scalar(len) = ordinals
            && owner.ptype() != PType::U64
            && states[measure_index].admits_integer_total(*len)
        {
            ordinals.bind_numeric(owner, rows)?;
            return states[measure_index].add_integer_batch(owner, rows, context);
        }
        return ordinals.visit_integer(owner, rows, context, |group, value| {
            let state = &mut states[group * width + measure_index];
            update_integer_parts(&mut state.count, &mut state.sum, value)
        });
    }
    ordinals.visit_numeric(owner, rows, context, |group, value, integer| {
        update_numeric(
            &mut states[group * width + measure_index],
            value,
            integer,
            context.float_policy(),
        )
    })
}

fn update_native_extreme(
    state: &mut Option<NativeExtreme>,
    measure: &Measure,
    array: &ArrayRef,
    values: &KeyColumn,
    row: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    if values.is_null(row)? {
        return Ok(());
    }
    let replace = match state {
        None => true,
        Some(prior) => {
            let order = values.compare_at(row, &prior.key, 0)?;
            match measure.function {
                Function::Min => order.is_lt(),
                Function::Max => order.is_gt(),
                _ => return Err(failed("nested aggregate output requires MIN or MAX")),
            }
        }
    };
    if replace {
        let selected = native_payload::take_range(array, row..row + 1, &measure.dtype, context)?;
        let key = keys(&selected, context)?;
        // Construct while the previous owner is still credited. Only selected
        // child buffers survive the input batch, and replacement then drops it.
        *state = Some(NativeExtreme {
            array: selected,
            key,
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)] // A bounded batch updates one measure's state through the shared exact set.
fn accumulate_distinct(
    distinct: &mut RowSet<'_>,
    groups: &GroupOrdinals,
    column: &ArrayRef,
    values: &KeyColumn,
    group_count: usize,
    observe_values: bool,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(usize, Option<Cell>) -> Result<()>,
) -> Result<()> {
    if groups.len() != values.len() || column.len() != values.len() {
        return Err(failed("distinct measure and group lengths differ"));
    }
    let distinct_rows = super::native_relational_rows::DistinctMeasureRows {
        measure_column: column,
        measure_values: values,
        group_count,
        group_at: |row| Ok((groups.at(row), None)),
    };
    insert_distinct_rows(
        distinct,
        &distinct_rows,
        observe_values,
        context,
        batch_rows,
        consume,
    )
}

/// Apply only newly retained pairs to the accumulator. Both input and
/// remapped partials borrow the keys prepared during publication.
fn insert_distinct_rows(
    distinct: &mut RowSet<'_>,
    rows: &impl super::native_relational_rows::Rows,
    observe_values: bool,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(usize, Option<Cell>) -> Result<()>,
) -> Result<()> {
    distinct.insert_rows(rows, context, batch_rows, &mut |batch| {
        let groups = batch.key(0)?;
        let values = observe_values.then(|| batch.key(1)).transpose()?;
        for row in 0..batch.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Cell::NonnegativeInteger(group) = groups.cell(row)? else {
                return Err(failed("distinct group ordinal is invalid"));
            };
            consume(
                usize::try_from(group).map_err(vortex_error)?,
                values.map(|values| values.raw_cell(row)).transpose()?,
            )?;
        }
        Ok(())
    })
}

fn update_distinct(
    state: &mut State,
    decimal: Option<&mut native_decimal_reduce::Total>,
    measure: &Measure,
    value: Option<Cell>,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    if measure.function == Function::CountDistinct {
        return add_count(state, 1);
    }
    if let Some(source) = measure.decimal_source {
        let Some(Cell::Decimal(value, actual)) = value else {
            return Err(failed("distinct decimal observation changed type"));
        };
        if source != actual {
            return Err(failed("distinct decimal observation changed metadata"));
        }
        decimal
            .ok_or_else(|| failed("distinct decimal accumulator absent"))?
            .add(value, source)
    } else {
        update(state, measure, value, context)
    }
}

fn add_count(state: &mut State, count: u64) -> Result<()> {
    update_count(&mut state.count, count)
}

fn update_count(state: &mut u64, count: u64) -> Result<()> {
    *state = state
        .checked_add(count)
        .ok_or_else(|| failed("aggregate count overflow"))?;
    Ok(())
}

fn merge_plain_state(
    dst: &mut State,
    src: &State,
    measure: &Measure,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let _ = context;
    match measure.function {
        Function::Count => update_count(&mut dst.count, src.count),
        Function::Sum | Function::Avg => {
            update_count(&mut dst.count, src.count)?;
            dst.specials.merge(src.specials)?;
            dst.sum.merge(src.sum);
            if !dst.sum.is_finite() {
                return Err(failed("aggregate sum became nonfinite"));
            }
            Ok(())
        }
        Function::Min | Function::Max => {
            let Some(src_extreme) = &src.extreme else {
                return Ok(());
            };
            update_count(&mut dst.count, src.count)?;
            let replace = match &dst.extreme {
                None => true,
                Some(prior) => {
                    let order = compare_cells(src_extreme, prior)?;
                    if measure.function == Function::Min {
                        order.is_lt()
                    } else {
                        order.is_gt()
                    }
                }
            };
            if replace {
                dst.extreme = Some(src_extreme.clone());
            }
            Ok(())
        }
        _ => Err(failed(
            "aggregate function does not admit contiguous-range state merge",
        )),
    }
}

fn update(
    state: &mut State,
    measure: &Measure,
    value: Option<Cell>,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    if value == Some(Cell::Null) {
        return Ok(());
    }
    add_count(state, 1)?;
    #[cfg(all(test, debug_assertions))]
    if measure.function == Function::Count {
        super::native_relational_observation::record_count_update(1);
    }
    match measure.function {
        Function::Count => Ok(()),
        Function::Sum | Function::Avg | Function::SumDistinct | Function::AvgDistinct => {
            update_sum_parts(
                &mut state.sum,
                &mut state.specials,
                value.as_ref(),
                context.float_policy(),
            )
        }
        Function::Min | Function::Max => {
            let value = value.ok_or_else(|| failed("extremum argument absent"))?;
            let replace = match &state.extreme {
                None => true,
                Some(prior) => {
                    let order = compare_cells(&value, prior)?;
                    if measure.function == Function::Min {
                        order.is_lt()
                    } else {
                        order.is_gt()
                    }
                }
            };
            if replace {
                state.extreme = Some(owned_extreme(value, context)?);
            }
            Ok(())
        }
        Function::CountDistinct => Err(failed("distinct state must use the exact native set")),
        Function::List | Function::CollectSet | Function::StringAgg => {
            Err(failed("collection state requires its native value owner"))
        }
        Function::Median | Function::QuantileCont | Function::QuantileDisc => {
            Err(failed("quantile state requires its exact native owner"))
        }
        Function::First | Function::Last | Function::ArgMin | Function::ArgMax => Err(failed(
            "ordered selector state requires its native payload owner",
        )),
        Function::VarPop
        | Function::VarSamp
        | Function::AvgExact
        | Function::SumExact
        | Function::StddevPop
        | Function::StddevSamp
        | Function::CovarPop
        | Function::CovarSamp
        | Function::Corr => Err(failed(
            "statistical state must use its centered native owner",
        )),
    }
}

fn update_sum_parts(
    sum: &mut NumericAggregateSum,
    specials: &mut super::native_float_total::Specials,
    value: Option<&Cell>,
    policy: shardloom_core::FloatPolicy,
) -> Result<()> {
    let value = value.ok_or_else(|| failed("numeric argument absent"))?;
    match value {
        Cell::NegativeInteger(value) => sum.add_i128(i128::from(*value)),
        Cell::NonnegativeInteger(value) => sum.add_i128(i128::from(*value)),
        _ => {
            let numeric = number(value)?;
            if !policy.admits(numeric) {
                validate_finite_scalar(numeric)?;
            }
            if specials.add(numeric)? {
                return Ok(());
            }
            sum.add(numeric, false);
        }
    }
    if !sum.is_finite() {
        return Err(failed("aggregate sum became nonfinite"));
    }
    Ok(())
}

fn owned_extreme(value: Cell, context: &NativeExecutionContext<'_>) -> Result<Cell> {
    let (Cell::Utf8(bytes) | Cell::Binary(bytes)) = &value else {
        return Ok(value);
    };
    let mut owned = context
        .native_session()
        .host_allocator()
        .allocate(bytes.len(), Alignment::new(1))
        .map_err(vortex_error)?;
    owned.as_mut_slice().copy_from_slice(bytes.as_slice());
    Ok(if matches!(value, Cell::Binary(_)) {
        Cell::Binary(owned.freeze())
    } else {
        Cell::Utf8(owned.freeze())
    })
}

#[allow(clippy::cast_precision_loss)] // Preserve the shared primitive integer-to-F64 conversion before accumulation.
pub(super) fn number(value: &Cell) -> Result<f64> {
    match value {
        Cell::NegativeInteger(value) => Ok(*value as f64),
        Cell::NonnegativeInteger(value) => Ok(*value as f64),
        Cell::Float(bits) => Ok(f64::from_bits(*bits)),
        _ => Err(failed(
            "numeric aggregate requires an integer or floating value",
        )),
    }
}

fn final_value<'a>(state: &'a State, measure: &Measure) -> Result<Value<'a>> {
    Ok(match measure.function {
        Function::List | Function::CollectSet | Function::StringAgg => {
            return Err(failed(
                "collection result requires its native payload owner",
            ));
        }
        Function::First | Function::Last | Function::ArgMin | Function::ArgMax => {
            return Err(failed(
                "ordered selector result requires its native payload owner",
            ));
        }
        Function::Median | Function::QuantileCont | Function::QuantileDisc => {
            return Err(failed("quantile result requires its exact native owner"));
        }
        Function::VarPop
        | Function::VarSamp
        | Function::AvgExact
        | Function::SumExact
        | Function::StddevPop
        | Function::StddevSamp
        | Function::CovarPop
        | Function::CovarSamp
        | Function::Corr => {
            return Err(failed(
                "statistical result requires its centered native owner",
            ));
        }
        Function::Count | Function::CountDistinct => Value::UInt(state.count),
        Function::Sum | Function::Avg | Function::SumDistinct | Function::AvgDistinct
            if state.count == 0 =>
        {
            Value::Null
        }
        Function::Sum | Function::SumDistinct => {
            Value::Float(state.specials.result().unwrap_or_else(|| state.sum.total()))
        }
        Function::Avg | Function::AvgDistinct => Value::Float(
            state
                .specials
                .result()
                .unwrap_or_else(|| state.sum.average(state.count)),
        ),
        Function::Min | Function::Max => match &state.extreme {
            None | Some(Cell::Null) => Value::Null,
            Some(Cell::NegativeInteger(value) | Cell::Timestamp(value) | Cell::Temporal(value)) => {
                Value::Int(*value)
            }
            Some(Cell::NonnegativeInteger(value)) => {
                if matches!(
                    measure.dtype,
                    DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _)
                ) {
                    Value::Int(i64::try_from(*value).map_err(vortex_error)?)
                } else {
                    Value::UInt(*value)
                }
            }
            Some(Cell::Float(bits)) => Value::Float(f64::from_bits(*bits)),
            Some(Cell::Boolean(value)) => Value::Bool(*value),
            Some(Cell::Utf8(bytes)) => Value::Text(Cow::Borrowed(
                std::str::from_utf8(bytes.as_slice()).map_err(vortex_error)?,
            )),
            Some(Cell::Binary(bytes)) => Value::Binary(Cow::Borrowed(bytes.as_slice())),
            Some(Cell::Decimal(value, dtype)) => Value::Decimal(*value, *dtype),
            Some(Cell::Date(value)) => Value::Int(i64::from(*value)),
            Some(Cell::Uuid(value)) => Value::Uuid(*value),
        },
    })
}

#[cfg(test)]
mod ownership_tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::arrays::{ListViewArray, PrimitiveArray, VarBinArray};
    use vortex::buffer::ByteBuffer;

    #[test]
    fn native_typed_keys_binary_extremum_owns_only_selected_bytes_and_credits() {
        let source = ByteBuffer::from(vec![255u8; 2 << 20]);
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let owned = session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                owned_extreme(Cell::Binary(source.slice(2..6)), context)
            })
            .unwrap();
        drop((source, session));
        assert!(memory.snapshot().reserved_bytes > 0);
        assert!(memory.snapshot().reserved_bytes < 1024);
        let Cell::Binary(bytes) = &owned else {
            panic!("binary logical identity changed")
        };
        assert_eq!(bytes.as_slice(), &[255; 4]);
        let retained = owned.clone();
        drop(owned);
        assert!(memory.snapshot().reserved_bytes > 0);
        drop(retained);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn native_nested_extremum_compacts_children_and_admits_replacement_before_releasing_old_state()
    {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let mut state = None;
        let list = |values: ArrayRef, offset: u64| {
            ListViewArray::try_new(
                values,
                PrimitiveArray::from_iter([offset]).into_array(),
                PrimitiveArray::from_iter([1u64]).into_array(),
                Validity::NonNullable,
                &mut vortex::array::VortexSessionExecute::create_execution_ctx(
                    &vortex::session::VortexSession::empty(),
                ),
            )
            .unwrap()
            .into_array()
        };
        let mut measure = Measure {
            secondary_column: None,
            filter_column: None,
            quantile_level: None,
            selection: None,
            separator: None,
            function: Function::Min,
            column: Some("items".into()),
            dtype: DType::Null,
            decimal_source: None,
            input_ptype: None,
            decimal_output: None,
            distinct_fields: Arc::default(),
        };
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let huge = vec![255u8; 2 << 20];
                let values = result_batch::build_column(
                    &DType::Binary(vortex::array::dtype::Nullability::NonNullable),
                    2,
                    &context.native_session().host_allocator(),
                    |row| {
                        Ok(Value::Binary(Cow::Borrowed(if row == 0 {
                            &huge
                        } else {
                            b"\x02"
                        })))
                    },
                )?;
                let array = list(values, 1);
                measure.dtype = array.dtype().as_nullable();
                let key = keys(&array, context)?;
                update_native_extreme(&mut state, &measure, &array, &key, 0, context)?;
                assert!(memory.snapshot().reserved_bytes >= 2 << 20);
                drop((array, key));
                assert!(
                    memory.snapshot().reserved_bytes < 64 << 10,
                    "extremum retained the unused child domain"
                );
                let retained_bytes = memory.snapshot().reserved_bytes;
                let old = state.as_ref().unwrap().array.clone();
                let next = list(VarBinArray::from(vec![&b"\x01"[..]]).into_array(), 0);
                let next_key = keys(&next, context)?;
                let blocked = memory.reserve(
                    memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes - 1024,
                )?;
                let error =
                    update_native_extreme(&mut state, &measure, &next, &next_key, 0, context)
                        .unwrap_err();
                assert!(error.to_string().contains("reservation denied"), "{error}");
                assert!(ArrayRef::ptr_eq(&state.as_ref().unwrap().array, &old));
                drop(blocked);
                drop(next_key);
                assert_eq!(memory.snapshot().reserved_bytes, retained_bytes);
                let next_key = keys(&next, context)?;
                update_native_extreme(&mut state, &measure, &next, &next_key, 0, context)?;
                assert!(!ArrayRef::ptr_eq(&state.as_ref().unwrap().array, &old));
                drop((old, next, next_key));
                assert!(memory.snapshot().reserved_bytes < 64 << 10);
                Ok(())
            })
            .unwrap();
        let selected = state.as_ref().unwrap().array.clone();
        drop((state, session));
        assert!(memory.snapshot().reserved_bytes > 0);
        let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
        assert_eq!(
            selected
                .execute_scalar(0, &mut execution)
                .unwrap()
                .as_list()
                .elements()
                .unwrap(),
            vec![vortex::array::scalar::Scalar::from(&b"\x01"[..])]
        );
        drop(selected);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[cfg(all(test, feature = "vortex-write", feature = "universal-format-io"))]
#[path = "native_relational_aggregate_merge_tests.rs"]
mod track_a_merge_tests;
