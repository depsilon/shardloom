//! Analytic windows over retained native payload and shared reserved ordinals.

#[path = "native_relational_window_fill.rs"]
pub(super) mod fill;
#[cfg(feature = "vortex-write")]
#[path = "native_relational_window_spill.rs"]
pub(in crate::local_primitives) mod spill;

use super::{
    native_capacity::ReservedVec,
    native_relational_aggregate::Function as Aggregate,
    native_relational_batch::{Batch, RowPair, Table, failed},
    native_relational_keys::{KeyColumn, Preparation},
    native_relational_order, native_relational_window_frame as frame, result_batch, vortex_error,
};
use crate::{
    relational_query::{
        VortexRelationalNullOrder as NullOrder, VortexRelationalWindowFunction as Function,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use std::{cmp::Ordering, sync::Arc};
use vortex::array::{
    ArrayRef, VortexSessionExecute as _, dtype::DType, memory::HostMemorySessionExt as _,
};

#[path = "native_relational_window_output.rs"]
mod output;
use output::Writer;

#[path = "native_relational_window_group_order.rs"]
mod partition_order;
#[path = "native_relational_window_peers.rs"]
mod peers;
#[path = "native_relational_window_rolling.rs"]
mod rolling;
#[path = "native_relational_window_shared.rs"]
mod shared;
#[path = "native_relational_window_workers.rs"]
mod workers;

#[derive(Clone, PartialEq, Eq)]
pub(super) struct OrderKey {
    pub(super) key: usize,
    pub(super) descending: bool,
    pub(super) nulls: Option<NullOrder>,
}

pub(super) struct Group {
    pub(super) partition: Vec<usize>,
    pub(super) order: Vec<OrderKey>,
    pub(super) functions: Vec<usize>,
}

impl Group {
    fn compare_partition(&self, pair: &RowPair<'_>) -> Result<Ordering> {
        for &key in &self.partition {
            let order = pair.compare(key)?;
            if !order.is_eq() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    fn compare_order(&self, pair: &RowPair<'_>) -> Result<Ordering> {
        for key in &self.order {
            let order = pair.ordered(key.key, key.descending, key.nulls)?;
            if !order.is_eq() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }
}

pub(super) struct Spec {
    pub(super) fields: Vec<(String, DType)>,
    pub(super) columns: Vec<String>,
    pub(super) keys: Vec<String>,
    pub(super) parent_validity_keys: Vec<usize>,
    pub(super) functions: Vec<Function>,
    pub(super) groups: Vec<Group>,
    pub(super) frames: Vec<Option<frame::Spec>>,
    pub(super) fills: Vec<Option<fill::Spec>>,
    pub(super) ordering_keys: usize,
    pub(super) prefix: Option<native_relational_order::CompletedPrefix>,
}

pub(super) fn input_key(
    spec: &Spec,
    array: &ArrayRef,
    index: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let column = super::logical_field_from_native_array(array, &spec.keys[index])?;
    if !spec.parent_validity_keys.contains(&index) {
        return Ok(column);
    }
    let valid = super::native_relational_expression::parent_validity(&column, context)?;
    result_batch::build_column_with_float_policy(
        &DType::Bool(vortex::array::dtype::Nullability::Nullable),
        array.len(),
        &context.native_session().host_allocator(),
        context.float_policy(),
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            Ok(if valid.value(row) {
                result_batch::Value::Bool(true)
            } else {
                result_batch::Value::Null
            })
        },
    )
}

impl Spec {
    // Moving DISTINCT and repeated partitioning can hash the same value
    // more than once. A single partition group needs a hash only when its
    // input is disordered and the exact batch identity has not been seen.
    fn key_preparation(&self, key: usize) -> Preparation {
        if self.frames.iter().flatten().any(|frame| {
            frame.key == Some(key)
                && matches!(
                    frame.function,
                    frame::Function::Aggregate(function) if function.is_distinct()
                )
        }) {
            return Preparation::Hash;
        }
        match self
            .groups
            .iter()
            .filter(|group| group.partition.contains(&key))
            .take(2)
            .count()
        {
            0 => Preparation::Values,
            1 => Preparation::HashOnDemand,
            _ => Preparation::Hash,
        }
    }
}

pub(super) fn input_batch(
    spec: &Spec,
    array: ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Batch> {
    let mut keys = ReservedVec::new(context.memory())?;
    keys.reserve(spec.keys.len())?;
    let mut execution = context.native_session().create_execution_ctx();
    for index in 0..spec.keys.len() {
        context.check_cancelled()?;
        let column = input_key(spec, &array, index, context)?;
        keys.values.push(KeyColumn::prepare(
            &column,
            &mut execution,
            context.memory(),
            context.cancellation(),
            spec.key_preparation(index),
            context.float_policy(),
        )?);
    }
    let batch = Batch::from_prepared_keys(array, keys);
    // Validate all ordering keys even in sorted or singleton partitions.
    // A measure outside the prefix may be excluded by its frame or filter.
    batch.key_checks(spec.ordering_keys).all(context)?;
    Ok(batch)
}

pub(super) struct Window<'a> {
    spec: &'a Spec,
    table: Arc<Table>,
    grant: Option<workers::Grant<'a>>,
}

impl<'a> Window<'a> {
    pub(super) fn new(spec: &'a Spec, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            spec,
            table: Arc::new(Table::new(memory)?),
            grant: None,
        })
    }

    pub(super) fn start(
        spec: &'a Arc<Spec>,
        session: &'a crate::resident_session::ResidentVortexSession,
        operator_workers: &'a std::cell::Cell<u64>,
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        let mut window = Self::new(spec, memory)?;
        window.grant = Some(workers::Grant {
            spec,
            session,
            operator_workers,
        });
        Ok(window)
    }

    pub(super) fn build(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let batch = input_batch(self.spec, array, context)?;
        Arc::get_mut(&mut self.table)
            .ok_or_else(|| failed("window input changed after partitioning"))?
            .push(batch)?;
        Ok(())
    }

    pub(super) fn finish(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let mut values = Writer::new(self, context)?;
        let comparison_domains_prevalidated = self
            .table
            .has_uniform_order_domain(self.spec.ordering_keys, context)?;
        for group in &self.spec.groups {
            self.evaluate_group(group, &mut values, comparison_domains_prevalidated, context)?;
        }
        values.publish(self, batch_rows, context, consume)
    }

    fn evaluate_group(
        &self,
        group: &Group,
        values: &mut Writer<'_>,
        comparison_domains_prevalidated: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if comparison_domains_prevalidated && rolling::try_evaluate(self, group, values, context)? {
            return Ok(());
        }
        let order = partition_order::order(self, group, comparison_domains_prevalidated, context)?;
        let domain = if comparison_domains_prevalidated {
            peers::Domain::ValidatedResident
        } else {
            peers::Domain::Unproven
        };
        if domain == peers::Domain::ValidatedResident
            && let Some(grant) = &self.grant
            && let Some(work) = grant.admit(self, group, order.rows(), values, context)?
        {
            return work.run(grant, self, order, values, context);
        }
        self.evaluate_partitions(group, domain, order.rows(), values, context)
    }

    fn partition_end(
        &self,
        group: &Group,
        domain: peers::Domain,
        ordinals: native_relational_order::Rows<'_>,
        start: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<usize> {
        if group.partition.is_empty() {
            return Ok(ordinals.len());
        }
        let first = ordinals.at(start);
        domain.run_end(start, ordinals.len(), context, |at| {
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.window_boundary_comparisons += 1;
            });
            Ok(self
                .compare_partition(group, first, ordinals.at(at))?
                .is_eq())
        })
    }

    fn evaluate_partitions(
        &self,
        group: &Group,
        domain: peers::Domain,
        ordinals: native_relational_order::Rows<'_>,
        values: &mut Writer<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let evaluation = group.evaluation(self.spec, domain)?;
        let mut start = 0;
        while start < ordinals.len() {
            context.check_cancelled()?;
            let end = self.partition_end(group, domain, ordinals, start, context)?;
            self.evaluate_partition(
                group,
                evaluation,
                ordinals.slice(start..end),
                values,
                context,
            )?;
            start = end;
        }
        Ok(())
    }

    fn compare_row(&self, group: &Group, left: usize, right: usize) -> Result<Ordering> {
        let pair = self.table.pair(left, right)?;
        let partition = group.compare_partition(&pair)?;
        if partition != Ordering::Equal {
            return Ok(partition);
        }
        Ok(group.compare_order(&pair)?.then(left.cmp(&right)))
    }

    fn compare_partition(&self, group: &Group, left: usize, right: usize) -> Result<Ordering> {
        if group.partition.is_empty() {
            return Ok(Ordering::Equal);
        }
        group.compare_partition(&self.table.pair(left, right)?)
    }

    fn compare_order(&self, group: &Group, left: usize, right: usize) -> Result<Ordering> {
        if group.order.is_empty() {
            return Ok(Ordering::Equal);
        }
        group.compare_order(&self.table.pair(left, right)?)
    }

    fn evaluate_partition(
        &self,
        group: &Group,
        evaluation: peers::Evaluation,
        rows: native_relational_order::Rows<'_>,
        values: &mut Writer<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut peers = ReservedVec::new(context.memory())?;
        evaluation.visit(
            rows.len(),
            context,
            |start, end| {
                Ok(self
                    .compare_order(group, rows.at(start), rows.at(end))?
                    .is_eq())
            },
            |position| {
                peers.push(position)?;
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|counts| {
                    counts.window_peer_records += 1;
                });
                Ok(())
            },
            |at| {
                for &function in &group.functions {
                    if self.spec.frames[function].is_none() && self.spec.fills[function].is_none() {
                        values.set(function, &self.spec.functions[function], at, rows, context)?;
                    }
                }
                Ok(())
            },
        )?;
        if evaluation.frames {
            // Positional frames never consult ties. These are the two
            // partition sentinels required by the shared frame cursor.
            let extent = [0, rows.len()];
            let boundaries = if evaluation.indexed() {
                &peers.values[..]
            } else {
                &extent
            };
            self.evaluate_frames(&group.functions, rows, boundaries, values, context)?;
        }
        for &function in &group.functions {
            if let Some(spec) = &self.spec.fills[function] {
                let mut input = frame::Resident::new(rows, &self.table);
                fill::run(spec, rows.len(), &mut input, context, |position, value| {
                    values.set_frame(
                        function,
                        rows.at(position),
                        value.map_source(
                            |selected| {
                                rows.get(selected)
                                    .ok_or_else(|| failed("fill selection exceeds its partition"))
                            },
                            context,
                        )?,
                    )
                })?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct PeerRow {
    pub(super) rows: usize,
    pub(super) position: usize,
    pub(super) peer_start: usize,
    pub(super) peer_end: usize,
    pub(super) dense_rank: u64,
}

#[allow(clippy::cast_precision_loss)] // SQL distribution output is an explicit F64 ratio.
pub(super) fn ranking_value(function: &Function, at: PeerRow) -> Result<frame::Value> {
    Ok(match function {
        Function::RowNumber => {
            frame::Value::Integer(u64::try_from(at.position + 1).map_err(vortex_error)?)
        }
        Function::Rank => {
            frame::Value::Integer(u64::try_from(at.peer_start + 1).map_err(vortex_error)?)
        }
        Function::DenseRank => frame::Value::Integer(at.dense_rank),
        Function::Ntile { buckets } => frame::Value::Integer(
            u64::try_from(ntile(at.position, at.rows, *buckets)?).map_err(vortex_error)?,
        ),
        Function::PercentRank => frame::Value::Float(Some(if at.rows == 1 {
            0.0
        } else {
            at.peer_start as f64 / (at.rows - 1) as f64
        })),
        Function::CumeDist => frame::Value::Float(Some(at.peer_end as f64 / at.rows as f64)),
        Function::Lag { offset, .. } => frame::Value::Source(at.position.checked_sub(*offset)),
        Function::Lead { offset, .. } => frame::Value::Source(
            at.position
                .checked_add(*offset)
                .filter(|&position| position < at.rows),
        ),
        Function::Framed(_) => return Err(failed("framed function used ranking semantics")),
        Function::Fill { .. } => return Err(failed("fill function used ranking semantics")),
    })
}

fn ntile(position: usize, rows: usize, buckets: usize) -> Result<usize> {
    if buckets == 0 {
        return Err(failed("NTILE bucket count must be positive"));
    }
    let width = rows / buckets;
    if width == 0 {
        return Ok(position + 1);
    }
    let larger = rows % buckets;
    let wider = width
        .checked_add(1)
        .ok_or_else(|| failed("NTILE width overflow"))?;
    let boundary = larger
        .checked_mul(wider)
        .ok_or_else(|| failed("NTILE boundary overflow"))?;
    Ok(if position < boundary {
        position / wider + 1
    } else {
        larger + (position - boundary) / width + 1
    })
}
