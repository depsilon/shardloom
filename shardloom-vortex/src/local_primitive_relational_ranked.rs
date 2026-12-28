//! Shared native ranking chooses bounded positions before demanding wide payload.
//! Source adapters own generation and read granularity, never ordering semantics.

use super::super::native_relational_batch::{Batch, Table};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::super::result_batch;
use super::super::{logical_field_from_native_array as column, native_payload};
use super::batch_input::RankedConsumer;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::batch_input::Source;
use super::{
    ArrayRef, DType, FieldNames, Metrics, NativeExecutionContext, Node, NodeKind,
    PreparedVortexRelational, ReservedVec, Result, ScanSource, StructArray, Validity, add, failed,
    native_relational_expression, native_relational_sort, vortex_error,
};
use shardloom_core::PredicateExpr;
use vortex::array::dtype::{Nullability, PType};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use vortex::array::{IntoArray as _, VortexSessionExecute as _, memory::HostMemorySessionExt as _};

#[path = "local_primitive_relational_ranked_file.rs"]
mod file;
#[path = "local_primitive_relational_ranked_projection.rs"]
mod projection;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_ranked_ranges.rs"]
mod ranges;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) use projection::orders_output;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) use ranges::{KeyPartial, KeyProgram};

/// Price distinct input columns rather than aliases. At most one position
/// in 64 may survive, and the two reads must halve delivered cells.
pub(crate) fn sparse_integer_payload(rows: u128, width: usize, keys: usize, prefix: usize) -> bool {
    let width = width as u128;
    let keys = keys as u128;
    let winners = prefix as u128;
    // Bound the number of seeks and the retained permutation relative
    // to a scan even for a very wide payload.
    keys != 0
        && winners * 64 <= rows
        && keys < width
        && 2 * (keys * rows + winners * (width - keys)) <= width * rows
}

impl PreparedVortexRelational {
    fn ranked_input<'a, 'n>(
        &'a self,
        input: &'n Node,
        spec: &native_relational_sort::Spec,
        metrics: &Metrics<'_>,
        prefix: usize,
    ) -> Option<(projection::Path<'n>, &'a DType)> {
        let path = projection::Path::inspect(input)?;
        let NodeKind::Scan {
            source,
            predicate,
            residual: None,
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            file_expressions,
            plan,
            ..
        } = path.scan
        else {
            return None;
        };
        let dtype = match (source, metrics.input) {
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            (ScanSource::Batch { index, .. }, Some(_))
                if file_expressions.is_none() && (plan.filter.is_none() || predicate.is_some()) =>
            {
                let declaration = &self.batch_sources[*index];
                if !declaration.usage.admits_independent_read()
                    || !source_has_ranked_payload(
                        declaration,
                        input,
                        spec,
                        predicate.as_ref(),
                        path.computed,
                    )
                {
                    return None;
                }
                declaration.schema.dtype()
            }
            (ScanSource::File(index), _)
                if prefix > 0
                    && !path.computed
                    && self.sources[*index].has_file_generation()
                    && predicate.is_none()
                    && file::may_defer(plan, spec) =>
            {
                self.sources[*index].dtype()
            }
            _ => return None,
        };
        Some((path, dtype))
    }

    #[allow(clippy::too_many_arguments)] // Existing native operator callback contract.
    pub(super) fn run_ranked_sort(
        &self,
        kind: &NodeKind,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        output: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<bool> {
        let NodeKind::Sort {
            input,
            spec,
            output_prefix: Some(prefix),
        } = kind
        else {
            return Ok(false);
        };
        if *prefix > super::super::native_order::MAX_PREFIX || parameter.is_some() {
            return Ok(false);
        }
        context.check_cancelled()?;
        let Some((path, dtype)) = self.ranked_input(input, spec, metrics, *prefix) else {
            return Ok(false);
        };
        let NodeKind::Scan {
            source, predicate, ..
        } = path.scan
        else {
            return Ok(false);
        };
        let Some(source_fields) = dtype.as_struct_fields_opt() else {
            return Ok(false);
        };
        // All temporary plan/schema copies are bounded by the already admitted
        // binding, plus the one private position field. This optional admission
        // must not prevent the ordinary native route from using its own budget.
        // No source has opened, and no execution error is caught here.
        let Ok(_metadata) = context.memory().reserve(
            self.binding_metadata
                .bytes()
                .checked_add(8192)
                .ok_or_else(|| failed("ranked binding metadata overflow"))?,
        ) else {
            return Ok(false);
        };
        let mut rank_columns = Vec::new();
        let Some(program) =
            projection::Program::bind(input, spec, path.computed, &mut rank_columns)?
        else {
            return Ok(false);
        };
        if let Some(predicate) = predicate {
            predicate_columns(predicate, &mut rank_columns);
        }
        let mut position_name = "__shardloom_source_position".to_owned();
        while source_fields.field(&position_name).is_some()
            || program.has_name(&position_name)
            || spec.fields.iter().any(|(name, _)| name == &position_name)
        {
            position_name.push('_');
        }
        let rank_spec = ranking_spec(spec, &position_name);
        let rank =
            native_relational_sort::StreamingPrefix::try_new(&rank_spec, Some(*prefix), context)?
                .ok_or_else(|| failed("ranked prefix lost its native ordering admission"))?;
        let mut consumer = Consumer {
            rank: Some(rank),
            result: native_relational_sort::Sort::new(spec, context.memory())?,
            rank_spec: &rank_spec,
            output_spec: spec,
            program: &program,
            position_name: &position_name,
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            predicate: predicate.as_ref(),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            filter: None,
            positions: ReservedVec::new(context.memory())?,
            winners: None,
            selected: false,
            delivered: 0,
            metrics,
        };
        let executed = match source {
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            ScanSource::Batch { index, .. } => metrics
                .input
                .ok_or_else(|| failed("ranked input lost its bound provider"))?
                .run_ranked(*index, &rank_columns, *prefix, context, &mut consumer)?,
            ScanSource::File(_) => {
                consumer.read_file(self, path.scan, &rank_columns, *prefix, context, batch_rows)?
            }
            _ => return Err(failed("ranked input changed after admission")),
        };
        if !executed {
            return Ok(false);
        }
        consumer
            .result
            .finish_prefix(context, batch_rows, Some(*prefix), true, output)?;
        Ok(true)
    }
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn source_has_ranked_payload(
    declaration: &Source,
    input: &Node,
    spec: &native_relational_sort::Spec,
    predicate: Option<&PredicateExpr>,
    computed: bool,
) -> bool {
    if computed {
        // A physical payload must survive the projection. Reject a displaced
        // alias (including a fallible expression) before charging metadata.
        let mut has_payload = false;
        for (name, _) in &spec.fields {
            if !spec.names.contains(name) {
                if projection::physical(input, name).is_none() {
                    return false;
                }
                has_payload = true;
            }
        }
        if !has_payload {
            return false;
        }
    }
    declaration.local.as_ref().is_some_and(|source| {
        source.can_rank_columns(|name| {
            // Computed projections need a dependency set before the reader's
            // final cost check. Direct keys need no allocation.
            !computed
                && spec
                    .names
                    .iter()
                    .any(|key| projection::physical(input, key) == Some(name))
                || predicate.is_some_and(|predicate| predicate_uses_column(predicate, name))
        })
    })
}

fn predicate_columns(predicate: &PredicateExpr, columns: &mut Vec<String>) {
    if let Some(column) = predicate.column()
        && !columns.iter().any(|name| name == column.as_str())
    {
        columns.push(column.as_str().to_owned());
    }
    if let PredicateExpr::And(children) = predicate {
        for child in children {
            predicate_columns(child, columns);
        }
    }
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn predicate_uses_column(predicate: &PredicateExpr, name: &str) -> bool {
    predicate
        .column()
        .is_some_and(|column| column.as_str() == name)
        || matches!(predicate, PredicateExpr::And(children) if children.iter().any(|child| predicate_uses_column(child, name)))
}

/// The prefix already owns the exact key values. A source-order
/// permutation aligns them to independently decoded, non-key payload.
struct WinningKeys {
    table: Table,
    order: ReservedVec<usize>,
}

struct Consumer<'a, 'm> {
    rank: Option<native_relational_sort::StreamingPrefix<'a>>,
    result: native_relational_sort::Sort<'a>,
    rank_spec: &'a native_relational_sort::Spec,
    output_spec: &'a native_relational_sort::Spec,
    program: &'a projection::Program<'a>,
    position_name: &'a str,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    predicate: Option<&'a PredicateExpr>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    filter: Option<vortex::expr::BoundExpression>,
    positions: ReservedVec<u64>,
    winners: Option<WinningKeys>,
    selected: bool,
    delivered: usize,
    metrics: &'a Metrics<'m>,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn positions(
    array: &ArrayRef,
    first_row: u64,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    context.check_cancelled()?;
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    result_batch::build_numeric_column::<u64>(
        &dtype,
        array.len(),
        &context.native_session().host_allocator(),
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            first_row
                .checked_add(row as u64)
                .map(Some)
                .ok_or_else(|| failed("source position overflow"))
        },
    )
}

impl RankedConsumer for Consumer<'_, '_> {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn key_program(&mut self, context: &NativeExecutionContext<'_>) -> Result<Option<KeyProgram>> {
        KeyProgram::bind(self, context)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn merge_keys(
        &mut self,
        partial: KeyPartial,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        partial.merge(self, context)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn can_reuse_keys(&self) -> bool {
        // Predicate-only fields are absent from the winning key record.
        self.predicate.is_none() && !self.program.computed()
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn rank(
        &mut self,
        array: &ArrayRef,
        first_row: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let positions = positions(array, first_row, context)?;
        let fields = array.dtype().as_struct_fields();
        let mut names: Vec<&str> = fields.names().iter().map(AsRef::as_ref).collect();
        let mut columns = names
            .iter()
            .map(|name| column(array, name))
            .collect::<Result<Vec<_>>>()?;
        names.push(self.position_name);
        columns.push(positions);
        let mut input = StructArray::try_new(
            FieldNames::from(names),
            columns,
            array.len(),
            Validity::NonNullable,
        )
        .map_err(vortex_error)?
        .into_array();
        if let Some(predicate) = self.predicate {
            if self.filter.is_none() {
                self.filter = Some(
                    super::super::predicate_to_vortex_expr(
                        predicate,
                        input.dtype(),
                        super::super::VortexQueryPrimitiveKind::FilterAndProject,
                    )?
                    .bind(input.dtype())
                    .and_then(|bound| bound.optimize_recursive())
                    .map_err(vortex_error)?,
                );
            }
            input = crate::resident_memory_source::filter_bound_array(
                &input,
                self.filter.as_ref().expect("bound rank predicate"),
                &mut context.native_session().create_execution_ctx(),
                &context.native_session().host_allocator(),
            )?;
        }
        let Some(input) = self.program.apply(input, self.position_name, context)? else {
            add(&self.metrics.scans_started, 1)?;
            add(&self.metrics.data_scans, u64::from(!array.is_empty()))?;
            return add(&self.metrics.scan_batches, 1);
        };
        let mut columns = Vec::with_capacity(self.rank_spec.fields.len());
        for (name, _) in &self.rank_spec.fields {
            if self.program.computed() || name == self.position_name {
                columns.push(column(&input, name)?);
            } else {
                let index = self
                    .output_spec
                    .fields
                    .iter()
                    .position(|(field, _)| field == name)
                    .ok_or_else(|| failed("ranked key mapping is absent"))?;
                columns.push(column(&input, self.program.physical_at(index)?)?);
            }
        }
        let ranked = record(&self.rank_spec.fields, columns, input.len())?;
        let rows = ranked.len() as u64;
        self.metrics.ordering.build_ordering_prefix(
            self.rank
                .as_mut()
                .ok_or_else(|| failed("ranking already completed"))?,
            ranked,
            context,
        )?;
        add(&self.metrics.scans_started, 1)?;
        add(&self.metrics.data_scans, u64::from(!array.is_empty()))?;
        add(&self.metrics.scan_batches, 1)?;
        add(&self.metrics.scan_rows, rows)
    }

    fn select(&mut self, context: &NativeExecutionContext<'_>, reuse_keys: bool) -> Result<&[u64]> {
        if self.selected {
            return Err(failed("ranking selection was requested twice"));
        }
        let rank = self
            .rank
            .take()
            .ok_or_else(|| failed("ranking state is absent"))?;
        if reuse_keys || self.program.computed() {
            self.winners = Some(WinningKeys {
                table: Table::new(context.memory())?,
                order: ReservedVec::new(context.memory())?,
            });
        }
        rank.finish(context, 8192, &mut |array| {
            let positions =
                native_relational_expression::keys(&column(&array, self.position_name)?, context)?;
            for row in 0..array.len() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let super::super::native_relational_keys::Cell::NonnegativeInteger(position) =
                    positions.cell(row)?
                else {
                    return Err(failed("ranked source position changed its UInt64 domain"));
                };
                self.positions.push(position)?;
            }
            if let Some(winners) = &mut self.winners {
                winners.table.push(Batch::new(array, &[], context)?)?;
            }
            Ok(())
        })?;
        if let Some(winners) = &mut self.winners {
            let positions = &self.positions.values;
            winners.order.reserve(positions.len())?;
            winners.order.values.extend(0..positions.len());
            winners.order.values.sort_unstable_by_key(|&i| positions[i]);
        }
        self.positions.values.sort_unstable();
        if self
            .positions
            .values
            .windows(2)
            .any(|pair| pair[0] == pair[1])
        {
            return Err(failed("ranked source positions are not unique"));
        }
        self.selected = true;
        context.check_cancelled()?;
        Ok(&self.positions.values)
    }

    fn payload(
        &mut self,
        array: &ArrayRef,
        first_row: u64,
        selected_only: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if !self.selected {
            return Err(failed("payload arrived before ranking completed"));
        }
        let start_index = self
            .positions
            .values
            .partition_point(|row| *row < first_row);
        let (end_index, selection) = if selected_only {
            let end = start_index
                .checked_add(array.len())
                .filter(|&n| {
                    n <= self.positions.values.len()
                        && self.positions.values.get(start_index) == Some(&first_row)
                        && self.winners.is_some()
                })
                .ok_or_else(|| failed("selected payload does not begin at a winning position"))?;
            (end, super::LocalSelection::all(array.len()))
        } else {
            let end = first_row
                .checked_add(array.len() as u64)
                .ok_or_else(|| failed("payload extent overflow"))?;
            let last = self.positions.values.partition_point(|row| *row < end);
            if start_index == last {
                return Ok(());
            }
            (
                last,
                super::LocalSelection::from_source_positions(
                    array.len(),
                    first_row,
                    &self.positions.values[start_index..last],
                    context,
                )?,
            )
        };
        if start_index != self.delivered {
            return Err(failed("ranked payload skipped or repeated a selected row"));
        }
        let selected = if let Some(winners) = &self.winners {
            let gather = winners.table.gather(
                &winners.order.values[start_index..end_index],
                false,
                context,
            )?;
            let mut columns = Vec::with_capacity(self.output_spec.fields.len());
            for (index, (name, dtype)) in self.output_spec.fields.iter().enumerate() {
                if self.output_spec.names.contains(name) {
                    columns.push(gather.column(name, dtype, context)?);
                    continue;
                }
                let physical = self.program.physical_at(index)?;
                // An exact row-selection reader omits physical key columns
                // even if they also supply non-key output aliases.
                let alias = self
                    .output_spec
                    .fields
                    .iter()
                    .zip(&self.program.mapping)
                    .find(|((field, _), source)| {
                        **source == Some(physical) && self.output_spec.names.contains(field)
                    });
                columns.push(if let Some(((key, dtype), _)) = alias {
                    gather.column(key, dtype, context)?
                } else {
                    selection.select(&column(array, physical)?, context)?
                });
            }
            record(&self.output_spec.fields, columns, selection.len())?
        } else {
            let columns = (0..self.output_spec.fields.len())
                .map(|index| column(array, self.program.physical_at(index)?))
                .collect::<Result<Vec<_>>>()?;
            let projected = record(&self.output_spec.fields, columns, array.len())?;
            super::super::native_local_selection::project_selected_batch(
                &projected,
                &self.output_spec.fields,
                selection.rows(),
                context,
            )?
        };
        let retained = native_payload::detach(&selected, context)?;
        self.metrics
            .ordering
            .record_ordering_copy(retained.len(), retained.nbytes())?;
        self.result.build(retained, context)?;
        self.delivered = end_index;
        add(&self.metrics.scan_batches, 1)?;
        add(&self.metrics.scan_rows, (end_index - start_index) as u64)
    }

    fn complete(&self) -> Result<()> {
        if !self.selected || self.delivered != self.positions.values.len() {
            return Err(failed(
                "ranked payload did not deliver every selected position",
            ));
        }
        Ok(())
    }
}

fn record(fields: &[(String, DType)], columns: Vec<ArrayRef>, rows: usize) -> Result<ArrayRef> {
    StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        rows,
        Validity::NonNullable,
    )
    .map(vortex::array::IntoArray::into_array)
    .map_err(vortex_error)
}

fn ranking_spec(
    spec: &native_relational_sort::Spec,
    position_name: &str,
) -> native_relational_sort::Spec {
    let mut fields = spec
        .fields
        .iter()
        .filter(|(name, _)| spec.names.contains(name))
        .cloned()
        .collect::<Vec<_>>();
    fields.push((
        position_name.to_owned(),
        DType::Primitive(PType::U64, Nullability::NonNullable),
    ));
    native_relational_sort::Spec {
        fields,
        keys: spec.keys.clone(),
        names: spec.names.clone(),
        copy_policy: native_payload::CopyPolicy::ValidateValues,
        unobserved_fields: Vec::new(),
    }
}
