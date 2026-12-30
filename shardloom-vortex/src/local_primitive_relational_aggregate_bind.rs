//! Bind native batch aggregation without source replay or a row-table adapter.

use super::{
    Binder, DType, Node, NodeKind, Nullability, PType, Result, failed, field, validate_key,
    validate_name, validate_unique, validate_width,
};
use crate::{
    local_primitives::{
        native_decimal_reduce, native_relational_aggregate as kernel,
        native_relational_aggregate::Function,
    },
    relational_query::VortexRelationalAggregate,
};

pub(super) fn filter_column(
    measure: &crate::query_primitive::VortexSimpleAggregateMeasure,
    fields: &[(String, DType)],
) -> Result<Option<String>> {
    measure
        .filter_column
        .as_ref()
        .map(|column| {
            validate_name(column.as_str())?;
            if !matches!(
                field(fields, column.as_str())?,
                DType::Bool(_) | DType::Null
            ) {
                return Err(failed("aggregate FILTER requires a Boolean input column"));
            }
            Ok(column.as_str().to_owned())
        })
        .transpose()
}

fn plain_aggregate(input: Box<Node>, spec: kernel::Spec) -> Node {
    Node {
        fields: spec.fields.clone(),
        kind: NodeKind::Aggregate {
            input,
            spec: kernel::Program::new(spec),
            #[cfg(feature = "vortex-write")]
            spill_set: None,
            expansion: None,
            count_partial: false,
        },
    }
}

/// A blocking reduction can have filters, projections, sorting and limits
/// above it. Do not infer demand through a join, a retained definition,
/// a correlated input, an application or a partial aggregate.
fn complete_aggregate(mut node: &mut Node) -> Option<&mut Node> {
    loop {
        match node.kind {
            NodeKind::Aggregate {
                expansion: None, ..
            } => return Some(node),
            NodeKind::Limit { ref mut input, .. }
            | NodeKind::Sort { ref mut input, .. }
            | NodeKind::Filter { ref mut input, .. }
            | NodeKind::Project { ref mut input, .. } => node = input,
            NodeKind::Pipeline {
                ref mut input,
                ref stages,
            } if stages.iter().all(|stage| {
                matches!(
                    stage.kind,
                    super::super::PipelineKind::Limit { .. }
                        | super::super::PipelineKind::Project(_)
                        | super::super::PipelineKind::Filter(_)
                )
            }) =>
            {
                node = input;
            }
            _ => return None,
        }
    }
}

/// A later spill grant needs the original, already validated branches and
/// the exact replay obligation. Keep only the replaced input. The aggregate
/// can still absorb output aliases during native compilation.
#[cfg(feature = "vortex-write")]
pub(in crate::local_primitives::prepared_relational) struct SpillSet {
    pub(super) input: Box<Node>,
    pub(super) replay: Option<(usize, super::super::batch_input::Usage)>,
}

#[cfg(feature = "vortex-write")]
pub(in crate::local_primitives::prepared_relational) fn restore_set_input(
    root: &mut Node,
    sources: &mut [super::super::batch_input::Source],
) -> Result<()> {
    if let Some(Node {
        kind:
            NodeKind::Aggregate {
                input,
                spec,
                spill_set,
                ..
            },
        ..
    }) = complete_aggregate(root)
        && let Some(original) = spill_set.take()
    {
        if let Some((index, usage)) = original.replay {
            sources
                .get_mut(index)
                .ok_or_else(|| failed("filtered set source is absent"))?
                .usage = usage;
        }
        *input = original.input;
        spec.restore_set_input();
    }
    Ok(())
}

/// Match the existing one-key dictionary index or two-key directory. Keep
/// mixed keys to simple reductions with exact integer accumulation. The
/// physical source separately verifies the projection after any renaming.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn dictionary_consumer(spec: &kernel::Program) -> bool {
    match spec.groups.as_ref() {
        [(_, DType::Utf8(_))] => spec.measures.is_empty(),
        [(_, DType::Utf8(_)), (_, DType::Primitive(p, _))]
        | [(_, DType::Primitive(p, _)), (_, DType::Utf8(_))] => {
            p.is_int()
                && spec.merges_exact_ranges()
                && spec.measures.iter().all(|m| {
                    matches!(m.function, Function::Count | Function::Sum | Function::Avg)
                        && m.filter_column.is_none()
                        && m.decimal_source.is_none()
                })
        }
        _ => false,
    }
}

type HeldRows = (u64, Option<(usize, super::super::batch_input::Usage)>);

impl Binder<'_> {
    /// Only a complete static demand can replace a recording by one read.
    pub(super) fn shared_extent(&mut self, source: super::SourceIndex) -> Result<Option<HeldRows>> {
        use super::SourceIndex;
        self.cancellation.check()?;
        let held = match source {
            SourceIndex::File(index) => (self.sources.values[index].file().row_count(), None),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            SourceIndex::Batch(index) => {
                let input = &mut self.batch_sources.values[index];
                let (Some(local), Some(usage)) = (&mut input.local, input.usage.shared_read())
                else {
                    return Ok(None);
                };
                let Some(rows) = local.hold_complete_extent(self.session, &self.cancellation)?
                else {
                    return Ok(None);
                };
                (rows, Some((index, usage)))
            }
            #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
            SourceIndex::Batch(_) => return Ok(None),
            SourceIndex::Memory(_) => return Ok(None),
            #[cfg(feature = "vortex-write")]
            SourceIndex::OwnedArray(_) => return Ok(None),
        };
        Ok(Some(held))
    }

    pub(super) fn apply_aggregate_demand(&mut self, root: &mut Node) -> Result<()> {
        if !self.retained.values.is_empty() || !self.deferred.values.is_empty() {
            return Ok(());
        }
        let Some(consumer) = complete_aggregate(root) else {
            return Ok(());
        };
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let NodeKind::Aggregate { input, spec, .. } = &consumer.kind
            && dictionary_consumer(spec)
        {
            self.prefer_group_dictionary(input);
        }
        if self.share_completed_sum(consumer)? {
            return Ok(());
        }
        self.share_filtered_set(consumer)
    }

    /// Grouping owns its keys before the next source batch. No shared or
    /// caller-owned declaration acquires this hint.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn prefer_group_dictionary(&mut self, input: &Node) {
        let NodeKind::Scan {
            source: super::ScanSource::Batch { index, .. },
            predicate: None,
            residual: None,
            ..
        } = input.before_column_projections().semantic_kind()
        else {
            return;
        };
        if let Some(declaration) = self.batch_sources.values.get_mut(*index)
            && declaration.usage.admits_independent_read()
            && let Some(local) = &mut declaration.local
        {
            local.prefer_dictionary_on_miss();
        }
    }

    /// An unfiltered file COUNT(*) binds cardinality, even if the root
    /// array is scalar. No value or field needs to be admitted or decoded.
    /// Only the metadata kernel can consume this column-free declaration.
    fn cardinality_input(
        &mut self,
        aggregate: &VortexRelationalAggregate,
        depth: usize,
    ) -> Result<Option<Node>> {
        let [measure] = aggregate.measures.as_slice() else {
            return Ok(None);
        };
        if aggregate.grouping_sets.is_some()
            || !aggregate.group_by.is_empty()
            || !measure.function.eq_ignore_ascii_case("count")
            || measure.input_columns().next().is_some()
            || depth >= crate::relational_query::NATIVE_RECURSION_LIMIT
        {
            return Ok(None);
        }
        self.cardinality_plan(&aggregate.input, depth + 1)
    }

    fn cardinality_plan(
        &mut self,
        plan: &crate::relational_query::VortexRelationalPlan,
        depth: usize,
    ) -> Result<Option<Node>> {
        use super::super::{LocalVortexScanPlan, ScanSource};
        use crate::relational_query::{
            VortexRelationalPlan as Plan, VortexRelationalSetKind as SetKind,
        };
        self.cancellation.check()?;
        if depth > crate::relational_query::NATIVE_RECURSION_LIMIT {
            return Ok(None);
        }
        if let Plan::Set(set) = plan
            && set.kind == SetKind::UnionAll
        {
            let Some(left) = self.cardinality_plan(&set.left, depth + 1)? else {
                return Ok(None);
            };
            let Some(right) = self.cardinality_plan(&set.right, depth + 1)? else {
                return Ok(None);
            };
            self.charge(4096)?;
            return Ok(Some(Node {
                fields: Vec::new(),
                kind: NodeKind::Set {
                    left: Box::new(left),
                    right: Box::new(right),
                    kind: SetKind::UnionAll,
                    names: Vec::new(),
                },
            }));
        }
        let Plan::Scan(scan) = plan else {
            return Ok(None);
        };
        if scan.predicate.is_some()
            || !matches!(scan.projection, shardloom_plan::ProjectionRequest::All)
        {
            return Ok(None);
        }
        let super::SourceIndex::File(index) = self.input(&scan.source_uri)? else {
            return Ok(None);
        };
        // Struct sources keep their normal schema for the independent
        // decoded reference and compositions which need a row carrier.
        if self.sources.values[index]
            .dtype()
            .as_struct_fields_opt()
            .is_some()
        {
            return Ok(None);
        }
        self.charge(4096)?;
        Ok(Some(Node {
            fields: Vec::new(),
            kind: NodeKind::Scan {
                source: ScanSource::File(index),
                source_uri: scan.source_uri.clone(),
                predicate: None,
                finite_float_predicate: false,
                file_expressions: None,
                plan: Box::new(LocalVortexScanPlan::passthrough()),
                columns: Vec::new(),
                residual: None,
            },
        }))
    }

    pub(super) fn aggregate(
        &mut self,
        aggregate: &VortexRelationalAggregate,
        depth: usize,
    ) -> Result<Node> {
        let mut input = Box::new(match self.cardinality_input(aggregate, depth)? {
            Some(scan) => scan,
            None => self.bind(&aggregate.input, depth + 1)?,
        });
        let spec = if aggregate.grouping_sets.is_some()
            && aggregate.group_by.is_empty()
            && aggregate.measures.is_empty()
        {
            kernel::Spec {
                fields: vec![],
                groups: std::sync::Arc::default(),
                group_names: std::sync::Arc::default(),
                measures: vec![],
            }
        } else {
            self.aggregate_spec(&input.fields, &aggregate.group_by, &aggregate.measures)?
        };
        if !input.fields.is_empty() {
            self.narrow_source_demand(
                &mut input,
                spec.group_names.iter().map(String::as_str).chain(
                    spec.measures
                        .iter()
                        .flat_map(kernel::Measure::input_columns),
                ),
            )?;
        }
        if let Some(grouping) = &aggregate.grouping_sets {
            return self.grouping_aggregate(input, spec, grouping);
        }
        self.orient_existence_probe(&mut input);
        Ok(plain_aggregate(input, spec))
    }

    /// Ordering consumes every row before publishing. Only cross this
    /// immediate boundary, never a prefix, a projection or a streaming sink.
    /// The selector has already bound its field order and source demand.
    pub(super) fn group_ordered_distinct(&mut self, node: Node) -> Result<Node> {
        match node.kind {
            NodeKind::Unary { input, operation }
                if operation.is_whole_group_key() && self.group_binding_fits(&node.fields)? =>
            {
                drop(operation);
                let groups = node.fields.iter().map(|(name, _)| name.as_str());
                let spec = self.aggregate_names(&input.fields, groups, &[])?;
                Ok(plain_aggregate(input, spec))
            }
            _ => Ok(node),
        }
    }

    // Leave ample room for execution when considering an optional rebind.
    fn group_binding_fits(&self, fields: &[(String, DType)]) -> Result<bool> {
        let bytes = super::names_bytes(fields.iter().map(|(name, _)| name.as_str()))?
            .saturating_add(fields.len().saturating_mul(16_384));
        let capacity = self.session.memory().snapshot();
        Ok(bytes as u64 <= capacity.limit_bytes.saturating_sub(capacity.reserved_bytes) / 8)
    }

    pub(super) fn aggregate_spec(
        &mut self,
        input_fields: &[(String, DType)],
        group_by: &[shardloom_core::ColumnRef],
        input_measures: &[crate::query_primitive::VortexSimpleAggregateMeasure],
    ) -> Result<kernel::Spec> {
        self.aggregate_names(
            input_fields,
            group_by.iter().map(shardloom_core::ColumnRef::as_str),
            input_measures,
        )
    }

    fn aggregate_names<'name>(
        &mut self,
        input_fields: &[(String, DType)],
        group_by: impl ExactSizeIterator<Item = &'name str>,
        input_measures: &[crate::query_primitive::VortexSimpleAggregateMeasure],
    ) -> Result<kernel::Spec> {
        if input_measures.is_empty() && group_by.len() == 0 {
            return Err(failed("aggregate requires a group key or measure"));
        }
        let width = group_by
            .len()
            .checked_add(input_measures.len())
            .ok_or_else(|| failed("aggregate width overflow"))?;
        validate_width(width)?;
        self.charge_items(width, 16_384)?;
        let mut groups = Vec::new();
        for column in group_by {
            self.charge_name(column)?;
            let dtype = field(input_fields, column)?;
            validate_key(dtype, self.schema_scope())?;
            groups.push((column.to_owned(), dtype.clone()));
        }
        validate_unique(&groups)?;
        let mut fields = groups.clone();
        let mut measures = Vec::new();
        for measure in input_measures {
            let bound = self.aggregate_measure(measure, input_fields)?;
            fields.push((measure.alias.clone(), bound.dtype.clone()));
            measures.push(bound);
        }
        validate_unique(&fields)?;
        Ok(kernel::Spec {
            fields,
            group_names: groups.iter().map(|(name, _)| name.clone()).collect(),
            groups: groups.into(),
            measures,
        })
    }

    #[allow(clippy::too_many_lines)] // Keep name admission and ordered measure validation together.
    fn aggregate_measure(
        &mut self,
        measure: &crate::query_primitive::VortexSimpleAggregateMeasure,
        input_fields: &[(String, DType)],
    ) -> Result<kernel::Measure> {
        self.charge_name(&measure.alias)?;
        for column in measure
            .column
            .iter()
            .chain(measure.secondary_column.iter())
            .chain(measure.filter_column.iter())
            .chain(measure.order_by.iter().map(|key| &key.column))
        {
            self.charge_name(column.as_str())?;
        }
        if measure.argument_offset.is_some() || measure.value_transform.is_some() {
            return Err(failed(
                "aggregate arguments must be lowered to explicit native projections",
            ));
        }
        let function = Function::parse(&measure.function)?;
        let filter_column = filter_column(measure, input_fields)?;
        function.validate_separator(measure.separator.as_deref())?;
        self.charge_items(measure.separator.as_ref().map_or(0, String::len), 2)?;
        let quantile_level = function.quantile_level(measure.quantile_level)?;
        if function.requires_secondary() != measure.secondary_column.is_some() {
            return Err(failed(
                "paired statistics and arg_min/arg_max require exactly two input columns; other reducers require one",
            ));
        }
        if function == Function::CollectSet && !measure.order_by.is_empty() {
            return Err(failed(
                "collect_set orders the distinct values by their native ascending order",
            ));
        }
        if !measure.order_by.is_empty() && !function.is_ordered_value() {
            return Err(failed(
                "aggregate-local ordering requires an ordered value reducer",
            ));
        }
        let secondary = measure
            .secondary_column
            .as_ref()
            .map(|column| {
                validate_name(column.as_str())?;
                let source = field(input_fields, column.as_str())?;
                if function.is_pair() {
                    reduction_dtype(function, Some(source))?;
                } else {
                    validate_key(source, self.schema_scope())?;
                }
                Ok(column.as_str().to_owned())
            })
            .transpose()?;
        let (name, source) = match &measure.column {
            Some(column) => {
                validate_name(column.as_str())?;
                (
                    Some(column.as_str().to_owned()),
                    Some(field(input_fields, column.as_str())?),
                )
            }
            None if function == Function::Count => (None, None),
            None => return Err(failed("aggregate measure requires an input column")),
        };
        if let Some(source) = source {
            validate_key(source, self.schema_scope())?;
            if function == Function::CollectSet {
                super::validate_flat_operand(source)?;
            }
        }
        let decimal_source = match (function, source) {
            (
                Function::Sum | Function::Avg | Function::SumDistinct | Function::AvgDistinct,
                Some(DType::Decimal(decimal, _)),
            ) => Some(*decimal),
            _ => None,
        };
        let dtype = declared_reduction_dtype(function, source, measure.decimal_output)?;
        let selection = if function.is_ordered_value() {
            Some(self.selection_spec(measure, input_fields)?)
        } else {
            None
        };
        let distinct_fields = if function.is_distinct() {
            vec![
                (
                    "group".into(),
                    DType::Primitive(PType::U64, Nullability::NonNullable),
                ),
                (
                    "value".into(),
                    source.expect("distinct has a column").clone(),
                ),
            ]
            .into()
        } else {
            std::sync::Arc::default()
        };
        Ok(kernel::Measure {
            function,
            column: name,
            secondary_column: secondary,
            quantile_level,
            decimal_output: measure.decimal_output,
            separator: measure.separator.clone(),
            filter_column,
            selection,
            dtype,
            input_ptype: match source {
                Some(DType::Primitive(ptype, _)) => Some(*ptype),
                _ => None,
            },
            decimal_source,
            distinct_fields,
        })
    }

    fn selection_spec(
        &mut self,
        measure: &crate::query_primitive::VortexSimpleAggregateMeasure,
        input_fields: &[(String, DType)],
    ) -> Result<kernel::SelectionSpec> {
        if !measure.order_by.is_empty() {
            validate_width(measure.order_by.len())?;
        }
        self.charge_items(measure.order_by.len() + 2, 16_384)?;
        let mut fields = Vec::new();
        for column in measure.input_columns() {
            validate_name(column.as_str())?;
            let dtype = field(input_fields, column.as_str())?;
            validate_key(dtype, self.schema_scope())?;
            if !fields.iter().any(|(name, _)| name == column.as_str()) {
                fields.push((column.as_str().to_owned(), dtype.clone()));
            }
        }
        Ok(kernel::SelectionSpec {
            fields,
            names: measure
                .secondary_column
                .iter()
                .map(|column| column.as_str().to_owned())
                .chain(
                    measure
                        .order_by
                        .iter()
                        .map(|key| key.column.as_str().to_owned()),
                )
                .collect(),
            order: measure.order_by.clone(),
        })
    }
}

pub(super) fn declared_reduction_dtype(
    function: Function,
    source: Option<&DType>,
    output: Option<shardloom_core::decimal_output::DecimalOutput>,
) -> Result<DType> {
    let default = reduction_dtype(function, source)?;
    let Some(output) = output else {
        return Ok(default);
    };
    if !matches!(
        function,
        Function::Sum
            | Function::Avg
            | Function::SumDistinct
            | Function::AvgDistinct
            | Function::Median
            | Function::QuantileCont
    ) || !matches!(source, Some(DType::Decimal(_, _)))
    {
        return Err(failed(
            "decimal output requires Decimal128 SUM, AVG, their DISTINCT forms, MEDIAN or QUANTILE_CONT",
        ));
    }
    Ok(DType::Decimal(
        native_decimal_reduce::declared_dtype(output),
        Nullability::Nullable,
    ))
}

pub(super) fn reduction_dtype(
    function: impl Into<Function>,
    source: Option<&DType>,
) -> Result<DType> {
    let function = function.into();
    Ok(match function {
        Function::Count | Function::CountDistinct => {
            DType::Primitive(PType::U64, Nullability::NonNullable)
        }
        Function::Sum | Function::Avg | Function::SumDistinct | Function::AvgDistinct => {
            match source {
                Some(DType::Decimal(decimal, _)) => DType::Decimal(
                    native_decimal_reduce::output_dtype(*decimal, function.is_average())?,
                    Nullability::Nullable,
                ),
                Some(DType::Primitive(_, _)) => DType::Primitive(PType::F64, Nullability::Nullable),
                _ => return Err(failed("SUM and AVG require numeric arguments")),
            }
        }
        Function::Min
        | Function::Max
        | Function::First
        | Function::Last
        | Function::ArgMin
        | Function::ArgMax => source
            .ok_or_else(|| failed("aggregate measure requires an input column"))?
            .as_nullable(),
        Function::List | Function::CollectSet => DType::List(
            source
                .ok_or_else(|| failed("list aggregation requires an input column"))?
                .clone()
                .into(),
            Nullability::Nullable,
        ),
        Function::StringAgg => match source {
            Some(DType::Utf8(_)) => DType::Utf8(Nullability::Nullable),
            _ => return Err(failed("string_agg requires a UTF-8 argument")),
        },
        Function::Median | Function::QuantileCont | Function::QuantileDisc => {
            let source = source.ok_or_else(|| failed("quantile requires an input column"))?;
            match source {
                DType::Primitive(_, _) if function == Function::QuantileDisc => {
                    source.as_nullable()
                }
                DType::Primitive(_, _) => DType::Primitive(PType::F64, Nullability::Nullable),
                DType::Decimal(decimal, _) => {
                    let output = native_decimal_reduce::interpolation_dtype(*decimal)?;
                    if function == Function::QuantileDisc {
                        source.as_nullable()
                    } else {
                        DType::Decimal(output, Nullability::Nullable)
                    }
                }
                _ => {
                    return Err(failed(
                        "quantiles require primitive numeric or Decimal128 arguments",
                    ));
                }
            }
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
            if !matches!(source, Some(DType::Primitive(_, _))) {
                return Err(failed(
                    "statistical aggregates require primitive numeric arguments",
                ));
            }
            DType::Primitive(PType::F64, Nullability::Nullable)
        }
    })
}
