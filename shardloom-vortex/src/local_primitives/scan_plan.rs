//! Plan native reads from one declared projection. Keep the physical fields,
//! hidden dependencies and requested outputs separate until their consumers bind.

use super::{
    ColumnRef, PredicateExpr, ProjectionRequest, Result, SHARDLOOM_SOURCE_ROW_ID_COLUMN,
    ShardLoomError, VortexQueryPrimitiveKind, VortexQueryPrimitiveRequest,
    is_shardloom_hidden_derived_column, predicate_to_vortex_expr,
    rewrite_predicate_for_embedded_derived_columns_with_evidence,
};
use vortex::array::dtype::{DType, FieldNames, StructFields};
use vortex::expr::Expression;

#[derive(Clone)]
pub(super) struct LocalVortexScanPlan {
    pub(super) filter: Option<Expression>,
    pub(super) pushdown_predicate: Option<PredicateExpr>,
    pub(super) residual_predicate: Option<PredicateExpr>,
    pub(super) projection: Option<Expression>,
    pub(super) projected_columns: Vec<String>,
    pub(super) output_columns: Option<Vec<String>>,
    duplicate_keys: Option<Vec<String>>,
    pub(super) source_order_limit: Option<usize>,
    // Nonzero only for an unfiltered relational scan with proven input positions.
    pub(super) source_order_offset: usize,
    pub(super) embedded_derived_column_rewrites: Vec<String>,
}

/// A relational comparison has already required matching logical types.
/// Restore the exact extension after physical column demand is rebound.
/// Raw primitive predicates do not carry this proof.
#[cfg(unix)]
pub(super) fn temporal_literal(
    dtype: &DType,
    value: &shardloom_core::StatValue,
) -> Option<vortex::array::scalar::Scalar> {
    use vortex::array::{
        dtype::PType,
        scalar::{PValue, Scalar, ScalarValue},
    };
    let shardloom_core::StatValue::Int64(ticks) = value else {
        return None;
    };
    let DType::Extension(_) = dtype else {
        return None;
    };
    let bound = crate::native_temporal::temporal_dtype(dtype)?;
    let storage = match crate::native_temporal::unrestricted_storage(&bound)? {
        PType::I32 => PValue::I32(i32::try_from(*ticks).ok()?),
        PType::I64 => PValue::I64(*ticks),
        _ => return None,
    };
    Scalar::try_new(
        dtype.as_nonnullable(),
        Some(ScalarValue::Primitive(storage)),
    )
    .ok()
}

#[cfg(unix)]
pub(crate) fn typed_scan_filter(predicate: &PredicateExpr, dtype: &DType) -> Result<Expression> {
    lower_predicate(
        predicate,
        dtype,
        VortexQueryPrimitiveKind::FilterAndProject,
        temporal_literal,
    )
}

pub(super) fn lower_predicate(
    predicate: &PredicateExpr,
    dtype: &DType,
    primitive_kind: VortexQueryPrimitiveKind,
    typed: fn(&DType, &shardloom_core::StatValue) -> Option<vortex::array::scalar::Scalar>,
) -> Result<Expression> {
    use super::{
        ComparisonOp, in_list_to_vortex_expr, order_conjunction_predicates, predicate_field_expr,
        stat_value_to_vortex_literal, string_contains_to_vortex_expr,
    };
    use vortex::expr::{and_collect, eq, gt, gt_eq, is_not_null, is_null, lit, lt, lt_eq, not_eq};

    match predicate {
        PredicateExpr::AlwaysTrue => Ok(lit(true)),
        PredicateExpr::AlwaysFalse => Ok(lit(false)),
        PredicateExpr::And(predicates) => {
            if predicates.is_empty() {
                return Ok(lit(true));
            }
            let expressions = order_conjunction_predicates(predicates)
                .into_iter()
                .map(|predicate| lower_predicate(predicate, dtype, primitive_kind, typed))
                .collect::<Result<Vec<_>>>()?;
            and_collect(expressions).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local primitive conjunction produced no predicate expressions; no fallback execution was attempted"
                        .to_string(),
                )
            })
        }
        PredicateExpr::IsNull { column } => {
            let (lhs, _) = predicate_field_expr(dtype, column.as_str(), primitive_kind)?;
            Ok(is_null(lhs))
        }
        PredicateExpr::IsNotNull { column } => {
            let (lhs, _) = predicate_field_expr(dtype, column.as_str(), primitive_kind)?;
            Ok(is_not_null(lhs))
        }
        PredicateExpr::Compare { column, op, value } => {
            let (lhs, field_dtype) = predicate_field_expr(dtype, column.as_str(), primitive_kind)?;
            let rhs = match typed(&field_dtype, value) {
                Some(scalar) => lit(scalar),
                None => stat_value_to_vortex_literal(
                    value,
                    &field_dtype,
                    Some(column.as_str()),
                    primitive_kind,
                )?,
            };
            Ok(match op {
                ComparisonOp::Eq => eq(lhs, rhs),
                ComparisonOp::NotEq => not_eq(lhs, rhs),
                ComparisonOp::Lt => lt(lhs, rhs),
                ComparisonOp::LtEq => lt_eq(lhs, rhs),
                ComparisonOp::Gt => gt(lhs, rhs),
                ComparisonOp::GtEq => gt_eq(lhs, rhs),
            })
        }
        PredicateExpr::InList {
            column,
            values,
            negated,
        } => in_list_to_vortex_expr(column, values, *negated, dtype, primitive_kind),
        PredicateExpr::StringContains {
            column,
            needle,
            negated,
        } => string_contains_to_vortex_expr(column, needle, *negated, dtype, primitive_kind),
    }
}

/// Bind once for a resolved physical schema. Pruning still needs each
/// file's footer. A binding contains no file, ranges, statistics or results.
fn bind_original(
    dtype: &DType,
    expression: &Expression,
) -> vortex::error::VortexResult<vortex::expr::BoundExpression> {
    #[cfg(all(test, debug_assertions, unix))]
    super::native_relational_observation::record(|counts| counts.file_expression_bindings += 1);
    expression.bind(dtype)
}

pub(super) fn bind_expression(
    dtype: &DType,
    expression: &Expression,
) -> vortex::error::VortexResult<vortex::expr::BoundExpression> {
    bind_original(dtype, expression)?.optimize_recursive()
}

/// The immutable expressions submitted to Vortex. Consumers can inspect
/// these same bindings without rebuilding or re-optimizing a logical plan.
pub(crate) struct BoundScanExpressions {
    pub(crate) projection: Option<vortex::expr::BoundExpression>,
    pub(crate) filter: Option<vortex::expr::BoundExpression>,
    // A scan rewrite need not have the same statistics proof as the input.
    // Keep the original only when optimization actually changed the tree.
    before_rewrite: Option<Box<vortex::expr::BoundExpression>>,
    _metadata: shardloom_exec::live_memory::MemoryLease,
}

impl BoundScanExpressions {
    pub(super) fn bind(
        dtype: &DType,
        plan: &LocalVortexScanPlan,
        scope: crate::native_payload_schema::Scope<'_>,
    ) -> Result<Self> {
        Self::bind_parts(
            dtype,
            plan.projection.as_ref(),
            plan.filter.as_ref(),
            scope,
            super::vortex_error,
        )
    }

    pub(crate) fn bind_parts(
        dtype: &DType,
        projection: Option<&Expression>,
        filter: Option<&Expression>,
        scope: crate::native_payload_schema::Scope<'_>,
        error: fn(vortex::error::VortexError) -> ShardLoomError,
    ) -> Result<Self> {
        // Keep the existing per-node binding allowance until the last
        // reader releases the expressions. Certificate names and temporary
        // dependency walks have their own shorter lifetime.
        fn admit(
            expression: &Expression,
            credit: &mut shardloom_exec::live_memory::MemoryLease,
            scope: crate::native_payload_schema::Scope<'_>,
        ) -> Result<()> {
            scope.check_cancelled()?;
            credit.resize(credit.bytes().checked_add(1024).ok_or_else(|| {
                ShardLoomError::InvalidOperation("Vortex scan expression size overflow".into())
            })?)?;
            for child in expression.children() {
                admit(child, credit, scope)?;
            }
            Ok(())
        }
        scope.check_cancelled()?;
        let mut credit = scope.memory().reserve(0)?;
        for expression in [projection, filter].into_iter().flatten() {
            admit(expression, &mut credit, scope)?;
        }
        let projection = projection
            .map(|expr| bind_expression(dtype, expr).map_err(error))
            .transpose()?;
        let mut before_rewrite = None;
        let filter = if let Some(predicate) = filter {
            let original = bind_original(dtype, predicate).map_err(error)?;
            if let Some(optimized) = original.try_optimize_recursive().map_err(error)? {
                admit(predicate, &mut credit, scope)?;
                before_rewrite = Some(Box::new(original));
                Some(optimized)
            } else {
                Some(original)
            }
        } else {
            None
        };
        Ok(Self {
            projection,
            filter,
            before_rewrite,
            _metadata: credit,
        })
    }

    pub(crate) fn footer_filter(&self) -> Option<&vortex::expr::BoundExpression> {
        self.before_rewrite.as_deref().or(self.filter.as_ref())
    }

    /// Every physical file makes its own decision, even when fingerprints,
    /// ordering and datatypes allow the scan declaration to be shared.
    pub(super) fn exclusion(
        &self,
        file: &vortex::file::VortexFile,
        plan: &LocalVortexScanPlan,
    ) -> Result<Option<bool>> {
        self.footer_filter()
            .map(|filter| {
                super::file_pruning::can_prune_file_with_predicate(
                    file,
                    filter,
                    plan.pushdown_predicate.as_ref(),
                )
            })
            .transpose()
    }

    /// Immediate readers use the same binding and exact exclusion as a
    /// prepared scan. A successful proof must still update the file report.
    pub(super) fn for_file(
        file: &vortex::file::VortexFile,
        plan: &LocalVortexScanPlan,
        layout: &mut super::VortexLocalPrimitiveEmbeddedLayoutReport,
        scope: crate::native_payload_schema::Scope<'_>,
    ) -> Result<Self> {
        let expressions = Self::bind(file.dtype(), plan, scope)?;
        if let Some(pruned) = expressions.exclusion(file, plan)? {
            layout.mark_pruning_consulted(pruned)?;
        }
        Ok(expressions)
    }

    pub(crate) fn apply(
        &self,
        mut scan: vortex::layout::scan::scan_builder::ScanBuilder<vortex::array::ArrayRef>,
    ) -> vortex::layout::scan::scan_builder::ScanBuilder<vortex::array::ArrayRef> {
        if let Some(filter) = &self.filter {
            scan = scan.with_filter(filter.clone());
        }
        if let Some(projection) = &self.projection {
            scan = scan.with_projection(projection.clone());
        }
        scan
    }
}

impl LocalVortexScanPlan {
    pub(super) fn passthrough() -> Self {
        Self {
            filter: None,
            pushdown_predicate: None,
            residual_predicate: None,
            projection: None,
            projected_columns: Vec::new(),
            output_columns: None,
            duplicate_keys: None,
            source_order_limit: None,
            source_order_offset: 0,
            embedded_derived_column_rewrites: Vec::new(),
        }
    }

    fn declared(inputs: Vec<String>, outputs: Vec<String>) -> Self {
        Self {
            projected_columns: inputs,
            output_columns: Some(outputs),
            ..Self::passthrough()
        }
    }

    /// All variants in the file predicate grammar are checked by the
    /// exhaustive Vortex expression binder. Keep one tree alongside that
    /// bound expression for pruning, field demand and scan evidence.
    pub(super) fn bind_file_predicate(
        &mut self,
        predicate: Option<PredicateExpr>,
        dtype: &DType,
        kind: VortexQueryPrimitiveKind,
    ) -> Result<()> {
        let predicate = predicate.and_then(file_predicate);
        let filter = predicate
            .as_ref()
            .map(|p| predicate_to_vortex_expr(p, dtype, kind))
            .transpose()?;
        self.filter = filter;
        self.pushdown_predicate = predicate;
        Ok(())
    }

    fn require_residual(&mut self, predicate: PredicateExpr) -> Result<()> {
        let mut inputs = self
            .projected_columns
            .iter()
            .map(ColumnRef::new)
            .collect::<Result<Vec<_>>>()?;
        append_predicate_columns(&predicate, &mut inputs);
        let width = self.projected_columns.len();
        self.projected_columns.extend(
            inputs[width..]
                .iter()
                .map(|column| column.as_str().to_owned()),
        );
        self.output_columns.get_or_insert_default();
        self.residual_predicate = Some(predicate);
        Ok(())
    }

    pub(super) fn take_duplicate_keys(&mut self) -> Result<Vec<String>> {
        self.duplicate_keys.take().ok_or_else(|| ShardLoomError::InvalidOperation(
            "local Vortex duplicate selection is missing its declared keys; no fallback execution was attempted".into()
        ))
    }

    pub(super) fn take_declared_outputs(&mut self) -> Result<Vec<String>> {
        self.output_columns.take().ok_or_else(|| ShardLoomError::InvalidOperation(
            "local Vortex scan is missing its declared output columns; no fallback execution was attempted".into()
        ))
    }
}

fn field_projection(dtype: &DType, columns: &[String]) -> Option<Expression> {
    use vortex::expr::{root, select};
    if dtype.is_primitive() {
        return None;
    }
    let names = columns.iter().map(String::as_str).collect::<FieldNames>();
    #[cfg(all(test, debug_assertions, unix))]
    super::native_relational_observation::record_projection_expression();
    Some(select(names, root()))
}

/// Only a file reader consumes projection and filter expressions. A composed
/// operator observes the original predicate against the preceding relation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Input {
    File,
    Relation,
}

pub(super) fn required_filter(request: &VortexQueryPrimitiveRequest) -> Result<&PredicateExpr> {
    use VortexQueryPrimitiveKind as Kind;
    let description = if request.kind == Kind::FilterPredicate {
        "filter"
    } else {
        "filter-project"
    };
    request.predicate.as_ref().ok_or_else(|| {
        ShardLoomError::InvalidOperation(format!(
            "local Vortex row export {description} primitive was missing its predicate"
        ))
    })
}

pub(super) fn row_export_scan_plan(
    request: &VortexQueryPrimitiveRequest,
    dtype: &DType,
) -> Result<LocalVortexScanPlan> {
    bind_rows(request, dtype, Input::File)
}

pub(super) fn bind_rows(
    request: &VortexQueryPrimitiveRequest,
    dtype: &DType,
    input: Input,
) -> Result<LocalVortexScanPlan> {
    use VortexQueryPrimitiveKind as Kind;

    #[cfg(all(test, debug_assertions, unix))]
    super::native_relational_observation::record(|counts| counts.row_export_scan_plans += 1);
    let predicate = match request.kind {
        Kind::FilterPredicate | Kind::FilterAndProject => Some(required_filter(request)?),
        Kind::ProjectColumns | Kind::TailRows | Kind::DuplicateMaskRows => None,
        Kind::ExpressionProjectRows
        | Kind::DistinctRows
        | Kind::MeltRows
        | Kind::ExplodeRows
        | Kind::PivotRows
        | Kind::RollingWindowRows
        | Kind::DropDuplicateRows
        | Kind::SampleRows => request.predicate.as_ref(),
        Kind::CountAll
        | Kind::CountWhere
        | Kind::SimpleAggregate
        | Kind::SortRows
        | Kind::Unsupported => {
            return Err(ShardLoomError::InvalidOperation(
                concat!(
                    "local Vortex generic row export supports filter, project, filter-project, ",
                    "distinct, drop-duplicates, duplicate-mask, tail, sample, expression-project, ",
                    "melt, explode, pivot, and rolling-window primitives only; sort_rows uses its ",
                    "dedicated bounded row export path"
                )
                .into(),
            ));
        }
    };
    let mut plan = match request.kind {
        Kind::FilterPredicate => declared_projection(dtype, &ProjectionRequest::All, request.kind)?,
        Kind::DropDuplicateRows | Kind::SampleRows => {
            projection_with_hidden_inputs(dtype, request)?
        }
        _ => declared_projection(dtype, &request.projection, request.kind)?,
    };
    if let Some(predicate) = predicate {
        bind_predicate(&mut plan, predicate, dtype, request.kind, input)?;
    }
    if input == Input::File {
        plan.projection = field_projection(dtype, &plan.projected_columns);
    }
    plan.source_order_limit = request.source_order_limit;
    Ok(plan)
}

pub(super) fn projection_scan_plan(
    dtype: &DType,
    projection: &ProjectionRequest,
    primitive_kind: VortexQueryPrimitiveKind,
) -> Result<LocalVortexScanPlan> {
    let columns = projected_column_names(dtype, projection, primitive_kind)?;
    Ok(bound_projection(dtype, columns))
}

/// The requested fields are the output contract. A late sort needs only
/// ordering keys and, after a pushed filter, the original Vortex row index.
pub(super) fn sort_keys(
    dtype: &DType,
    request: &VortexQueryPrimitiveRequest,
    outputs: &[String],
    late: bool,
) -> Result<LocalVortexScanPlan> {
    let mut names = if late { Vec::new() } else { outputs.to_vec() };
    let fields = source_fields(dtype, request.kind)?;
    for order in &super::required_sort_rows(request)?.order_by {
        let column = ColumnRef::new(&order.column)?;
        if !names.iter().any(|name| name == column.as_str()) {
            require_field(fields, column.as_str())?;
            names.push(order.column.clone());
        }
    }
    let mut plan = LocalVortexScanPlan::declared(names, outputs.to_vec());
    if let Some(predicate) = &request.predicate {
        attach_predicate_to_scan_plan(&mut plan, predicate, dtype, request.kind)?;
    }
    if late && plan.filter.is_some() {
        plan.projection = Some(sort_rows_source_row_id_projection_expr(
            &plan.projected_columns,
        )?);
        plan.projected_columns
            .push(SHARDLOOM_SOURCE_ROW_ID_COLUMN.to_owned());
    } else {
        plan.projection = field_projection(dtype, &plan.projected_columns);
    }
    Ok(plan)
}

/// Use a validated field list on its own physical schema without resolving
/// the public projection a second time when the winning rows are known.
pub(super) fn bound_projection(dtype: &DType, columns: Vec<String>) -> LocalVortexScanPlan {
    let mut plan = LocalVortexScanPlan::declared(columns.clone(), columns);
    plan.projection = field_projection(dtype, &plan.projected_columns);
    plan
}

fn declared_projection(
    dtype: &DType,
    projection: &ProjectionRequest,
    primitive_kind: VortexQueryPrimitiveKind,
) -> Result<LocalVortexScanPlan> {
    let columns = projected_column_names(dtype, projection, primitive_kind)?;
    Ok(LocalVortexScanPlan::declared(columns.clone(), columns))
}

/// A duplicate key or a sampling weight can be required for reading without
/// being part of the declared output. Preserve that distinction through binding.
fn projection_with_hidden_inputs(
    dtype: &DType,
    request: &VortexQueryPrimitiveRequest,
) -> Result<LocalVortexScanPlan> {
    let outputs = projected_column_names(dtype, &request.projection, request.kind)?;
    let keys = if request.kind == VortexQueryPrimitiveKind::DropDuplicateRows {
        Some(drop_duplicate_key_columns(dtype, request, &outputs)?)
    } else {
        None
    };
    // Explicit references already passed ColumnRef validation. A wildcard
    // can introduce names from the file, including invalid empty names.
    if request.projection == ProjectionRequest::All {
        for name in &outputs {
            ColumnRef::new(name)?;
        }
    }
    let mut names = outputs.clone();
    if let Some(keys) = &keys {
        if keys != &outputs {
            let mut present: rustc_hash::FxHashSet<&str> =
                outputs.iter().map(String::as_str).collect();
            for key in keys {
                if matches!(
                    request.deduplicate_key_projection,
                    Some(ProjectionRequest::All)
                ) {
                    ColumnRef::new(key)?;
                }
                if present.insert(key) {
                    names.push(key.clone());
                }
            }
        }
    } else if let Some(weight) = request.sample_weight_column.as_ref()
        && !names.iter().any(|name| name == weight.as_str())
    {
        require_field(source_fields(dtype, request.kind)?, weight.as_str())?;
        names.push(weight.as_str().to_owned());
    }
    let mut plan = LocalVortexScanPlan::declared(names, outputs);
    plan.duplicate_keys = keys;
    Ok(plan)
}

pub(super) fn projection_request_from_declared_columns(
    declared_columns: &[String],
) -> Result<ProjectionRequest> {
    declared_columns
        .iter()
        .map(|column| ColumnRef::new(column.as_str()))
        .collect::<Result<Vec<_>>>()
        .map(ProjectionRequest::columns)
}

fn sort_rows_source_row_id_projection_expr(projected_columns: &[String]) -> Result<Expression> {
    if projected_columns
        .iter()
        .any(|column| column == SHARDLOOM_SOURCE_ROW_ID_COLUMN)
    {
        return Err(ShardLoomError::InvalidOperation(format!(
            "local Vortex sort cannot reserve internal row-id projection column '{SHARDLOOM_SOURCE_ROW_ID_COLUMN}' because the source already exposes that name; no fallback execution was attempted"
        )));
    }
    Ok(located_projection(
        projected_columns
            .iter()
            .map(|name| (name.clone(), name.clone())),
        SHARDLOOM_SOURCE_ROW_ID_COLUMN,
    ))
}

/// Project logical keys and their absolute source positions in the same scan.
pub(super) fn located_projection(
    columns: impl Iterator<Item = (String, String)>,
    position: &str,
) -> Expression {
    use vortex::array::dtype::Nullability;
    use vortex::expr::{col, pack};
    use vortex::layout::layouts::row_idx::row_idx;

    let mut elements = Vec::with_capacity(columns.size_hint().0 + 1);
    elements.extend(columns.map(|(name, source)| (name, col(source))));
    elements.push((position.to_owned(), row_idx()));
    pack(elements, Nullability::NonNullable)
}

/// A raw declaration can have empty or singleton conjunctions. Preserve
/// their original filter-presence and ordering semantics without cloning
/// literals or constructing a second tree of post-scan conditions.
pub(super) fn file_predicate(predicate: PredicateExpr) -> Option<PredicateExpr> {
    let PredicateExpr::And(parts) = predicate else {
        return Some(predicate);
    };
    let mut parts: Vec<_> = parts.into_iter().filter_map(file_predicate).collect();
    match parts.len() {
        0 => None,
        1 => parts.pop(),
        _ => Some(PredicateExpr::And(parts)),
    }
}

pub(super) fn attach_predicate_to_scan_plan(
    plan: &mut LocalVortexScanPlan,
    predicate: &PredicateExpr,
    dtype: &DType,
    primitive_kind: VortexQueryPrimitiveKind,
) -> Result<()> {
    bind_predicate(plan, predicate, dtype, primitive_kind, Input::File)?;
    if primitive_kind == VortexQueryPrimitiveKind::CountWhere {
        project_count_where_predicate_columns(plan, dtype);
    }
    Ok(())
}

fn bind_predicate(
    plan: &mut LocalVortexScanPlan,
    predicate: &PredicateExpr,
    dtype: &DType,
    primitive_kind: VortexQueryPrimitiveKind,
    input: Input,
) -> Result<()> {
    let rewrite = rewrite_predicate_for_embedded_derived_columns_with_evidence(
        dtype,
        primitive_kind,
        predicate,
    )?;
    if input == Input::File {
        plan.bind_file_predicate(Some(rewrite.predicate), dtype, primitive_kind)?;
        plan.embedded_derived_column_rewrites = rewrite.rewritten_columns;
    } else {
        // Preserve the file binder's type and literal checks. A relation has
        // already been read, so its own consumer must evaluate the full input.
        predicate_to_vortex_expr(&rewrite.predicate, dtype, primitive_kind)?;
        let width = plan.projected_columns.len();
        plan.require_residual(predicate.clone())?;
        let fields = source_fields(dtype, primitive_kind)?;
        for name in &plan.projected_columns[width..] {
            require_field(fields, name)?;
        }
    }
    Ok(())
}

fn project_count_where_predicate_columns(plan: &mut LocalVortexScanPlan, dtype: &DType) {
    let Some(predicate) = &plan.pushdown_predicate else {
        return;
    };
    if dtype.is_primitive()
        || plan.residual_predicate.is_some()
        || plan.projection.is_some()
        || !plan.projected_columns.is_empty()
    {
        return;
    }

    let mut projected_columns = Vec::new();
    append_predicate_columns(predicate, &mut projected_columns);
    if projected_columns.is_empty() {
        return;
    }
    let projected_column_names = projected_columns
        .into_iter()
        .map(|column| column.as_str().to_string())
        .collect::<Vec<_>>();
    plan.projection = field_projection(dtype, &projected_column_names);
    plan.projected_columns = projected_column_names;
    plan.output_columns = Some(Vec::new());
}

pub(super) fn row_export_columns_for_output_and_residual(
    output_columns: &[String],
    residual_predicate: Option<&PredicateExpr>,
) -> Result<Vec<String>> {
    let mut columns = output_columns
        .iter()
        .map(|column| ColumnRef::new(column.as_str()))
        .collect::<Result<Vec<_>>>()?;
    if let Some(predicate) = residual_predicate {
        append_predicate_columns(predicate, &mut columns);
    }
    Ok(columns
        .into_iter()
        .map(|column| column.as_str().to_string())
        .collect())
}

fn drop_duplicate_key_columns(
    dtype: &DType,
    request: &VortexQueryPrimitiveRequest,
    outputs: &[String],
) -> Result<Vec<String>> {
    let key_projection = request.deduplicate_key_projection.as_ref().ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "local Vortex drop_duplicates requires explicit row-key columns; no fallback execution was attempted"
                .to_string(),
        )
    })?;
    let key_columns = if key_projection == &request.projection {
        outputs.to_vec()
    } else {
        projected_column_names(dtype, key_projection, request.kind)?
    };
    if key_columns.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "local Vortex drop_duplicates requires at least one row-key column; no fallback execution was attempted"
                .to_string(),
        ));
    }
    Ok(key_columns)
}

/// Borrow Vortex's schema index. A primitive has only the implicit "value".
pub(super) fn source_fields(
    dtype: &DType,
    primitive_kind: VortexQueryPrimitiveKind,
) -> Result<Option<&StructFields>> {
    match dtype {
        DType::Struct(fields, _) => Ok(Some(fields)),
        DType::Primitive(..) => Ok(None),
        _ => Err(unsupported_source(dtype, primitive_kind)),
    }
}

fn require_field(fields: Option<&StructFields>, name: &str) -> Result<()> {
    if fields.map_or(name == "value", |fields| fields.find(name).is_some()) {
        Ok(())
    } else {
        Err(ShardLoomError::missing_input_column(name))
    }
}

pub(super) fn projected_column_names(
    dtype: &DType,
    projection: &ProjectionRequest,
    primitive_kind: VortexQueryPrimitiveKind,
) -> Result<Vec<String>> {
    #[cfg(all(test, debug_assertions, unix))]
    super::native_relational_observation::record(|counts| counts.projection_name_bindings += 1);
    match projection {
        ProjectionRequest::All => local_user_field_names(dtype, primitive_kind),
        ProjectionRequest::Columns(columns) => {
            // Use the index owned by this immutable Vortex schema. Existence
            // checks preserve the request order, including repeated names.
            let fields = source_fields(dtype, primitive_kind)?;
            let mut out = Vec::with_capacity(columns.len());
            for column in columns {
                let name = column.as_str();
                require_field(fields, name)?;
                out.push(name.to_owned());
            }
            Ok(out)
        }
    }
}

fn local_user_field_names(
    dtype: &DType,
    primitive_kind: VortexQueryPrimitiveKind,
) -> Result<Vec<String>> {
    Ok(local_field_names(dtype, primitive_kind)?
        .into_iter()
        .filter(|column| !is_shardloom_hidden_derived_column(column))
        .collect())
}

pub(super) fn local_field_names(
    dtype: &DType,
    primitive_kind: VortexQueryPrimitiveKind,
) -> Result<Vec<String>> {
    #[cfg(all(test, debug_assertions, unix))]
    super::native_relational_observation::record(|counts| counts.scan_field_name_lists += 1);
    match dtype {
        DType::Struct(fields, _) => Ok(fields
            .names()
            .iter()
            .map(|name| name.as_ref().to_string())
            .collect()),
        DType::Primitive(_, _) => Ok(vec!["value".to_string()]),
        other => Err(unsupported_source(other, primitive_kind)),
    }
}

fn unsupported_source(dtype: &DType, primitive_kind: VortexQueryPrimitiveKind) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "local primitive {} does not support top-level dtype {dtype:?}",
        primitive_kind.as_str()
    ))
}

pub(super) fn append_predicate_columns(predicate: &PredicateExpr, out: &mut Vec<ColumnRef>) {
    match predicate {
        PredicateExpr::AlwaysTrue | PredicateExpr::AlwaysFalse => {}
        PredicateExpr::And(predicates) => {
            for predicate in predicates {
                append_predicate_columns(predicate, out);
            }
        }
        PredicateExpr::IsNull { column }
        | PredicateExpr::IsNotNull { column }
        | PredicateExpr::Compare { column, .. }
        | PredicateExpr::StringContains { column, .. }
        | PredicateExpr::InList { column, .. } => append_unique_column(out, column),
    }
}

fn append_unique_column(out: &mut Vec<ColumnRef>, column: &ColumnRef) {
    if !out
        .iter()
        .any(|existing| existing.as_str() == column.as_str())
    {
        out.push(column.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_core::DatasetUri;
    use vortex::array::dtype::{Nullability, PType};

    const REQUIRED: Nullability = Nullability::NonNullable;
    const HIDDEN: &str = "__shardloom_derived_minute";

    fn projection(names: &[&str]) -> ProjectionRequest {
        ProjectionRequest::columns(
            names
                .iter()
                .map(|name| ColumnRef::new(*name).unwrap())
                .collect(),
        )
    }

    fn source() -> DType {
        DType::struct_(
            ["a", HIDDEN, "b", "c"]
                .into_iter()
                .map(|name| (name, DType::Primitive(PType::U64, REQUIRED))),
            REQUIRED,
        )
    }

    #[test]
    fn scan_rewrite_keeps_the_original_typed_predicate_for_each_footer() {
        use shardloom_exec::live_memory::LiveMemoryPool;
        use vortex::expr::{cast, get_item, gt, lit, root};

        let dtype = source();
        let predicate = gt(
            get_item("a", root()),
            cast(lit(7_u32), DType::Primitive(PType::U64, REQUIRED)),
        );
        let original = predicate.bind(&dtype).unwrap();
        let expected_scan = original.optimize_recursive().unwrap();
        assert_ne!(original, expected_scan);
        let bind = |memory: &LiveMemoryPool| {
            BoundScanExpressions::bind_parts(
                &dtype,
                None,
                Some(&predicate),
                memory.into(),
                super::super::vortex_error,
            )
        };
        let memory = LiveMemoryPool::new(64 << 10).unwrap();
        let expressions = bind(&memory).unwrap();
        assert_eq!(expressions.footer_filter(), Some(&original));
        assert_eq!(expressions.filter.as_ref(), Some(&expected_scan));
        let retained = memory.snapshot().reserved_bytes;
        drop(expressions);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        let denied = LiveMemoryPool::new(retained - 1).unwrap();
        assert!(bind(&denied).is_err());
        assert_eq!(denied.snapshot().reserved_bytes, 0);

        let literal = lit(true);
        let unchanged = BoundScanExpressions::bind_parts(
            &dtype,
            None,
            Some(&literal),
            (&memory).into(),
            super::super::vortex_error,
        )
        .unwrap();
        assert!(std::ptr::eq(
            unchanged.footer_filter().unwrap(),
            unchanged.filter.as_ref().unwrap()
        ));
        drop(unchanged);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn file_predicate_moves_lists_and_count_where_binds_each_dependency_once() {
        use shardloom_core::StatValue;
        let values = (0..64).map(StatValue::UInt64).collect::<Vec<_>>();
        let storage = values.as_ptr();
        let list = PredicateExpr::InList {
            column: ColumnRef::new("b").unwrap(),
            values,
            negated: false,
        };
        let dtype = source();
        let mut plan = LocalVortexScanPlan::passthrough();
        let kind = VortexQueryPrimitiveKind::CountWhere;
        plan.bind_file_predicate(
            Some(PredicateExpr::And(vec![
                PredicateExpr::And(Vec::new()),
                PredicateExpr::And(vec![list]),
            ])),
            &dtype,
            kind,
        )
        .unwrap();
        let Some(PredicateExpr::InList { values, .. }) = plan.pushdown_predicate.as_ref() else {
            panic!("the singleton list must remain the complete file filter");
        };
        assert_eq!(storage, values.as_ptr());
        assert!(plan.filter.is_some() && plan.residual_predicate.is_none());
        assert!(file_predicate(PredicateExpr::And(Vec::new())).is_none());

        let mut count = LocalVortexScanPlan::passthrough();
        let filter = PredicateExpr::And(vec![
            plan.pushdown_predicate.take().unwrap(),
            PredicateExpr::IsNotNull {
                column: ColumnRef::new("a").unwrap(),
            },
            PredicateExpr::IsNotNull {
                column: ColumnRef::new("b").unwrap(),
            },
        ]);
        attach_predicate_to_scan_plan(&mut count, &filter, &dtype, kind).unwrap();
        assert_eq!(count.projected_columns, ["b", "a"]);
        assert_eq!(count.output_columns, Some(Vec::new()));
        assert!(count.projection.is_some() && count.filter.is_some());
        assert!(count.residual_predicate.is_none());
    }

    #[test]
    fn schema_index_preserves_requested_order_and_all_field_visibility() {
        let dtype = source();
        let names = |projection| {
            projected_column_names(
                &dtype,
                &projection,
                VortexQueryPrimitiveKind::ProjectColumns,
            )
        };
        assert_eq!(names(ProjectionRequest::All).unwrap(), ["a", "b", "c"]);
        assert_eq!(
            names(projection(&["b", "a", HIDDEN, "b"])).unwrap(),
            ["b", "a", HIDDEN, "b"]
        );
        assert!(
            names(projection(&["a", "missing", "b"]))
                .unwrap_err()
                .to_string()
                .contains("missing")
        );
    }

    #[test]
    fn scalar_sources_still_require_a_supported_type_and_name() {
        let dtype = DType::Primitive(PType::I64, REQUIRED);
        let kind = VortexQueryPrimitiveKind::ProjectColumns;
        assert_eq!(
            projected_column_names(&dtype, &projection(&["value"]), kind).unwrap(),
            ["value"]
        );
        assert!(projected_column_names(&dtype, &projection(&["other"]), kind).is_err());
        assert!(projected_column_names(&DType::Utf8(REQUIRED), &projection(&[]), kind).is_err());
    }

    #[test]
    fn hidden_projection_reuses_checked_names_and_preserves_role_order() {
        let dtype = source();
        let uri = DatasetUri::new("fixture.vortex").unwrap();
        let same = VortexQueryPrimitiveRequest::drop_duplicate_rows(
            uri.clone(),
            ProjectionRequest::All,
            ProjectionRequest::All,
        );
        let reordered = VortexQueryPrimitiveRequest::drop_duplicate_rows(
            uri.clone(),
            projection(&["a"]),
            projection(&["b", "a", "c", "b"]),
        );
        let mut sample =
            VortexQueryPrimitiveRequest::sample_rows(uri, projection(&["c", "b"]), None, 2, 7);
        sample.sample_weight_column = Some(ColumnRef::new("b").unwrap());
        for input in [Input::Relation, Input::File] {
            #[cfg(all(unix, debug_assertions))]
            let observation = super::super::native_relational_observation::Session::start();
            let mut all = bind_rows(&same, &dtype, input).unwrap();
            assert_eq!(all.take_duplicate_keys().unwrap(), all.projected_columns);
            let mut hidden = bind_rows(&reordered, &dtype, input).unwrap();
            assert_eq!(hidden.projected_columns, ["a", "b", "c"]);
            assert_eq!(hidden.take_duplicate_keys().unwrap(), ["b", "a", "c", "b"]);
            assert_eq!(hidden.take_declared_outputs().unwrap(), ["a"]);
            let mut weighted = bind_rows(&sample, &dtype, input).unwrap();
            assert_eq!(weighted.projected_columns, ["c", "b"]);
            assert_eq!(weighted.take_declared_outputs().unwrap(), ["c", "b"]);
            #[cfg(all(unix, debug_assertions))]
            {
                let counts = observation.finish();
                assert_eq!(counts.projection_name_bindings, 4);
                assert_eq!(counts.scan_field_name_lists, 1);
            }
        }
    }

    #[test]
    fn hidden_keys_and_weight_are_read_once_and_never_widen_the_result() {
        let dtype = source();
        let uri = DatasetUri::new("fixture.vortex").unwrap();
        let out = projection(&["b", "a"]);
        let drop = VortexQueryPrimitiveRequest::drop_duplicate_rows(
            uri.clone(),
            out.clone(),
            projection(&["c", "a"]),
        );
        let mut sample = VortexQueryPrimitiveRequest::sample_rows(uri, out, None, 2, 7);
        sample.sample_weight_column = Some(ColumnRef::new("c").unwrap());
        for req in [&drop, &sample] {
            let mut plan = row_export_scan_plan(req, &dtype).unwrap();
            assert_eq!(plan.projected_columns, ["b", "a", "c"]);
            assert_eq!(plan.take_declared_outputs().unwrap(), ["b", "a"]);
            assert!(plan.take_declared_outputs().is_err());
            if req.kind == VortexQueryPrimitiveKind::DropDuplicateRows {
                assert_eq!(plan.take_duplicate_keys().unwrap(), ["c", "a"]);
            }
            assert!(plan.take_duplicate_keys().is_err());
        }
        sample.sample_weight_column = Some(ColumnRef::new("missing").unwrap());
        assert!(row_export_scan_plan(&sample, &dtype).is_err());
    }

    #[cfg(all(unix, debug_assertions))]
    #[test]
    fn explicit_filters_and_aggregates_use_the_native_field_index() {
        use super::super::{
            native_relational_observation::Session,
            rewrite_simple_aggregate_for_embedded_derived_columns,
            shardloom_utf8_length_derived_column,
        };
        use crate::{VortexSimpleAggregateMeasure, VortexSimpleAggregateRequest};
        use shardloom_core::{ComparisonOp, StatValue};

        let hidden = shardloom_utf8_length_derived_column("name");
        let source = DType::struct_(
            [
                ("name", DType::Utf8(REQUIRED)),
                (hidden.as_str(), DType::Primitive(PType::U64, REQUIRED)),
            ],
            REQUIRED,
        );
        let predicate = PredicateExpr::Compare {
            column: ColumnRef::new("name").unwrap(),
            op: ComparisonOp::NotEq,
            value: StatValue::Utf8(String::new()),
        };
        let measure = VortexSimpleAggregateMeasure::new(
            "avg",
            Some(ColumnRef::new("name").unwrap()),
            "mean_length".into(),
        )
        .with_value_transform("length");
        let aggregate = VortexSimpleAggregateRequest::new(vec![measure]);
        let request = VortexQueryPrimitiveRequest::distinct_rows(
            DatasetUri::new("example.vortex").unwrap(),
            projection(&["name"]),
            Some(predicate.clone()),
        );
        let observed = Session::start();
        let scan = row_export_scan_plan(&request, &source).unwrap();
        assert_eq!(scan.embedded_derived_column_rewrites, [hidden.as_str()]);
        let rewritten = rewrite_simple_aggregate_for_embedded_derived_columns(
            &source,
            &aggregate,
            Some(&predicate),
        )
        .unwrap();
        assert_eq!(rewritten.rewritten_columns, [hidden.as_str()]);
        assert_eq!(rewritten.predicate, scan.pushdown_predicate);
        assert_eq!(
            rewritten.aggregate.measures[0]
                .column
                .as_ref()
                .unwrap()
                .as_str(),
            hidden
        );
        assert_eq!(observed.finish().scan_field_name_lists, 0);
    }
}
