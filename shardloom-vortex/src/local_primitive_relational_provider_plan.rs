//! Semantic lowering into existing file-provider requests. No SQL or query IDs.
//!
//! The ordinary binder validates the complete tree first. This pass recognizes
//! only complete equivalent pipelines; unknown expressions keep that bound tree.

use super::view::{Kind as Step, View};
use crate::{
    local_primitives::{
        native_relational_aggregate,
        native_relational_expression::{Expression, Kind as E, scalar::Function},
        prepared_relational::{Node, ScanSource},
    },
    query_primitive::{
        VortexAggregateExpression, VortexAggregateHavingExpr, VortexAggregateOrderExpr,
        VortexQueryPrimitiveKind as Kind, VortexQueryPrimitiveRequest as Request,
        VortexSimpleAggregateMeasure, VortexSimpleAggregateRequest, VortexSortRowsRequest,
        VortexSortTiePolicy,
    },
};
use shardloom_core::{
    BinaryOp, ColumnRef, ComparisonOp, DatasetUri, PredicateExpr, StatValue, UnaryOp,
};
use shardloom_plan::ProjectionRequest;
use std::collections::BTreeMap;
use vortex::array::dtype::{DType, PType};

pub(super) struct Lowered {
    pub(super) request: Request,
    /// Names in the provider output, in the original bound result's order.
    pub(super) output: Vec<String>,
}

/// A Sort observes its original payload, including hidden output fields and
/// rows outside a later range. The bounded file kernel observes only retained
/// payloads, so it cannot replace fallible typed payload validation. Inspect the
/// bound Sort schema: a projection before Sort may already have removed fields.
pub(super) fn sort_requires_payload_validation(root: &Node) -> bool {
    let mut plan = View::Node(root);
    loop {
        plan = match plan.kind() {
            Step::Sort { input, spec } => {
                return spec.fields.iter().any(|(name, dtype)| match dtype {
                    DType::Null | DType::Bool(_) => false,
                    DType::Primitive(ptype, _) => !ptype.is_int(),
                    // The file kernel validates every decoded text key before
                    // candidate cutoff. Non-key text is late payload and can
                    // still contain malformed bytes outside the winning rows.
                    DType::Utf8(_) => column_origin(input, name).is_none_or(|source| {
                        !spec
                            .keys
                            .iter()
                            .any(|key| column_origin(input, key.column.as_str()) == Some(source))
                    }),
                    _ => true,
                });
            }
            Step::Project { input, .. } | Step::Limit { input, .. } => input,
            // Called only after a complete SortRows lowering. Other plans do
            // not acquire a payload obligation from an unrelated source field.
            _ => return true,
        };
    }
}

fn column_origin<'a>(mut plan: View<'a>, mut name: &'a str) -> Option<&'a str> {
    loop {
        plan = match plan.kind() {
            Step::Scan {
                source: ScanSource::File(_),
                ..
            } => return Some(name),
            // Partition admission validates the same direct field on every
            // branch. This pass only resolves the physical column name.
            Step::UnionAll { left, .. } => left,
            Step::Filter { input, .. } => input,
            Step::Project { input, expressions } => {
                let (_, expression) = plan
                    .fields()
                    .iter()
                    .zip(expressions)
                    .find(|((field, _), _)| field == name)?;
                let E::Column(source) = &expression.kind else {
                    return None;
                };
                name = source;
                input
            }
            _ => return None,
        };
    }
}

#[derive(Clone, PartialEq, Eq)]
enum Value {
    Column(String),
    Constant(i64),
    Transform {
        column: String,
        function: &'static str,
        offset: Option<i64>,
        extra: Vec<String>,
    },
}

impl Value {
    fn source_column(&self) -> Option<&str> {
        match self {
            Self::Column(column) | Self::Transform { column, .. } => Some(column),
            Self::Constant(_) => None,
        }
    }

    fn column(&self) -> Option<&str> {
        match self {
            Self::Column(name) => Some(name),
            _ => None,
        }
    }

    fn group(&self, name: &str, anchor: &str) -> Option<VortexAggregateExpression> {
        let (column, function, offset, extra) = match self {
            Self::Column(column) => (column.as_str(), "identity", None, vec![]),
            Self::Constant(value) => (anchor, "constant_int", Some(*value), vec![]),
            Self::Transform {
                column,
                function,
                offset,
                extra,
            } => (column.as_str(), *function, *offset, extra.clone()),
        };
        Some(VortexAggregateExpression {
            alias: name.to_owned(),
            column: ColumnRef::new(column).ok()?,
            extra_columns: extra
                .iter()
                .map(ColumnRef::new)
                .collect::<Result<_, _>>()
                .ok()?,
            function: function.into(),
            argument_offset: offset,
        })
    }

    fn measure(
        &self,
        measure: &VortexSimpleAggregateMeasure,
    ) -> Option<VortexSimpleAggregateMeasure> {
        let mut measure = measure.clone();
        match self {
            Self::Column(column) => measure.column = Some(ColumnRef::new(column).ok()?),
            Self::Transform {
                column,
                function,
                offset,
                extra,
            } if extra.is_empty() => {
                measure.column = Some(ColumnRef::new(column).ok()?);
                if matches!(*function, "add_offset" | "add_signed_offset") {
                    if !matches!(
                        measure.function.to_ascii_lowercase().as_str(),
                        "sum" | "avg"
                    ) {
                        return None;
                    }
                    measure.argument_offset = *offset;
                } else {
                    measure.value_transform = Some((*function).into());
                }
            }
            Self::Constant(_) if measure.function.eq_ignore_ascii_case("count") => {
                measure.column = None;
            }
            _ => return None,
        }
        Some(measure)
    }
}

struct Input {
    uri: DatasetUri,
    prefix: Option<usize>,
    columns: BTreeMap<String, Value>,
    predicate: Option<PredicateExpr>,
    // Do not discard an unused computed expression that could fail at runtime.
    evaluated: Vec<Value>,
}

/// The caller reserves declaration scratch before this metadata-only pass and
/// verifies every output dtype against the already-bound relational schema.
pub(super) fn lower(
    plan: &Node,
    source: &DType,
    names: &[String],
    resident: Option<shardloom_core::FloatPolicy>,
    parallel: bool,
) -> Option<Lowered> {
    let mut plan = View::Node(plan);
    let mut output = names.to_vec();
    let mut limit = None;
    let mut order: Option<Vec<VortexAggregateOrderExpr>> = None;
    let mut having: Vec<VortexAggregateHavingExpr> = Vec::new();
    // Projections may select/rename output fields without moving data work.
    // Ranges and ordering have one position each; arbitrary compositions remain
    // on the native relational provider rather than being silently reordered.
    loop {
        match plan.kind() {
            Step::Project { input, expressions }
                if expressions
                    .iter()
                    .all(|expr| matches!(expr.kind, E::Column(_))) =>
            {
                for column in &mut output {
                    let (_, expr) = plan
                        .fields()
                        .iter()
                        .zip(expressions)
                        .find(|((name, _), _)| name == column)?;
                    let E::Column(source) = &expr.kind else {
                        return None;
                    };
                    column.clone_from(source);
                }
                if let Some(keys) = &mut order {
                    for key in keys {
                        let (_, expr) = plan
                            .fields()
                            .iter()
                            .zip(expressions)
                            .find(|((name, _), _)| name == &key.column)?;
                        let E::Column(source) = &expr.kind else {
                            return None;
                        };
                        key.column.clone_from(source);
                    }
                }
                for predicate in &mut having {
                    let (_, expr) = plan
                        .fields()
                        .iter()
                        .zip(expressions)
                        .find(|((name, _), _)| name == &predicate.column)?;
                    let E::Column(source) = &expr.kind else {
                        return None;
                    };
                    predicate.column.clone_from(source);
                }
                plan = input;
            }
            Step::Limit {
                input,
                offset,
                count,
            } if limit.is_none() && order.is_none() && having.is_empty() => {
                if count == 0 || offset.checked_add(count).is_none() {
                    return None;
                }
                limit = Some((count, offset));
                plan = input;
            }
            Step::Sort { input, spec } if order.is_none() && having.is_empty() => {
                order = Some(
                    spec.keys
                        .iter()
                        .map(|key| VortexAggregateOrderExpr {
                            column: key.column.as_str().to_owned(),
                            descending: key.descending,
                            nulls: key.nulls,
                        })
                        .collect::<Vec<_>>(),
                );
                plan = input;
            }
            Step::Filter { input, predicate } if alias_aggregate(input) => {
                if let Some(predicates) = having_predicates(predicate) {
                    having.extend(predicates);
                    plan = input;
                } else {
                    break;
                }
            }
            _ => break,
        }
    }
    if let Step::Aggregate {
        input: child,
        spec,
        count_partial,
    } = plan.kind()
    {
        let input = file_aggregate_input(child, spec, source, resident, parallel, count_partial)?;
        return lower_aggregate(input, spec, source, output, limit, order, having);
    }
    if !having.is_empty() {
        return None;
    }
    match order {
        Some(order) => lower_sort(plan, source, output, order, limit?),
        None => lower_projection(plan, source, output, limit),
    }
}

/// A physical field may supply multiple declared aliases. Preserve first use
/// for the reader and keep the complete ordered mapping for the consumer.
fn physical_projection(input: &Input, output: &mut [String]) -> Option<ProjectionRequest> {
    if !input.evaluated.is_empty() {
        return None;
    }
    let mut columns = Vec::with_capacity(output.len().min(input.columns.len()));
    let mut seen = std::collections::HashSet::with_capacity(columns.capacity());
    for column in output {
        let physical = input.columns.get(column)?.column()?;
        if physical != column {
            physical.clone_into(column);
        }
        if seen.insert(physical) {
            columns.push(ColumnRef::new(physical).ok()?);
        }
    }
    Some(ProjectionRequest::Columns(columns))
}

fn lower_projection(
    plan: View<'_>,
    source: &DType,
    mut output: Vec<String>,
    limit: Option<(usize, usize)>,
) -> Option<Lowered> {
    if limit.is_some_and(|(_, offset)| offset != 0) {
        return None;
    }
    let input = input(plan, source)?;
    let projection = physical_projection(&input, &mut output)?;
    let mut request = match input.predicate {
        Some(predicate) => Request::filter_and_project(input.uri, predicate, projection),
        None => Request::project(input.uri, projection),
    };
    request.source_order_limit = match (limit, input.prefix) {
        (Some((count, _)), Some(prefix)) => Some(count.min(prefix)),
        (Some((count, _)), None) => Some(count),
        (None, prefix) => prefix,
    };
    Some(Lowered { request, output })
}

fn alias_aggregate(mut node: View<'_>) -> bool {
    loop {
        node = match node.kind() {
            Step::Aggregate { .. } => return true,
            Step::Project { input, expressions }
                if expressions
                    .iter()
                    .all(|expr| matches!(expr.kind, E::Column(_))) =>
            {
                input
            }
            Step::Filter { input, .. } => input,
            _ => return false,
        };
    }
}

fn constant_group_anchor<'a>(
    input: &'a Input,
    aggregate: &native_relational_aggregate::Spec,
    source: &'a DType,
) -> Option<&'a str> {
    // A constant needs row cardinality, not a new payload column. Reuse a
    // source field already required by a real key/measure where possible.
    aggregate
        .groups
        .iter()
        .map(|(name, _)| name)
        .chain(
            aggregate
                .measures
                .iter()
                .filter_map(|measure| measure.column.as_ref()),
        )
        .filter_map(|name| input.columns.get(name))
        .find_map(Value::source_column)
        .or_else(|| {
            source
                .as_struct_fields_opt()?
                .names()
                .iter()
                .next()
                .map(AsRef::as_ref)
        })
}

fn file_aggregate_input(
    child: View<'_>,
    spec: &native_relational_aggregate::Spec,
    source: &DType,
    resident: Option<shardloom_core::FloatPolicy>,
    parallel: bool,
    count_partial: bool,
) -> Option<Input> {
    // Binding proved a total order. Each delivery supplies its own validity.
    // Keep the credited weighted group owner. The file scan beneath it
    // still owns projection, pruning and encoded values. Explicit spill
    // permission, if present, belongs to the complete file operation.
    if resident.is_some() && count_partial {
        return None;
    }
    if spec.measures.is_empty()
        || spec.measures.len() > 1024
        || spec.groups.len() > 1024
        || spec
            .measures
            .iter()
            .any(|m| !m.function.is_legacy() || m.filter_column.is_some())
    {
        return None;
    }
    let input = input(child, source)?;
    // Raw fields and aliases do not require a file transform. Keep the
    // bound groups, membership, masks and measure pages together. The child scan
    // still owns file pruning and projection. Computed file expressions
    // retain their separate eligibility checks below.
    // Leave unfiltered metadata counts, computed inputs, spills and
    // order-sensitive sums with their original owner. Only an exact
    // total over a filtered column can use the shared worker states.
    if resident.is_some_and(|policy| {
        spec.owns_typed_group_values(policy)
            || spec.owns_integer_distinct()
            || (parallel && input.predicate.is_some() && spec.admits_exact_totals())
    }) && input.evaluated.is_empty()
        && spec
            .groups
            .iter()
            .all(|(name, _)| input.columns.get(name).and_then(Value::column).is_some())
    {
        return None;
    }
    Some(input)
}

fn lower_aggregate(
    input: Input,
    aggregate: &native_relational_aggregate::Spec,
    source: &DType,
    mut output: Vec<String>,
    limit: Option<(usize, usize)>,
    order: Option<Vec<VortexAggregateOrderExpr>>,
    having: Vec<VortexAggregateHavingExpr>,
) -> Option<Lowered> {
    if input.prefix.is_some() {
        return None;
    }
    // COUNT(*) needs no row carrier. Resolve the optional constant
    // anchor only when lowering a computed group expression.
    let anchor = constant_group_anchor(&input, aggregate, source);
    let mut used = Vec::new();
    let mut groups = Vec::new();
    let mut expressions = Vec::new();
    for (key, _) in aggregate.groups.iter() {
        let value = input.columns.get(key)?;
        used.push(value);
        if value.column() == Some(key.as_str()) {
            groups.push(ColumnRef::new(key).ok()?);
        } else {
            expressions.push(value.group(key.as_str(), anchor?)?);
        }
    }
    // Mixed raw/computed keys must preserve the bound declaration's ordering.
    // The primitive SQL route uses these same identity expressions; silently
    // moving all raw keys first changes physical strategy selection.
    if !groups
        .iter()
        .map(ColumnRef::as_str)
        .chain(
            expressions
                .iter()
                .map(|expression| expression.alias.as_str()),
        )
        .eq(aggregate.groups.iter().map(|(name, _)| name.as_str()))
    {
        expressions = aggregate
            .groups
            .iter()
            .map(|(name, _)| input.columns.get(name)?.group(name, anchor?))
            .collect::<Option<Vec<_>>>()?;
        groups.clear();
    }
    let mut measures = Vec::new();
    for (index, measure) in aggregate.measures.iter().enumerate() {
        let declaration = VortexSimpleAggregateMeasure::new(
            measure.function.as_str(),
            measure
                .column
                .as_ref()
                .map(ColumnRef::new)
                .transpose()
                .ok()?,
            aggregate
                .fields
                .get(aggregate.groups.len() + index)?
                .0
                .clone(),
        );
        if let Some(column) = &measure.column {
            let value = input.columns.get(column)?;
            used.push(value);
            measures.push(value.measure(&declaration)?);
        } else {
            measures.push(declaration);
        }
    }
    if input.evaluated.iter().any(|value| !used.contains(&value)) {
        return None;
    }
    // An ungrouped COUNT(*) always emits one row, even for an empty file.
    // A positive LIMIT at offset zero preserves that row. Keep any range
    // that could suppress it, HAVING and ordering on the aggregate path.
    if groups.is_empty()
        && expressions.is_empty()
        && measures.len() == 1
        && measures[0].function.eq_ignore_ascii_case("count")
        && measures[0].column.is_none()
        && limit.is_none_or(|(count, offset)| count > 0 && offset == 0)
        && order.is_none()
        && having.is_empty()
    {
        let mut request = Request::count_all(input.uri);
        if let Some(predicate) = input.predicate {
            request.kind = Kind::CountWhere;
            request.predicate = Some(predicate);
        }
        for name in &mut output {
            if name != &measures[0].alias {
                return None;
            }
            *name = "count".into();
        }
        return Some(Lowered { request, output });
    }
    let aggregate = VortexSimpleAggregateRequest {
        group_by: groups,
        group_expressions: expressions,
        measures,
        order_by: order.unwrap_or_default(),
        having,
        offset: limit.map_or(0, |(_, offset)| offset),
        spill: None,
    };
    let mut request = Request::simple_aggregate(input.uri, aggregate);
    request.predicate = input.predicate;
    request.source_order_limit = limit.map(|(count, _)| count);
    Some(Lowered { request, output })
}

fn lower_sort(
    plan: View<'_>,
    source: &DType,
    mut output: Vec<String>,
    order: Vec<VortexAggregateOrderExpr>,
    (count, offset): (usize, usize),
) -> Option<Lowered> {
    let input = input(plan, source)?;
    if input.prefix.is_some() {
        return None;
    }
    let projection = physical_projection(&input, &mut output)?;
    let mut keys = Vec::new();
    for mut key in order {
        input
            .columns
            .get(&key.column)?
            .column()?
            .clone_into(&mut key.column);
        keys.push(key);
    }
    let mut request = Request::for_relational_input(Kind::SortRows, projection);
    request.source_uri = Some(input.uri);
    request.predicate = input.predicate;
    request.source_order_limit = Some(count);
    request.sort_rows = Some(VortexSortRowsRequest {
        order_by: keys,
        offset,
        tie_policy: VortexSortTiePolicy::First,
        spill: None,
    });
    Some(Lowered { request, output })
}

fn input(mut plan: View<'_>, source: &DType) -> Option<Input> {
    // Borrowed steps are covered by provider scratch. A flat public pipeline
    // must not recreate a recursive tree or recurse once for every stage.
    let mut steps = Vec::new();
    let mut input = loop {
        match plan.kind() {
            // Use the left schema for name lowering only. Admission requires
            // identical direct scans across every branch before execution.
            Step::UnionAll { left, .. } => plan = left,
            Step::Scan {
                source: ScanSource::File(_),
                source_uri,
                predicate,
                plan: scan,
            } if scan.source_order_offset == 0 && scan.source_order_limit != Some(0) => {
                break Input {
                    uri: source_uri.clone(),
                    prefix: scan.source_order_limit,
                    columns: plan
                        .fields()
                        .iter()
                        .map(|(name, _)| (name.clone(), Value::Column(name.clone())))
                        .collect(),
                    predicate: predicate.clone(),
                    evaluated: vec![],
                };
            }
            Step::Project { input, .. } | Step::Filter { input, .. } => {
                steps.push(plan);
                plan = input;
            }
            _ => return None,
        }
    };
    for plan in steps.into_iter().rev() {
        match plan.kind() {
            Step::Project { expressions, .. } => {
                let mut columns = BTreeMap::new();
                for ((name, _), expression) in plan.fields().iter().zip(expressions) {
                    let value = value(expression, &input.columns, source)?;
                    if matches!(value, Value::Transform { .. }) && !input.evaluated.contains(&value)
                    {
                        input.evaluated.push(value.clone());
                    }
                    if columns.insert(name.clone(), value).is_some() {
                        return None;
                    }
                }
                input.columns = columns;
            }
            Step::Filter { predicate, .. } => {
                // A projection may fail even for a row that a later filter rejects.
                if !input.evaluated.is_empty() {
                    return None;
                }
                let predicate = checked_predicate(predicate, &input.columns, source)?;
                input.predicate = Some(conjoin(input.predicate, predicate));
            }
            _ => unreachable!("only projection/filter steps were retained"),
        }
    }
    Some(input)
}

/// Accumulated flat stages must not create a recursively nested predicate.
pub(in crate::local_primitives) fn conjoin(
    prior: Option<PredicateExpr>,
    predicate: PredicateExpr,
) -> PredicateExpr {
    match prior {
        Some(PredicateExpr::And(mut children)) => {
            children.push(predicate);
            PredicateExpr::And(children)
        }
        Some(prior) => PredicateExpr::And(vec![prior, predicate]),
        None => predicate,
    }
}

fn value(expr: &Expression, columns: &BTreeMap<String, Value>, source: &DType) -> Option<Value> {
    match &expr.kind {
        E::Column(column) => columns.get(column).cloned(),
        E::Literal(_) => Some(Value::Constant(integer_literal(expr)?)),
        E::Binary(left, op @ (BinaryOp::Add | BinaryOp::Subtract), right) => {
            offset_value(left, *op, right, columns, source)
        }
        E::Function { function, args } => {
            let column = value(&args[0], columns, source)?.column()?.to_owned();
            let function = match function {
                Function::ByteLength => "length",
                Function::EpochMinute { truncate: false } => "extract_minute",
                Function::EpochMinute { truncate: true } => "date_trunc_minute",
                Function::Domain { regex: true } => "regex_domain",
                Function::Domain { regex: false } => "url_domain",
                _ => return None,
            };
            Some(Value::Transform {
                column,
                function,
                offset: None,
                extra: vec![],
            })
        }
        E::Conditional(condition, yes, no) => {
            // Reuse the admitted two-integer-zero conditional provider by
            // structure; operand names are arbitrary. Nullable inputs keep the
            // ordinary CASE evaluator because its branch/null rules differ.
            if !matches!(stat_literal(no), Some(StatValue::Utf8(text)) if text.is_empty()) {
                return None;
            }
            let E::Binary(left, BinaryOp::And, right) = &condition.kind else {
                return None;
            };
            let nonnull = |name: &str| {
                let dtype = source.as_struct_fields_opt()?.field(name)?;
                (!source.is_nullable() && !dtype.is_nullable()).then_some(dtype)
            };
            let zero_column = |expr: &Expression| {
                let E::Compare(left, ComparisonOp::Eq, right) = &expr.kind else {
                    return None;
                };
                if integer_literal(right)? != 0 {
                    return None;
                }
                let name = value(left, columns, source)?.column()?.to_owned();
                match nonnull(&name)? {
                    DType::Primitive(ptype, _)
                        if ptype.is_signed_int() || ptype.is_unsigned_int() =>
                    {
                        Some(name)
                    }
                    _ => None,
                }
            };
            let column = value(yes, columns, source)?.column()?.to_owned();
            if !matches!(nonnull(&column)?, DType::Utf8(_)) {
                return None;
            }
            Some(Value::Transform {
                column,
                function: "case_search_adv_zero_referer_else_empty",
                offset: None,
                extra: vec![zero_column(left)?, zero_column(right)?],
            })
        }
        _ => None,
    }
}

fn offset_value(
    left: &Expression,
    op: BinaryOp,
    right: &Expression,
    columns: &BTreeMap<String, Value>,
    source: &DType,
) -> Option<Value> {
    let column = value(left, columns, source)?.column()?.to_owned();
    let mut offset = integer_literal(right)?;
    if op == BinaryOp::Subtract {
        offset = offset.checked_neg()?;
    }
    let dtype = source.as_struct_fields_opt()?.field(&column)?;
    // Prove the entire source domain remains exact in both typed integer
    // evaluation and the existing aggregate's float argument transform.
    // Wide/overflow-prone arithmetic retains its ordinary evaluator.
    let (min, max) = match dtype {
        DType::Primitive(PType::I8, _) => (i64::from(i8::MIN), i64::from(i8::MAX)),
        DType::Primitive(PType::I16, _) => (i64::from(i16::MIN), i64::from(i16::MAX)),
        DType::Primitive(PType::I32, _) => (i64::from(i32::MIN), i64::from(i32::MAX)),
        DType::Primitive(PType::U8, _) => (0, i64::from(u8::MAX)),
        DType::Primitive(PType::U16, _) => (0, i64::from(u16::MAX)),
        DType::Primitive(PType::U32, _) => (0, i64::from(u32::MAX)),
        _ => return None,
    };
    let exact = 1_i64 << 53;
    if offset < -exact
        || offset > exact
        || min.checked_add(offset)? < -exact
        || max.checked_add(offset)? > exact
    {
        return None;
    }
    // An unsigned literal promotes unsigned input to U64; a signed literal
    // promotes these narrower inputs to I64.
    let unsigned = matches!(stat_literal(right), Some(StatValue::UInt64(_)))
        && matches!(dtype, DType::Primitive(ptype, _) if ptype.is_unsigned_int());
    if unsigned && min.checked_add(offset)? < 0 {
        return None;
    }
    Some(Value::Transform {
        column,
        function: if unsigned {
            "add_offset"
        } else {
            "add_signed_offset"
        },
        offset: Some(offset),
        extra: vec![],
    })
}

fn integer_literal(expr: &Expression) -> Option<i64> {
    match stat_literal(expr)? {
        StatValue::Int64(value) => Some(value),
        StatValue::UInt64(value) => i64::try_from(value).ok(),
        _ => None,
    }
}

fn stat_literal(expr: &Expression) -> Option<StatValue> {
    let E::Literal(scalar) = &expr.kind else {
        return None;
    };
    if scalar.is_null() {
        return Some(StatValue::Null);
    }
    let value = crate::local_primitives::vortex_scalar_to_stat_value(scalar)?;
    if matches!(value, StatValue::Float64(value) if !value.is_finite()) {
        return None;
    }
    Some(value)
}

fn column(expr: &Expression, columns: &BTreeMap<String, Value>) -> Option<ColumnRef> {
    let E::Column(name) = &expr.kind else {
        return None;
    };
    ColumnRef::new(columns.get(name.as_str())?.column()?).ok()
}

/// Reuse the provider's predicate lowering for a fully bound alias-only scan.
/// The binder owns declaration allocation and retains all operator barriers.
pub(in crate::local_primitives) fn scan_predicate(
    expr: &Expression,
    aliases: &BTreeMap<String, String>,
    source: &DType,
    file: Option<&vortex::file::VortexFile>,
) -> Option<(PredicateExpr, bool)> {
    let columns = aliases
        .iter()
        .map(|(name, source)| (name.clone(), Value::Column(source.clone())))
        .collect();
    bound_scan_predicate(expr, &columns, source, file)
}

// Admit a conjunction only when every leaf has an exact provider proof.
// Keep the physical column mapping shared across the entire expression.
fn bound_scan_predicate(
    expr: &Expression,
    columns: &BTreeMap<String, Value>,
    source: &DType,
    file: Option<&vortex::file::VortexFile>,
) -> Option<(PredicateExpr, bool)> {
    if let E::Binary(left, BinaryOp::And, right) = &expr.kind {
        let (lhs, left_facts) = bound_scan_predicate(left, columns, source, file)?;
        let (rhs, right_facts) = bound_scan_predicate(right, columns, source, file)?;
        return Some((
            PredicateExpr::And(vec![lhs, rhs]),
            left_facts || right_facts,
        ));
    }
    let predicate = predicate(expr, columns)?;
    if matches!(&expr.kind, E::Compare(left, ..) if left.dtype.is_extension()) {
        return temporal_comparison(expr, &predicate, source).then_some((predicate, false));
    }
    if predicate_preserves_typed_semantics(&predicate, source) {
        Some((predicate, false))
    } else {
        super::source_facts::admit(predicate, file?).map(|predicate| (predicate, true))
    }
}

/// Preserve the bound unit and timezone before using signed ticks in a
/// predicate. A raw integer request never establishes this type equality.
fn temporal_comparison(expr: &Expression, predicate: &PredicateExpr, source: &DType) -> bool {
    let (E::Compare(left, _, right), PredicateExpr::Compare { column, value, .. }) =
        (&expr.kind, predicate)
    else {
        return false;
    };
    if source.is_nullable() || left.dtype.as_nonnullable() != right.dtype.as_nonnullable() {
        return false;
    }
    source
        .as_struct_fields_opt()
        .and_then(|fields| fields.field(column.as_str()))
        .is_some_and(|field| {
            field == left.dtype
                && crate::local_primitives::scan_plan::temporal_literal(&field, value).is_some()
        })
}

fn checked_predicate(
    expr: &Expression,
    columns: &BTreeMap<String, Value>,
    source: &DType,
) -> Option<PredicateExpr> {
    let predicate = predicate(expr, columns)?;
    predicate_preserves_typed_semantics(&predicate, source).then_some(predicate)
}

pub(in crate::local_primitives) fn predicate_preserves_typed_semantics(
    predicate: &PredicateExpr,
    source: &DType,
) -> bool {
    // Typed numeric comparison is exact across integer domains and rejects
    // nonfinite floats. Native scan literals instead use the physical field's
    // dtype. Admit only lossless literals and infallible scalar domains.
    let field = |column: &ColumnRef| {
        let dtype = source.as_struct_fields_opt()?.field(column.as_str())?;
        (!source.is_nullable()
            && (matches!(dtype, DType::Bool(_) | DType::Utf8(_))
                || matches!(dtype, DType::Primitive(ptype, _) if ptype.is_signed_int() || ptype.is_unsigned_int())))
        .then_some(dtype)
    };
    let literal = |column: &ColumnRef, value: &StatValue| {
        let Some(dtype) = field(column) else {
            return false;
        };
        if !matches!(
            (&dtype, value),
            (DType::Bool(_), StatValue::Boolean(_))
                | (DType::Utf8(_), StatValue::Utf8(_))
                | (
                    DType::Primitive(_, _),
                    StatValue::Int64(_) | StatValue::UInt64(_)
                )
        ) {
            return false;
        }
        crate::local_primitives::stat_value_to_vortex_literal(
            value,
            &dtype,
            Some(column.as_str()),
            Kind::FilterAndProject,
        )
        .is_ok()
    };
    match predicate {
        PredicateExpr::AlwaysTrue | PredicateExpr::AlwaysFalse => true,
        PredicateExpr::And(children) => children
            .iter()
            .all(|child| predicate_preserves_typed_semantics(child, source)),
        PredicateExpr::Compare { column, value, .. } => literal(column, value),
        // Native IN with a NULL literal admits NULL rows. Typed (x = a OR
        // x = NULL) yields unknown for them, so it must retain its evaluator.
        PredicateExpr::InList { column, values, .. } => {
            values.iter().all(|value| literal(column, value))
        }
        PredicateExpr::IsNull { column } | PredicateExpr::IsNotNull { column } => {
            field(column).is_some()
        }
        PredicateExpr::StringContains { column, .. } => {
            matches!(field(column), Some(DType::Utf8(_)))
        }
    }
}

/// UTF-8 byte order preserves Unicode scalar order. All strings with this
/// prefix form one half-open interval. Advance the last scalar that can
/// grow, dropping any trailing maximal scalars. An empty or all-maximal
/// prefix has no upper bound. The lower comparison still excludes NULL.
fn prefix_predicate(column: ColumnRef, prefix: String) -> PredicateExpr {
    let upper = prefix.char_indices().rev().find_map(|(end, ch)| {
        let next = match ch {
            char::MAX => return None,
            '\u{d7ff}' => '\u{e000}',
            _ => char::from_u32(u32::from(ch) + 1)?,
        };
        let mut value = String::with_capacity(end + next.len_utf8());
        value.push_str(&prefix[..end]);
        value.push(next);
        Some(value)
    });
    let lower = PredicateExpr::Compare {
        column: column.clone(),
        op: ComparisonOp::GtEq,
        value: StatValue::Utf8(prefix),
    };
    match upper {
        Some(value) => PredicateExpr::And(vec![
            lower,
            PredicateExpr::Compare {
                column,
                op: ComparisonOp::Lt,
                value: StatValue::Utf8(value),
            },
        ]),
        None => lower,
    }
}

fn predicate(expr: &Expression, columns: &BTreeMap<String, Value>) -> Option<PredicateExpr> {
    Some(match &expr.kind {
        E::Binary(left, BinaryOp::And, right) => {
            PredicateExpr::And(vec![predicate(left, columns)?, predicate(right, columns)?])
        }
        E::Binary(left, BinaryOp::Or, right) => {
            fn collect_or_eq_inlist(
                expr: &Expression,
                columns: &BTreeMap<String, Value>,
                target_column: &mut Option<ColumnRef>,
                values: &mut Vec<StatValue>,
            ) -> Option<()> {
                if let E::Binary(lhs, BinaryOp::Or, rhs) = &expr.kind {
                    collect_or_eq_inlist(lhs, columns, target_column, values)?;
                    collect_or_eq_inlist(rhs, columns, target_column, values)?;
                    return Some(());
                }
                match predicate(expr, columns)? {
                    PredicateExpr::Compare {
                        column,
                        op: ComparisonOp::Eq,
                        value,
                    } => {
                        match target_column {
                            Some(existing) if existing != &column => return None,
                            Some(_) => {}
                            None => *target_column = Some(column),
                        }
                        values.push(value);
                        Some(())
                    }
                    PredicateExpr::InList {
                        column,
                        values: item_values,
                        negated: false,
                    } => {
                        match target_column {
                            Some(existing) if existing != &column => return None,
                            Some(_) => {}
                            None => *target_column = Some(column),
                        }
                        values.extend(item_values);
                        Some(())
                    }
                    _ => None,
                }
            }

            let mut target_column = None;
            let mut values = Vec::new();
            collect_or_eq_inlist(left, columns, &mut target_column, &mut values)?;
            collect_or_eq_inlist(right, columns, &mut target_column, &mut values)?;
            PredicateExpr::InList {
                column: target_column?,
                values,
                negated: false,
            }
        }
        E::Compare(left, op, right) => PredicateExpr::Compare {
            column: column(left, columns)?,
            op: *op,
            value: stat_literal(right)?,
        },
        E::Unary(UnaryOp::IsNull, expr) => PredicateExpr::IsNull {
            column: column(expr, columns)?,
        },
        E::Unary(UnaryOp::IsNotNull, expr) => PredicateExpr::IsNotNull {
            column: column(expr, columns)?,
        },
        E::Unary(UnaryOp::Not, expr) => {
            let PredicateExpr::StringContains {
                column,
                needle,
                negated,
            } = predicate(expr, columns)?
            else {
                return None;
            };
            PredicateExpr::StringContains {
                column,
                needle,
                negated: !negated,
            }
        }
        E::Function { function, args } => text_predicate(function, args, columns)?,
        _ => return None,
    })
}

fn text_predicate(
    function: &Function,
    args: &[Expression],
    columns: &BTreeMap<String, Value>,
) -> Option<PredicateExpr> {
    let [source, pattern] = args else {
        return None;
    };
    let column = column(source, columns)?;
    let StatValue::Utf8(needle) = stat_literal(pattern)? else {
        return None;
    };
    match function {
        Function::StartsWith => Some(prefix_predicate(column, needle)),
        Function::Contains => Some(PredicateExpr::StringContains {
            column,
            needle,
            negated: false,
        }),
        _ => None,
    }
}

fn having_predicates(expr: &Expression) -> Option<Vec<VortexAggregateHavingExpr>> {
    match &expr.kind {
        E::Binary(left, BinaryOp::And, right) => {
            let mut result = having_predicates(left)?;
            result.extend(having_predicates(right)?);
            Some(result)
        }
        E::Compare(left, op, right) => {
            let E::Column(column) = &left.kind else {
                return None;
            };
            let literal = match stat_literal(right)? {
                StatValue::Int64(value) => value.to_string(),
                StatValue::UInt64(value) => value.to_string(),
                // Keep floating syntax even for integral values. Display can
                // turn a rounded float into a different exact integer literal.
                StatValue::Float64(value) => serde_json::Number::from_f64(value)?.to_string(),
                _ => return None,
            };
            Some(vec![VortexAggregateHavingExpr::new(
                column.as_str(),
                *op,
                literal,
            )])
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::array::{dtype::Nullability, scalar::Scalar};

    fn i64_dtype() -> DType {
        DType::Primitive(PType::I64, Nullability::NonNullable)
    }

    fn col_expr(name: &str) -> Expression {
        Expression::new(i64_dtype(), E::Column(name.to_string()))
    }

    fn lit_i64(value: i64) -> Expression {
        Expression::new(i64_dtype(), E::Literal(Scalar::from(value)))
    }

    fn eq_expr(name: &str, value: i64) -> Expression {
        Expression::new(
            DType::Bool(Nullability::NonNullable),
            E::Compare(
                Box::new(col_expr(name)),
                ComparisonOp::Eq,
                Box::new(lit_i64(value)),
            ),
        )
    }

    fn or_expr(left: Expression, right: Expression) -> Expression {
        Expression::new(
            DType::Bool(Nullability::NonNullable),
            E::Binary(Box::new(left), BinaryOp::Or, Box::new(right)),
        )
    }

    #[test]
    fn typed_scan_temporal_requires_exact_source_and_literal_proofs() {
        use crate::local_primitives::{predicate_to_vortex_expr, scan_plan::temporal_literal};
        use vortex::extension::datetime::{Date, TimeUnit};
        let required = Nullability::NonNullable;
        let date = DType::Extension(Date::new(TimeUnit::Days, required).erased());
        let day = StatValue::Int64(-1);
        let scalar = temporal_literal(&date, &day).unwrap();
        let comparison = |right: Expression| {
            Expression::new(
                DType::Bool(required),
                E::Compare(
                    Box::new(Expression::new(date.clone(), E::Column("alias".into()))),
                    ComparisonOp::Eq,
                    Box::new(right),
                ),
            )
        };
        let typed = comparison(Expression::new(date.clone(), E::Literal(scalar)));
        let aliases = BTreeMap::from([("alias".into(), "day".into())]);
        let source = DType::struct_([("day", date.clone())], required);
        let (bound, facts) = scan_predicate(&typed, &aliases, &source, None).unwrap();
        assert!(!facts);
        assert!(!predicate_preserves_typed_semantics(&bound, &source));
        assert!(predicate_to_vortex_expr(&bound, &source, Kind::FilterAndProject).is_err());
        assert!(scan_predicate(&comparison(lit_i64(-1)), &aliases, &source, None).is_none());
        let null = comparison(Expression::new(
            date.as_nullable(),
            E::Literal(Scalar::null(date.as_nullable())),
        ));
        assert!(scan_predicate(&null, &aliases, &source, None).is_none());
        for other in [
            source.as_nullable(),
            DType::struct_([("day", date.as_nullable())], required),
            DType::struct_([("day", i64_dtype())], required),
            DType::struct_(
                [(
                    "day",
                    DType::Extension(Date::new(TimeUnit::Milliseconds, required).erased()),
                )],
                required,
            ),
        ] {
            assert!(scan_predicate(&typed, &aliases, &other, None).is_none());
        }
        for bad in [
            StatValue::Null,
            StatValue::UInt64(0),
            StatValue::Int64(i64::MAX),
            StatValue::Int64(i64::MIN),
        ] {
            assert!(temporal_literal(&date, &bad).is_none());
        }
    }

    #[test]
    fn predicate_folds_arbitrary_single_column_or_eq_chains_to_in_list() {
        let mut columns = BTreeMap::new();
        columns.insert("id".to_string(), Value::Column("id".to_string()));
        columns.insert("other".to_string(), Value::Column("other".to_string()));

        let two = or_expr(eq_expr("id", 1), eq_expr("id", 2));
        assert_eq!(
            predicate(&two, &columns),
            Some(PredicateExpr::InList {
                column: ColumnRef::new("id").unwrap(),
                values: vec![StatValue::Int64(1), StatValue::Int64(2)],
                negated: false,
            })
        );

        let three = or_expr(
            or_expr(eq_expr("id", 1), eq_expr("id", 2)),
            eq_expr("id", 3),
        );
        assert_eq!(
            predicate(&three, &columns),
            Some(PredicateExpr::InList {
                column: ColumnRef::new("id").unwrap(),
                values: vec![
                    StatValue::Int64(1),
                    StatValue::Int64(2),
                    StatValue::Int64(3)
                ],
                negated: false,
            })
        );

        let four_balanced = or_expr(
            or_expr(eq_expr("id", 10), eq_expr("id", 20)),
            or_expr(eq_expr("id", 30), eq_expr("id", 40)),
        );
        assert_eq!(
            predicate(&four_balanced, &columns),
            Some(PredicateExpr::InList {
                column: ColumnRef::new("id").unwrap(),
                values: vec![
                    StatValue::Int64(10),
                    StatValue::Int64(20),
                    StatValue::Int64(30),
                    StatValue::Int64(40),
                ],
                negated: false,
            })
        );

        let mixed = or_expr(
            or_expr(eq_expr("id", 1), eq_expr("id", 2)),
            eq_expr("other", 3),
        );
        assert_eq!(predicate(&mixed, &columns), None);
    }
}
