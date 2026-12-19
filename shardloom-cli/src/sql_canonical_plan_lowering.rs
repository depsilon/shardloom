//! Canonical AST-bound SQL plan lowering onto the shared native relational engine.
//!
//! Handles relational SQL queries bound by `shardloom_plan::sql_binder` (multiway
//! joins, comma joins, subqueries, AST-bound windows, set operations, CTE
//! materialization, and canonical scalar/aggregate expressions) without external
//! engine fallback.

#[path = "sql_canonical_dependencies.rs"]
mod dependencies;
pub(super) use dependencies::Requirements;
use dependencies::Target;
#[path = "sql_canonical_subquery.rs"]
mod subquery;
#[path = "sql_canonical_window.rs"]
mod window;

use super::super::memory_inputs;
use super::declaration::SourceBindings;
use super::{
    Aggregate, AggregateFunction, ColumnRef, ExprId, Expression, ExpressionKind, Filter, Join,
    JoinColumn, JoinKind, Limit, Lowered, Lowerer, NativeResult, NativeWindowFunction, NullOrder,
    OrderKey, ParsedRelationLeaf, Plan, Project, Set, SetKind, Side, Sort, Subquery, SubqueryKind,
    VortexSimpleAggregateMeasure, Window, WindowExpression, column, join_residual,
    unsupported_sql_error, validate_sql_identifier,
};
use shardloom_core::{BinaryOp, ComparisonOp, ScalarValue, ShardLoomError, UnaryOp};
use shardloom_plan::sql_binder::{
    BoundSqlDeclaration, LogicalAggregateSpec, LogicalCte, LogicalExpr, LogicalJoinType,
    LogicalProjectionItem, LogicalRelation, LogicalSetOp, LogicalSortKey, LogicalWindowSpec,
    expr::parse_core_dtype_label, is_sql_agg_name as is_agg_name,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Metadata summary extracted from an AST-bound canonical plan before execution.
pub(super) struct CanonicalPlanSummary {
    pub(super) metadata_bytes: usize,
    pub(super) sources: BTreeMap<ParsedRelationLeaf, u8>,
    pub(super) input_uses: BTreeMap<usize, usize>,
    pub(super) requirements: dependencies::Requirements,
    pub(super) depth: usize,
}

#[path = "sql_canonical_fields.rs"]
mod fields;
#[path = "sql_canonical_scope.rs"]
mod scope;
use scope::{ScopeColumn, ScopedRelation};

/// Preserve a leaf spelling only when the caller supplied no alias. Physical
/// aggregate and window rewrites are not user-supplied renames.
fn implicit_leaf(item: &LogicalProjectionItem, output: &str) -> Option<String> {
    if let LogicalProjectionItem::Expr { expr, alias: None } = item
        && let LogicalExpr::Column { name, .. } = expr.as_ref()
        && name != output
    {
        Some(name.clone())
    } else {
        None
    }
}

struct ExpandedProjection<'a> {
    expressions: Vec<(String, Expression)>,
    visible: Vec<ScopeColumn>,
    // ORDER BY reuses complete expressions. Match columns by resolved identity.
    computed: Vec<(usize, &'a LogicalExpr)>,
}
type GroupByColumns = (Vec<String>, Vec<(LogicalExpr, String)>);
type AggregateMeasures = (
    Vec<VortexSimpleAggregateMeasure>,
    Vec<(LogicalExpr, String)>,
);

/// Retain the admitted tree and its naming policy. The original text, source
/// list and parameter set have already served their purpose at declaration.
pub(super) struct CanonicalPlan {
    root: LogicalRelation,
    pub(super) sql_bytes: usize,
    pub(super) source_names: bool,
    unnamed_measures: Vec<usize>,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
impl CanonicalPlan {
    /// Lexical names only. Resolving wildcards, names and aliases remains
    /// the responsibility of the ordinary lowering pass after discovery.
    pub(super) fn suggest_projection(&self, required: &mut Option<BTreeSet<String>>) -> Option<()> {
        fn observe(columns: &mut BTreeSet<String>, value: &LogicalExpr) {
            if let LogicalExpr::Column { name, .. } = value {
                columns.insert(name.clone());
            }
            value.for_each_child(|child| observe(columns, child));
        }
        let mut rel = &self.root;
        loop {
            rel = match rel {
                LogicalRelation::Source { .. } => return Some(()),
                LogicalRelation::Subquery { input, .. } => input,
                LogicalRelation::Filter { input, predicate } => {
                    if let Some(names) = required {
                        observe(names, predicate);
                    }
                    input
                }
                LogicalRelation::Project { input, items, .. } => {
                    let mut names = BTreeSet::new();
                    for item in items {
                        let LogicalProjectionItem::Expr { expr, .. } = item else {
                            return None;
                        };
                        observe(&mut names, expr);
                    }
                    *required = Some(names);
                    input
                }
                LogicalRelation::Aggregate {
                    input,
                    group_by,
                    aggregates,
                    ..
                } => {
                    let mut names = BTreeSet::new();
                    for item in group_by {
                        observe(&mut names, item);
                    }
                    for measure in aggregates {
                        for item in measure
                            .args
                            .iter()
                            .chain(&measure.filter)
                            .chain(measure.order_by.iter().map(|key| &key.expr))
                        {
                            observe(&mut names, item);
                        }
                    }
                    *required = Some(names);
                    input
                }
                LogicalRelation::Sort { input, keys } => {
                    if let Some(names) = required {
                        for key in keys {
                            observe(names, &key.expr);
                        }
                    }
                    input
                }
                _ => return None,
            };
        }
    }
}

/// Tests use the same admission decision as native execution.
#[cfg(test)]
pub(super) fn parse_canonical_plan(raw: &str) -> Option<Box<CanonicalPlan>> {
    match super::bind_syntax(raw, None, None).ok()? {
        super::NativeSyntax::Canonical(plan) => Some(plan),
        super::NativeSyntax::Legacy(_) => None,
    }
}

pub(super) fn admit(
    mut bound: BoundSqlDeclaration<'_>,
    syntax: &shardloom_plan::sql_binder::SqlProjectionSyntax,
) -> NativeResult<Option<Box<CanonicalPlan>>> {
    if !rel_supported(&bound.root, &BTreeSet::new())
        || has_unresolved_outer_qualifier(&bound.root, &BTreeSet::new())
    {
        return Ok(None);
    }
    let source_names = !syntax.positional_names && !rel_uses_positional_names(&bound.root);
    let unnamed_measures = if source_names {
        unnamed_measures(&bound.root)
    } else {
        Vec::new()
    };
    if source_names && !syntax.reduction_offsets.is_empty() {
        let mut offsets = syntax.reduction_offsets.iter();
        bind_measure_names(&mut bound.root, bound.normalized_sql, &mut offsets)?;
        if offsets.next().is_some() {
            return Err(missing_aggregate_name());
        }
    }
    Ok(Some(Box::new(CanonicalPlan {
        root: bound.root,
        sql_bytes: bound.normalized_sql.len(),
        source_names,
        unnamed_measures,
    })))
}

/// Bind only the default names that depend on the text of an argument.
/// Follow the binder's SELECT order (FROM before items, body before WITH).
/// No alternate query or expression tree is constructed for naming.
fn bind_measure_names(
    rel: &mut LogicalRelation,
    sql: &str,
    offsets: &mut std::slice::Iter<'_, usize>,
) -> NativeResult<()> {
    match rel {
        LogicalRelation::Project { input, items, .. } => {
            bind_measure_names(input, sql, offsets)?;
            for item in items {
                if let LogicalProjectionItem::Expr { expr, alias } = item
                    && alias.is_none()
                    && expr.needs_aggregate_spelling()
                {
                    let raw = offsets
                        .next()
                        .and_then(|&at| sql.get(at..))
                        .ok_or_else(missing_aggregate_name)?;
                    *alias = Some(
                        super::aggregate_spelling_name(raw)?.ok_or_else(missing_aggregate_name)?,
                    );
                }
            }
        }
        LogicalRelation::Subquery { input, .. }
        | LogicalRelation::Filter { input, .. }
        | LogicalRelation::Aggregate { input, .. }
        | LogicalRelation::Sort { input, .. }
        | LogicalRelation::Limit { input, .. } => bind_measure_names(input, sql, offsets)?,
        LogicalRelation::Join { left, right, .. } => {
            bind_measure_names(left, sql, offsets)?;
            bind_measure_names(right, sql, offsets)?;
        }
        LogicalRelation::WithCte { ctes, body, .. } => {
            bind_measure_names(body, sql, offsets)?;
            for cte in ctes {
                bind_measure_names(&mut cte.query, sql, offsets)?;
            }
        }
        LogicalRelation::Source { .. } => {}
        _ => return Err(missing_aggregate_name()),
    }
    Ok(())
}

fn missing_aggregate_name() -> ShardLoomError {
    unsupported_sql_error(
        "cannot derive aggregate projection name from source text; supply an explicit AS alias",
    )
}

fn rel_uses_positional_names(rel: &LogicalRelation) -> bool {
    match rel {
        LogicalRelation::WithCte {
            ctes,
            recursive: false,
            body,
        } => with_cte_uses_positional_names(ctes, body),
        LogicalRelation::Window { .. } | LogicalRelation::SetOperation { .. } => true,
        LogicalRelation::Subquery { input, .. } | LogicalRelation::Limit { input, .. } => {
            rel_uses_positional_names(input)
        }
        LogicalRelation::Filter { input, predicate } => {
            expr_uses_positional_names(predicate) || rel_uses_positional_names(input)
        }
        LogicalRelation::Project { input, items, .. } => {
            items.iter().any(|item| match item {
                LogicalProjectionItem::EditedWildcard(_) => true,
                LogicalProjectionItem::Expr { expr, .. } => expr_uses_positional_names(expr),
                // Qualified wildcards historically expose leaf labels even through outer SELECTs.
                LogicalProjectionItem::Wildcard { qualifier } => qualifier.is_some(),
            }) || rel_uses_positional_names(input)
        }
        LogicalRelation::Aggregate {
            input,
            group_by,
            aggregates,
            having,
            ..
        } => {
            group_by.iter().any(expr_uses_positional_names)
                || aggregates.iter().any(agg_uses_positional_names)
                || having.as_ref().is_some_and(expr_uses_positional_names)
                || rel_uses_positional_names(input)
        }
        LogicalRelation::Sort { input, keys } => {
            keys.iter().any(|k| {
                extract_ordinal_literal(&k.expr).is_some() || expr_uses_positional_names(&k.expr)
            }) || rel_uses_positional_names(input)
        }
        LogicalRelation::Join {
            left, right, on, ..
        } => {
            matches!(left.as_ref(), LogicalRelation::Join { .. })
                || matches!(right.as_ref(), LogicalRelation::Join { .. })
                || on.as_ref().is_some_and(expr_uses_positional_names)
                || rel_uses_positional_names(left)
                || rel_uses_positional_names(right)
        }
        LogicalRelation::Source { .. }
        | LogicalRelation::Values { .. }
        | LogicalRelation::Unit
        | LogicalRelation::TableFunction { .. }
        | LogicalRelation::WithCte {
            recursive: true, ..
        } => false,
    }
}

#[cfg(test)]
std::thread_local! {
    pub(super) static CTE_REFERENCE_WALKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Count direct uses once per lexical scope. Later definitions may refer to
/// earlier ones, so walk them backwards and remove each name before reading
/// its own definition. Nested scopes still shadow outer names.
fn cte_references(ctes: &[LogicalCte], body: &LogicalRelation) -> Vec<usize> {
    #[cfg(test)]
    CTE_REFERENCE_WALKS.set(CTE_REFERENCE_WALKS.get() + 1);
    let mut counts = BTreeMap::new();
    let shadowed = BTreeSet::new();
    count_rel_cte_refs(body, &shadowed, &mut counts);
    let mut refs = vec![0; ctes.len()];
    for (index, cte) in ctes.iter().enumerate().rev() {
        refs[index] = counts.remove(&cte.name.to_ascii_lowercase()).unwrap_or(0);
        count_rel_cte_refs(&cte.query, &shadowed, &mut counts);
    }
    refs
}

/// A direct field view adds no work to share. Retaining its entire input
/// would hide the independent projections and row intervals of its consumers.
/// Computed definitions still share work, and an explicit choice always wins.
fn cte_retention<'a>(
    ctes: &'a [LogicalCte],
    body: &'a LogicalRelation,
) -> impl Iterator<Item = (&'a LogicalCte, bool)> {
    // A count is needed only for an implicit choice on a computed relation.
    // Share one lexical walk across all such definitions in this scope.
    let mut references = None;
    ctes.iter().enumerate().map(move |(index, cte)| {
        let retain = cte.materialized.unwrap_or_else(|| {
            !is_source_view(&cte.query)
                && references.get_or_insert_with(|| cte_references(ctes, body))[index] >= 2
        });
        (cte, retain)
    })
}

fn is_source_view(rel: &LogicalRelation) -> bool {
    match rel {
        LogicalRelation::Source { .. } | LogicalRelation::TableFunction { .. } => true,
        LogicalRelation::Subquery { input, .. } => is_source_view(input),
        LogicalRelation::Project {
            input,
            items,
            distinct: false,
        } => {
            items.iter().all(|item| match item {
                LogicalProjectionItem::Wildcard { .. } => true,
                LogicalProjectionItem::Expr { expr, .. } => {
                    matches!(expr.as_ref(), LogicalExpr::Column { .. })
                }
                LogicalProjectionItem::EditedWildcard(_) => false,
            }) && is_source_view(input)
        }
        _ => false,
    }
}

fn with_cte_uses_positional_names(ctes: &[LogicalCte], body: &LogicalRelation) -> bool {
    ctes.iter().any(|cte| cte.materialized == Some(true))
        || rel_uses_positional_names(body)
        || ctes.iter().any(|cte| rel_uses_positional_names(&cte.query))
        || cte_references(ctes, body).into_iter().any(|uses| uses >= 2)
}

fn agg_uses_positional_names(spec: &LogicalAggregateSpec) -> bool {
    spec.args.iter().any(expr_uses_positional_names)
        || spec.filter.as_ref().is_some_and(expr_uses_positional_names)
        || spec
            .order_by
            .iter()
            .any(|k| expr_uses_positional_names(&k.expr))
}

fn expr_uses_positional_names(expr: &LogicalExpr) -> bool {
    expr.subquery().is_some()
        || matches!(expr, LogicalExpr::Function { over: Some(_), .. })
        || expr.any_child(expr_uses_positional_names)
}

fn rel_output_qualifiers(rel: &LogicalRelation, out: &mut BTreeSet<String>) {
    match rel {
        LogicalRelation::Source {
            reference,
            quoted_path,
            alias,
        } => {
            if let Some(a) = alias {
                out.insert(a.to_ascii_lowercase());
            } else if !quoted_path {
                out.insert(reference.to_ascii_lowercase());
            }
        }
        LogicalRelation::Subquery { alias: Some(a), .. }
        | LogicalRelation::TableFunction { alias: Some(a), .. } => {
            out.insert(a.to_ascii_lowercase());
        }
        LogicalRelation::Subquery { input, alias: None }
        | LogicalRelation::Filter { input, .. }
        | LogicalRelation::Project { input, .. }
        | LogicalRelation::Aggregate { input, .. }
        | LogicalRelation::Window { input, .. }
        | LogicalRelation::Sort { input, .. }
        | LogicalRelation::Limit { input, .. } => rel_output_qualifiers(input, out),
        LogicalRelation::Join {
            left,
            right,
            join_type,
            ..
        } => {
            rel_output_qualifiers(left, out);
            if !matches!(join_type, LogicalJoinType::Semi | LogicalJoinType::Anti) {
                rel_output_qualifiers(right, out);
            }
        }
        LogicalRelation::WithCte { body, .. } => rel_output_qualifiers(body, out),
        LogicalRelation::SetOperation { .. }
        | LogicalRelation::Values { .. }
        | LogicalRelation::Unit
        | LogicalRelation::TableFunction { .. } => {}
    }
}

fn has_unresolved_outer_qualifier(rel: &LogicalRelation, outer_visible: &BTreeSet<String>) -> bool {
    match rel {
        LogicalRelation::Source { .. } | LogicalRelation::Values { .. } | LogicalRelation::Unit => {
            false
        }
        LogicalRelation::Subquery { input, .. } | LogicalRelation::Limit { input, .. } => {
            has_unresolved_outer_qualifier(input, outer_visible)
        }
        LogicalRelation::Filter { input, predicate } => {
            if has_unresolved_outer_qualifier(input, outer_visible) {
                return true;
            }
            let mut scope = outer_visible.clone();
            rel_output_qualifiers(input, &mut scope);
            expr_has_unresolved_qualifier(predicate, &scope)
        }
        LogicalRelation::Project { input, items, .. } => {
            if has_unresolved_outer_qualifier(input, outer_visible) {
                return true;
            }
            let mut scope = outer_visible.clone();
            rel_output_qualifiers(input, &mut scope);
            items.iter().any(|item| {
                matches!(
                    item,
                    LogicalProjectionItem::Expr { expr, .. }
                        if expr_has_unresolved_qualifier(expr, &scope)
                )
            })
        }
        LogicalRelation::Aggregate {
            input,
            group_by,
            aggregates,
            having,
            ..
        } => agg_has_unresolved_qualifier(
            input,
            group_by,
            aggregates,
            having.as_ref(),
            outer_visible,
        ),
        LogicalRelation::Window { input, windows } => {
            if has_unresolved_outer_qualifier(input, outer_visible) {
                return true;
            }
            let mut scope = outer_visible.clone();
            rel_output_qualifiers(input, &mut scope);
            windows.iter().any(|(_, spec)| {
                spec.partition_by
                    .iter()
                    .any(|p| expr_has_unresolved_qualifier(p, &scope))
                    || spec
                        .order_by
                        .iter()
                        .any(|k| expr_has_unresolved_qualifier(&k.expr, &scope))
            })
        }
        LogicalRelation::Sort { input, keys } => {
            if has_unresolved_outer_qualifier(input, outer_visible) {
                return true;
            }
            let mut scope = outer_visible.clone();
            rel_output_qualifiers(input, &mut scope);
            keys.iter()
                .any(|k| expr_has_unresolved_qualifier(&k.expr, &scope))
        }
        LogicalRelation::Join {
            left, right, on, ..
        } => {
            if has_unresolved_outer_qualifier(left, outer_visible)
                || has_unresolved_outer_qualifier(right, outer_visible)
            {
                return true;
            }
            on.as_ref().is_some_and(|cond| {
                let mut scope = outer_visible.clone();
                rel_output_qualifiers(left, &mut scope);
                rel_output_qualifiers(right, &mut scope);
                expr_has_unresolved_qualifier(cond, &scope)
            })
        }
        LogicalRelation::SetOperation { left, right, .. } => {
            has_unresolved_outer_qualifier(left, outer_visible)
                || has_unresolved_outer_qualifier(right, outer_visible)
        }
        LogicalRelation::WithCte { ctes, body, .. } => {
            ctes.iter()
                .any(|cte| has_unresolved_outer_qualifier(&cte.query, outer_visible))
                || has_unresolved_outer_qualifier(body, outer_visible)
        }
        LogicalRelation::TableFunction { name, .. } => {
            memory_inputs::range_function(name).is_none()
        }
    }
}

fn agg_has_unresolved_qualifier(
    input: &LogicalRelation,
    group_by: &[LogicalExpr],
    aggregates: &[LogicalAggregateSpec],
    having: Option<&LogicalExpr>,
    outer_visible: &BTreeSet<String>,
) -> bool {
    if has_unresolved_outer_qualifier(input, outer_visible) {
        return true;
    }
    let mut scope = outer_visible.clone();
    rel_output_qualifiers(input, &mut scope);
    group_by
        .iter()
        .any(|g| expr_has_unresolved_qualifier(g, &scope))
        || aggregates.iter().any(|spec| {
            spec.args
                .iter()
                .any(|a| expr_has_unresolved_qualifier(a, &scope))
                || spec
                    .filter
                    .as_ref()
                    .is_some_and(|f| expr_has_unresolved_qualifier(f, &scope))
                || spec
                    .order_by
                    .iter()
                    .any(|k| expr_has_unresolved_qualifier(&k.expr, &scope))
        })
        || having
            .as_ref()
            .is_some_and(|h| expr_has_unresolved_qualifier(h, &scope))
}

fn expr_has_unresolved_qualifier(expr: &LogicalExpr, scope: &BTreeSet<String>) -> bool {
    if let LogicalExpr::Column {
        qualifier: Some(q), ..
    } = expr
    {
        return !scope.contains(&q.to_ascii_lowercase());
    }
    expr.any_child(|child| expr_has_unresolved_qualifier(child, scope))
        || expr
            .subquery()
            .is_some_and(|query| has_unresolved_outer_qualifier(query, scope))
}

fn rel_supported(rel: &LogicalRelation, forbidden_sources: &BTreeSet<String>) -> bool {
    match rel {
        LogicalRelation::Source {
            reference,
            quoted_path,
            ..
        } => *quoted_path || !forbidden_sources.contains(&reference.to_ascii_lowercase()),
        LogicalRelation::Subquery { input, .. } => rel_supported(input, forbidden_sources),
        LogicalRelation::Filter { input, predicate } => {
            rel_supported(input, forbidden_sources)
                && (fields::RowTest::parse(predicate).is_some()
                    || expr_supported_with_sources(predicate, forbidden_sources))
        }
        LogicalRelation::Project { input, items, .. } => {
            rel_supported(input, forbidden_sources)
                && (fields::FieldMap::parse(items).is_some()
                    || items.iter().all(|item| match item {
                        LogicalProjectionItem::Wildcard { .. }
                        | LogicalProjectionItem::EditedWildcard(_) => true,
                        LogicalProjectionItem::Expr { expr, .. } => {
                            expr_supported_with_sources(expr, forbidden_sources)
                        }
                    }))
        }
        LogicalRelation::Aggregate {
            input,
            group_by,
            grouping_sets,
            aggregates,
            having,
        } => aggregate_supported(
            input,
            group_by,
            grouping_sets.is_some(),
            aggregates,
            having.as_ref(),
            forbidden_sources,
        ),
        LogicalRelation::Window { input, windows } => {
            rel_supported(input, forbidden_sources)
                && windows
                    .iter()
                    .all(|(_, spec)| window_spec_supported(spec, forbidden_sources))
        }
        LogicalRelation::Join {
            left,
            right,
            join_type,
            on,
            match_condition,
            tolerance,
        } => {
            match_condition.is_none()
                && tolerance.is_none()
                && join_supported(left, right, *join_type, on.as_ref(), forbidden_sources)
        }
        LogicalRelation::SetOperation {
            left,
            right,
            op,
            distinct,
        } => {
            (*distinct || matches!(op, LogicalSetOp::Union))
                && rel_supported(left, forbidden_sources)
                && rel_supported(right, forbidden_sources)
        }
        LogicalRelation::Sort { input, keys } => {
            rel_supported(input, forbidden_sources)
                && keys
                    .iter()
                    .all(|k| expr_supported_with_sources(&k.expr, forbidden_sources))
        }
        LogicalRelation::Limit {
            input,
            limit,
            offset,
        } => {
            rel_supported(input, forbidden_sources)
                && limit
                    .as_ref()
                    .is_none_or(|expr| expr_supported_with_sources(expr, forbidden_sources))
                && offset
                    .as_ref()
                    .is_none_or(|expr| expr_supported_with_sources(expr, forbidden_sources))
        }
        LogicalRelation::WithCte {
            ctes,
            recursive: false,
            body,
        } => with_cte_supported(ctes, body, forbidden_sources),
        LogicalRelation::TableFunction { name, .. } => {
            memory_inputs::range_function(name).is_some()
        }
        LogicalRelation::Values { .. }
        | LogicalRelation::Unit
        | LogicalRelation::WithCte {
            recursive: true, ..
        } => false,
    }
}

fn aggregate_supported(
    input: &LogicalRelation,
    group_by: &[LogicalExpr],
    has_grouping_sets: bool,
    aggregates: &[LogicalAggregateSpec],
    having: Option<&LogicalExpr>,
    forbidden_sources: &BTreeSet<String>,
) -> bool {
    !has_grouping_sets
        && rel_supported(input, forbidden_sources)
        && group_by
            .iter()
            .all(|expr| expr_supported_with_sources(expr, forbidden_sources))
        && aggregates
            .iter()
            .all(|spec| agg_spec_supported(spec, forbidden_sources))
        && having
            .as_ref()
            .is_none_or(|expr| expr_supported_with_sources(expr, forbidden_sources))
}

fn join_supported(
    left: &LogicalRelation,
    right: &LogicalRelation,
    join_type: LogicalJoinType,
    on: Option<&LogicalExpr>,
    forbidden_sources: &BTreeSet<String>,
) -> bool {
    matches!(
        join_type,
        LogicalJoinType::Inner
            | LogicalJoinType::LeftOuter
            | LogicalJoinType::RightOuter
            | LogicalJoinType::FullOuter
            | LogicalJoinType::Cross
            | LogicalJoinType::Semi
            | LogicalJoinType::Anti
    ) && rel_supported(left, forbidden_sources)
        && rel_supported(right, forbidden_sources)
        && on.as_ref().is_none_or(|expr| {
            !expr_contains_complex_constructor(expr)
                && expr_supported_with_sources(expr, forbidden_sources)
        })
}

fn with_cte_supported(
    ctes: &[LogicalCte],
    body: &LogicalRelation,
    forbidden_sources: &BTreeSet<String>,
) -> bool {
    let mut remaining = BTreeSet::new();
    for cte in ctes {
        if !remaining.insert(cte.name.to_ascii_lowercase()) {
            return false;
        }
    }
    let mut inner_forbidden: BTreeSet<String> =
        forbidden_sources.difference(&remaining).cloned().collect();
    inner_forbidden.extend(remaining.iter().cloned());
    for cte in ctes {
        if !rel_supported(&cte.query, &inner_forbidden) {
            return false;
        }
        inner_forbidden.remove(&cte.name.to_ascii_lowercase());
    }
    rel_supported(body, &inner_forbidden)
}

fn window_spec_supported(spec: &LogicalWindowSpec, forbidden_sources: &BTreeSet<String>) -> bool {
    spec.partition_by
        .iter()
        .all(|expr| expr_supported_with_sources(expr, forbidden_sources))
        && spec
            .order_by
            .iter()
            .all(|k| expr_supported_with_sources(&k.expr, forbidden_sources))
        && spec
            .frame
            .as_ref()
            .is_none_or(|frame| window::convert_window_frame(frame).is_ok())
}

pub(super) fn extract_quantile_level_literal(
    expr: &LogicalExpr,
) -> NativeResult<shardloom_vortex::query_primitive::VortexQuantileLevel> {
    let level = match expr {
        LogicalExpr::Literal(ScalarValue::Float64(value)) => *value,
        LogicalExpr::Literal(ScalarValue::Int64(0) | ScalarValue::UInt64(0)) => 0.0,
        LogicalExpr::Literal(ScalarValue::Int64(1) | ScalarValue::UInt64(1)) => 1.0,
        _ => {
            return Err(unsupported_sql_error(
                "quantile level must be a finite numeric literal between 0 and 1 inclusive",
            ));
        }
    };
    shardloom_vortex::query_primitive::VortexQuantileLevel::new(level)
        .map_err(|err| unsupported_sql_error(&err.to_string()))
}

fn reduction_kind(name: &str, distinct: bool) -> Option<(AggregateFunction, bool)> {
    if name.eq_ignore_ascii_case("count_distinct") {
        Some((AggregateFunction::Count, true))
    } else if name.eq_ignore_ascii_case("group_concat") {
        Some((AggregateFunction::StringAgg, distinct))
    } else {
        AggregateFunction::parse(name).map(|function| (function, distinct))
    }
}

fn agg_call_admitted(name: &str, args: &[LogicalExpr], distinct: bool) -> bool {
    let Some((agg_fn, effective_distinct)) = reduction_kind(name, distinct) else {
        return false;
    };
    if agg_fn.native_name(effective_distinct).is_err() {
        return false;
    }
    let has_wildcard = args
        .iter()
        .any(|arg| matches!(arg, LogicalExpr::Wildcard { .. }));
    if has_wildcard && (effective_distinct || !matches!(agg_fn, AggregateFunction::Count)) {
        return false;
    }
    let expected = 1 + usize::from(
        agg_fn.requires_secondary()
            || agg_fn.requires_quantile_level()
            || agg_fn.requires_separator(),
    );
    if args.len() != expected {
        return false;
    }
    if agg_fn.requires_quantile_level() {
        return args
            .get(1)
            .is_some_and(|arg| extract_quantile_level_literal(arg).is_ok());
    }
    if agg_fn.requires_separator() {
        return matches!(
            args.get(1),
            Some(LogicalExpr::Literal(ScalarValue::Utf8(_)))
        );
    }
    true
}

fn agg_spec_supported(spec: &LogicalAggregateSpec, forbidden_sources: &BTreeSet<String>) -> bool {
    agg_call_admitted(&spec.name, &spec.args, spec.distinct)
        && spec
            .args
            .iter()
            .all(|expr| expr_supported_with_sources(expr, forbidden_sources))
        && spec
            .filter
            .as_ref()
            .is_none_or(|expr| expr_supported_with_sources(expr, forbidden_sources))
        && spec
            .order_by
            .iter()
            .all(|k| expr_supported_with_sources(&k.expr, forbidden_sources))
}

fn expr_contains_complex_constructor(expr: &LogicalExpr) -> bool {
    match expr {
        LogicalExpr::Array(_) | LogicalExpr::Tuple(_) => true,
        LogicalExpr::Unary { expr, .. } | LogicalExpr::Cast { expr, .. } => {
            expr_contains_complex_constructor(expr)
        }
        LogicalExpr::Binary { left, right, .. }
        | LogicalExpr::Compare { left, right, .. }
        | LogicalExpr::IsDistinctFrom { left, right, .. }
        | LogicalExpr::Like {
            expr: left,
            pattern: right,
            ..
        } => expr_contains_complex_constructor(left) || expr_contains_complex_constructor(right),
        LogicalExpr::Between {
            expr, low, high, ..
        } => {
            expr_contains_complex_constructor(expr)
                || expr_contains_complex_constructor(low)
                || expr_contains_complex_constructor(high)
        }
        LogicalExpr::InList { expr, list, .. } => {
            expr_contains_complex_constructor(expr)
                || list.iter().any(expr_contains_complex_constructor)
        }
        _ => false,
    }
}

fn in_subquery_projection_admitted(subquery: &LogicalRelation) -> bool {
    let mut cur = subquery;
    loop {
        match cur {
            LogicalRelation::Subquery { input, .. }
            | LogicalRelation::Sort { input, .. }
            | LogicalRelation::Limit { input, .. } => cur = input,
            LogicalRelation::WithCte { body, .. } => cur = body,
            LogicalRelation::Project { items, .. } => {
                if items.len() != 1 {
                    return false;
                }
                return match &items[0] {
                    LogicalProjectionItem::Wildcard { .. }
                    | LogicalProjectionItem::EditedWildcard(_) => false,
                    LogicalProjectionItem::Expr { expr, .. } => {
                        !matches!(expr.as_ref(), LogicalExpr::Array(_) | LogicalExpr::Tuple(_))
                    }
                };
            }
            _ => return true,
        }
    }
}

fn canonical_scalar_fn_admitted(name: &str) -> bool {
    let lower_name = name.to_ascii_lowercase();
    let mapped = match lower_name.as_str() {
        "substring" | "substr" => "substr",
        "char_length" | "character_length" => "length",
        "lcase" => "lower",
        "ucase" => "upper",
        other => other,
    };
    shardloom_core::expression::builtins::scalar(mapped).is_some()
}

pub(super) fn expr_supported_with_sources(
    expr: &LogicalExpr,
    forbidden_sources: &BTreeSet<String>,
) -> bool {
    match expr {
        LogicalExpr::Literal(_)
        | LogicalExpr::Column { .. }
        | LogicalExpr::Parameter(_)
        | LogicalExpr::Wildcard { .. } => true,
        LogicalExpr::Unary { expr, .. } => expr_supported_with_sources(expr, forbidden_sources),
        LogicalExpr::Cast {
            expr, target_dtype, ..
        } => {
            parse_core_dtype_label(target_dtype).is_ok()
                && expr_supported_with_sources(expr, forbidden_sources)
        }
        LogicalExpr::Binary { left, right, .. }
        | LogicalExpr::Compare { left, right, .. }
        | LogicalExpr::IsDistinctFrom { left, right, .. } => {
            expr_supported_with_sources(left, forbidden_sources)
                && expr_supported_with_sources(right, forbidden_sources)
        }
        LogicalExpr::Like {
            expr,
            pattern,
            case_insensitive,
            ..
        } => {
            !*case_insensitive
                && expr_supported_with_sources(expr, forbidden_sources)
                && expr_supported_with_sources(pattern, forbidden_sources)
        }
        LogicalExpr::Between {
            expr, low, high, ..
        } => {
            expr_supported_with_sources(expr, forbidden_sources)
                && expr_supported_with_sources(low, forbidden_sources)
                && expr_supported_with_sources(high, forbidden_sources)
        }
        LogicalExpr::InList { expr, list, .. } => {
            expr_supported_with_sources(expr, forbidden_sources)
                && list
                    .iter()
                    .all(|item| expr_supported_with_sources(item, forbidden_sources))
        }
        LogicalExpr::InSubquery { expr, subquery, .. } => {
            !matches!(expr.as_ref(), LogicalExpr::Tuple(_))
                && in_subquery_projection_admitted(subquery)
                && expr_supported_with_sources(expr, forbidden_sources)
                && rel_supported(subquery, forbidden_sources)
        }
        LogicalExpr::Exists { subquery, .. } | LogicalExpr::ScalarSubquery(subquery) => {
            rel_supported(subquery, forbidden_sources)
        }
        LogicalExpr::Case {
            operand,
            when_then,
            else_expr,
        } => case_expr_supported(
            operand.as_deref(),
            when_then,
            else_expr.as_deref(),
            forbidden_sources,
        ),
        LogicalExpr::Function {
            name,
            args,
            distinct,
            filter,
            order_by,
            over: Some(spec),
        } => window::window_call_admitted(
            name,
            args,
            *distinct,
            filter.as_deref(),
            order_by,
            spec,
            forbidden_sources,
        ),
        LogicalExpr::Function {
            name,
            args,
            distinct,
            filter,
            order_by,
            over: None,
        } => function_expr_supported(
            name,
            args,
            *distinct,
            filter.as_deref(),
            order_by,
            forbidden_sources,
        ),
        LogicalExpr::Array(items) => items
            .iter()
            .all(|item| expr_supported_with_sources(item, forbidden_sources)),
        LogicalExpr::Interval { .. } | LogicalExpr::Tuple(_) => false,
    }
}

fn case_expr_supported(
    operand: Option<&LogicalExpr>,
    when_then: &[(LogicalExpr, LogicalExpr)],
    else_expr: Option<&LogicalExpr>,
    forbidden_sources: &BTreeSet<String>,
) -> bool {
    operand.is_none_or(|op| expr_supported_with_sources(op, forbidden_sources))
        && when_then.iter().all(|(w, t)| {
            expr_supported_with_sources(w, forbidden_sources)
                && expr_supported_with_sources(t, forbidden_sources)
        })
        && else_expr.is_none_or(|el| expr_supported_with_sources(el, forbidden_sources))
}

fn function_expr_supported(
    name: &str,
    args: &[LogicalExpr],
    distinct: bool,
    filter: Option<&LogicalExpr>,
    order_by: &[LogicalSortKey],
    forbidden_sources: &BTreeSet<String>,
) -> bool {
    let admitted = if is_agg_name(name) {
        agg_call_admitted(name, args, distinct)
    } else {
        !distinct && filter.is_none() && order_by.is_empty() && canonical_scalar_fn_admitted(name)
    };
    admitted
        && args
            .iter()
            .all(|arg| expr_supported_with_sources(arg, forbidden_sources))
        && filter.is_none_or(|f| expr_supported_with_sources(f, forbidden_sources))
        && order_by
            .iter()
            .all(|k| expr_supported_with_sources(&k.expr, forbidden_sources))
}

/// Inspects source declarations, bound input usage, nesting depth, and metadata size.
pub(super) fn inspect_canonical_plan(
    bound: &CanonicalPlan,
    bindings: &mut SourceBindings,
) -> NativeResult<CanonicalPlanSummary> {
    let mut state = InspectState {
        bindings,
        dependencies: dependencies::Graph::default(),
        scalar: false,
        max_depth: 0,
    };
    let ctes = BTreeMap::new();
    inspect_relation(&bound.root, &ctes, 0, &mut state)?;
    if state.max_depth > 24 {
        return Err(unsupported_sql_error(
            "recursive SQL lowering exceeds 24 levels",
        ));
    }
    let metadata_bytes = bound
        .sql_bytes
        .checked_mul(1024)
        .and_then(|bytes| bytes.checked_add(65_536))
        .ok_or_else(|| unsupported_sql_error("SQL declaration metadata size overflow"))?;
    let dependencies = state.dependencies.finish()?;
    Ok(CanonicalPlanSummary {
        metadata_bytes,
        sources: dependencies.sources,
        input_uses: dependencies.input_uses,
        requirements: dependencies.requirements,
        depth: state.max_depth,
    })
}

struct InspectState<'a> {
    bindings: &'a mut SourceBindings,
    dependencies: dependencies::Graph,
    scalar: bool,
    max_depth: usize,
}

fn inspect_relation(
    rel: &LogicalRelation,
    ctes: &BTreeMap<String, usize>,
    depth: usize,
    state: &mut InspectState<'_>,
) -> NativeResult<()> {
    state.max_depth = state.max_depth.max(depth);
    match rel {
        LogicalRelation::Source {
            reference,
            quoted_path,
            ..
        } => {
            let target = Target::resolve(reference, *quoted_path, ctes, &state.bindings.names)?;
            state.dependencies.reference(target, state.scalar);
            Ok(())
        }
        LogicalRelation::TableFunction { name, args, .. } => {
            let series = memory_inputs::bound_range(name, args)?;
            let leaf = state.bindings.declare_series(series)?;
            state
                .dependencies
                .reference(Target::Leaf(leaf), state.scalar);
            Ok(())
        }
        LogicalRelation::Subquery { input, .. } => inspect_relation(input, ctes, depth + 1, state),
        LogicalRelation::Filter { input, predicate } => {
            inspect_relation(input, ctes, depth, state)?;
            subquery::inspect_expr_sources(predicate, ctes, depth, state)
        }
        LogicalRelation::Project { input, items, .. } => {
            inspect_relation(input, ctes, depth, state)?;
            for item in items {
                if let LogicalProjectionItem::Expr { expr, .. } = item {
                    subquery::inspect_expr_sources(expr, ctes, depth, state)?;
                }
            }
            Ok(())
        }
        LogicalRelation::Aggregate {
            input,
            group_by,
            aggregates,
            having,
            ..
        } => inspect_aggregate_sources(
            input,
            group_by,
            aggregates,
            having.as_ref(),
            ctes,
            depth,
            state,
        ),
        LogicalRelation::Window { input, windows } => {
            inspect_relation(input, ctes, depth, state)?;
            for (_, spec) in windows {
                for p in &spec.partition_by {
                    subquery::inspect_expr_sources(p, ctes, depth, state)?;
                }
                for k in &spec.order_by {
                    subquery::inspect_expr_sources(&k.expr, ctes, depth, state)?;
                }
            }
            Ok(())
        }
        LogicalRelation::Sort { input, keys } => {
            inspect_relation(input, ctes, depth, state)?;
            for k in keys {
                subquery::inspect_expr_sources(&k.expr, ctes, depth, state)?;
            }
            Ok(())
        }
        LogicalRelation::Limit { input, .. } => inspect_relation(input, ctes, depth, state),
        LogicalRelation::Join {
            left, right, on, ..
        } => {
            inspect_relation(left, ctes, depth, state)?;
            inspect_relation(right, ctes, depth, state)?;
            if let Some(cond) = on {
                subquery::inspect_expr_sources(cond, ctes, depth, state)?;
            }
            Ok(())
        }
        LogicalRelation::SetOperation { left, right, .. } => {
            inspect_relation(left, ctes, depth + 1, state)?;
            inspect_relation(right, ctes, depth + 1, state)
        }
        LogicalRelation::WithCte {
            ctes: defs, body, ..
        } => {
            let mut inner_ctes = ctes.clone();
            for (cte, retain) in cte_retention(defs, body) {
                let parent = state.dependencies.begin();
                inspect_relation(&cte.query, &inner_ctes, depth + 1, state)?;
                let index = state.dependencies.define(parent, retain);
                inner_ctes.insert(cte.name.to_ascii_lowercase(), index);
            }
            inspect_relation(body, &inner_ctes, depth, state)
        }
        _ => Err(unsupported_sql_error(
            "relation node is not admitted in canonical native lowering",
        )),
    }
}

fn inspect_aggregate_sources(
    input: &LogicalRelation,
    group_by: &[LogicalExpr],
    aggregates: &[LogicalAggregateSpec],
    having: Option<&LogicalExpr>,
    ctes: &BTreeMap<String, usize>,
    depth: usize,
    state: &mut InspectState<'_>,
) -> NativeResult<()> {
    inspect_relation(input, ctes, depth, state)?;
    for g in group_by {
        subquery::inspect_expr_sources(g, ctes, depth, state)?;
    }
    for agg in aggregates {
        for a in &agg.args {
            subquery::inspect_expr_sources(a, ctes, depth, state)?;
        }
        if let Some(f) = &agg.filter {
            subquery::inspect_expr_sources(f, ctes, depth, state)?;
        }
        for k in &agg.order_by {
            subquery::inspect_expr_sources(&k.expr, ctes, depth, state)?;
        }
    }
    if let Some(h) = having {
        subquery::inspect_expr_sources(h, ctes, depth, state)?;
    }
    Ok(())
}

fn make_relation_leaf(reference: &str, quoted_path: bool) -> NativeResult<ParsedRelationLeaf> {
    if reference.trim_start().starts_with(':') {
        return Err(unsupported_sql_error(
            "scalar parameters cannot name a relation; use an explicit relation binding",
        ));
    }
    Ok(ParsedRelationLeaf {
        reference: reference.to_owned(),
        declared_identifier: !quoted_path && validate_sql_identifier(reference).is_ok(),
        memory_input: None,
    })
}

/// Only the outer, directly selected unnamed measures can receive a file
/// provider's historical names. Capture their slots before assigning any
/// expression-derived defaults. An explicit alias is never replaceable.
fn unnamed_measures(mut rel: &LogicalRelation) -> Vec<usize> {
    while let LogicalRelation::Limit { input, .. } | LogicalRelation::Sort { input, .. } = rel {
        rel = input;
    }
    let LogicalRelation::Project { items, input, .. } = rel else {
        return Vec::new();
    };
    if !matches!(input.as_ref(), LogicalRelation::Aggregate { .. }) {
        return Vec::new();
    }
    items.iter().enumerate().filter_map(|(i, item)| match item {
        LogicalProjectionItem::Expr { expr, alias: None }
            if matches!(expr.as_ref(), LogicalExpr::Function { name, over: None, .. } if is_agg_name(name)) => Some(i),
        _ => None,
    }).collect()
}

pub(super) fn has_unnamed_aggregate(bound: &CanonicalPlan) -> bool {
    !bound.unnamed_measures.is_empty()
}

/// Lowers an admitted SQL plan into the native `Lowered` relational plan.
pub(super) fn lower_bound_sql_plan(
    bound: &CanonicalPlan,
    bindings: &SourceBindings,
    file_names: Vec<(usize, String)>,
    lowerer: &mut Lowerer<'_, '_>,
) -> NativeResult<Lowered> {
    if file_names
        .iter()
        .any(|(slot, _)| bound.unnamed_measures.binary_search(slot).is_err())
    {
        return Err(unsupported_sql_error(
            "file measure name does not match an unnamed projection",
        ));
    }
    let mut ctx = CanonicalLowering {
        lowerer,
        bindings,
        ctes: BTreeMap::new(),
        source_names: bound.source_names,
        file_names,
        serial: 0,
    };
    let scoped = ctx.lower_relation(&bound.root)?;
    let mut result = scoped.into_lowered();
    result.plan = result.plan.compact_streaming();
    Ok(result)
}

struct CanonicalLowering<'a, 'b, 'session> {
    lowerer: &'a mut Lowerer<'b, 'session>,
    bindings: &'a SourceBindings,
    ctes: BTreeMap<String, ScopedRelation>,
    source_names: bool,
    file_names: Vec<(usize, String)>,
    serial: usize,
}

impl CanonicalLowering<'_, '_, '_> {
    /// Name the original expression before aggregate/window rewrites introduce
    /// private columns. A user alias always takes precedence.
    fn projection_name(&self, idx: usize, expr: &LogicalExpr, alias: Option<&str>) -> String {
        if let Some(alias) = alias {
            return alias.to_owned();
        }
        if self.source_names {
            match expr {
                LogicalExpr::Column {
                    qualifier: Some(q),
                    name,
                } if !name.contains('.') => return format!("{q}.{name}"),
                LogicalExpr::Literal(value) => {
                    if let Some(name) = super::literal_projection_name(value) {
                        return name;
                    }
                }
                LogicalExpr::Unary {
                    op: UnaryOp::Negate,
                    expr,
                } => {
                    if let LogicalExpr::Literal(ScalarValue::Int64(n)) = expr.as_ref()
                        && let Some(n) = n.checked_neg()
                        && let Some(name) = super::literal_projection_name(&ScalarValue::Int64(n))
                    {
                        return name;
                    }
                }
                LogicalExpr::Binary { left, op, right }
                    if let LogicalExpr::Column { qualifier, name } = left.as_ref()
                        && let LogicalExpr::Literal(ScalarValue::Int64(n)) = right.as_ref() =>
                {
                    let offset = match op {
                        BinaryOp::Add => Some(*n),
                        BinaryOp::Subtract => n.checked_neg(),
                        _ => None,
                    };
                    if let Some(offset) = offset {
                        let column = qualifier.as_ref().map(|q| format!("{q}.{name}"));
                        return super::additive_projection_name(
                            column.as_deref().unwrap_or(name),
                            offset,
                        );
                    }
                }
                LogicalExpr::Function {
                    name,
                    args,
                    distinct,
                    over: None,
                    filter: None,
                    order_by,
                } if order_by.is_empty() => {
                    if let Some(function) = AggregateFunction::parse(name) {
                        match args.as_slice() {
                            [LogicalExpr::Wildcard { qualifier: None }] => {
                                return super::simple_aggregate_name(function, None, *distinct);
                            }
                            [LogicalExpr::Column { qualifier, name }] => {
                                let column = qualifier.as_ref().map(|q| format!("{q}.{name}"));
                                return super::simple_aggregate_name(
                                    function,
                                    Some(column.as_deref().unwrap_or(name)),
                                    *distinct,
                                );
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        match expr {
            LogicalExpr::Column { name, .. } => name.clone(),
            _ if self.source_names => format!("expression_{}", idx + 1),
            _ => format!("col_{idx}"),
        }
    }

    fn next_id(&mut self, prefix: &str) -> NativeResult<ExprId> {
        let id = format!("{prefix}.{}", self.serial);
        self.serial += 1;
        ExprId::new(id)
    }

    fn lower_relation(&mut self, rel: &LogicalRelation) -> NativeResult<ScopedRelation> {
        self.lowerer.cancellation.check()?;
        match rel {
            LogicalRelation::WithCte {
                ctes,
                recursive: false,
                body,
            } => self.lower_with_cte(ctes, body),
            LogicalRelation::Source {
                reference,
                quoted_path,
                alias,
            } => self.lower_source(reference, *quoted_path, alias.as_deref()),
            LogicalRelation::TableFunction { name, args, alias } => {
                let leaf = self
                    .bindings
                    .series(memory_inputs::bound_range(name, args)?)?;
                self.lower_leaf(leaf, alias.as_deref())
            }
            LogicalRelation::Subquery { input, alias } => {
                let lowered = self.lower_relation(input)?;
                Ok(lowered.with_qualifier(alias.as_deref()))
            }
            LogicalRelation::Filter { input, predicate } => {
                subquery::lower_filter_with_subqueries(self, input, predicate)
            }
            LogicalRelation::Join {
                left,
                right,
                join_type,
                on,
                ..
            } => self.lower_join(left, right, *join_type, on.as_ref()),
            LogicalRelation::Window { input, windows } => self.lower_bare_window(input, windows),
            LogicalRelation::SetOperation {
                left,
                right,
                op,
                distinct,
            } => self.lower_set_operation(left, right, *op, *distinct),
            LogicalRelation::Project {
                input,
                items,
                distinct,
            } => self.lower_project(input, items, *distinct, None),
            LogicalRelation::Aggregate {
                input,
                group_by,
                aggregates,
                having,
                ..
            } => self.lower_aggregate_only(input, group_by, aggregates, having.as_ref()),
            LogicalRelation::Sort { input, keys } => self.lower_sort(input, keys),
            LogicalRelation::Limit {
                input,
                limit,
                offset,
            } => self.lower_limit(input, limit.as_ref(), offset.as_ref()),
            _ => Err(unsupported_sql_error(
                "relation node is not admitted in canonical native lowering",
            )),
        }
    }

    fn lower_set_operation(
        &mut self,
        left: &LogicalRelation,
        right: &LogicalRelation,
        op: LogicalSetOp,
        distinct: bool,
    ) -> NativeResult<ScopedRelation> {
        let mut left_rel = self.lower_relation(left)?;
        let right_rel = self.lower_relation(right)?;
        if left_rel.entries.len() != right_rel.entries.len() {
            return Err(unsupported_sql_error(&format!(
                "set operation expects matching branch widths, found {} and {}",
                left_rel.entries.len(),
                right_rel.entries.len()
            )));
        }
        let kind = match (op, distinct) {
            (LogicalSetOp::Union, false) => SetKind::UnionAll,
            (LogicalSetOp::Union, true) => SetKind::UnionDistinct,
            (LogicalSetOp::Intersect, true) => SetKind::Intersect,
            (LogicalSetOp::Except, true) => SetKind::Except,
            (LogicalSetOp::Intersect | LogicalSetOp::Except, false) => {
                return Err(unsupported_sql_error(
                    "bag INTERSECT ALL / EXCEPT ALL are not admitted natively",
                ));
            }
        };
        if left_rel
            .entries
            .iter()
            .any(|entry| entry.internal != entry.output)
        {
            let norm = left_rel
                .entries
                .iter()
                .map(|entry| Ok((entry.output.clone(), column(&entry.internal)?)))
                .collect::<NativeResult<Vec<_>>>()?;
            left_rel.plan = Plan::Project(Box::new(Project {
                input: left_rel.plan,
                expressions: norm,
            }));
        }
        let entries = left_rel
            .entries
            .into_iter()
            .map(|entry| ScopeColumn {
                internal: entry.output.clone(),
                qualifier: None,
                output: entry.output,
                implicit_name: entry.implicit_name,
            })
            .collect();
        Ok(ScopedRelation {
            plan: Plan::Set(Box::new(Set {
                left: left_rel.plan,
                right: right_rel.plan,
                kind,
            })),
            entries,
        })
    }

    fn lower_with_cte(
        &mut self,
        ctes: &[LogicalCte],
        body: &LogicalRelation,
    ) -> NativeResult<ScopedRelation> {
        let saved = self.ctes.clone();
        for (cte, retain) in cte_retention(ctes, body) {
            let mut cte_rel = self.lower_relation(&cte.query)?;
            if !cte.columns.is_empty() {
                if cte.columns.len() != cte_rel.entries.len() {
                    self.ctes = saved;
                    return Err(unsupported_sql_error(&format!(
                        "CTE {:?} column list has {} names for {} output columns",
                        cte.name,
                        cte.columns.len(),
                        cte_rel.entries.len()
                    )));
                }
                let mut expressions = Vec::with_capacity(cte.columns.len());
                let mut renamed = Vec::with_capacity(cte.columns.len());
                for (entry, alias) in cte_rel.entries.iter().zip(&cte.columns) {
                    expressions.push((alias.clone(), column(&entry.internal)?));
                    renamed.push(ScopeColumn::named(alias));
                }
                cte_rel = ScopedRelation {
                    plan: Plan::Project(Box::new(Project {
                        input: cte_rel.plan,
                        expressions,
                    })),
                    entries: renamed,
                };
            }
            let cte_key = cte.name.to_ascii_lowercase();
            if retain {
                cte_rel.plan = Plan::Materialized(Arc::new(cte_rel.plan));
            }
            self.ctes.insert(cte_key, cte_rel);
        }
        let result = self.lower_relation(body);
        self.ctes = saved;
        result
    }

    fn lower_source(
        &mut self,
        reference: &str,
        quoted_path: bool,
        alias: Option<&str>,
    ) -> NativeResult<ScopedRelation> {
        let qualifier = alias.or_else(|| (!quoted_path).then_some(reference));
        match Target::resolve(reference, quoted_path, &self.ctes, &self.bindings.names)? {
            Target::Definition(cte) => Ok(cte.with_qualifier(qualifier)),
            Target::Input(index) => {
                let lowered = self.lowerer.bound_input(index)?;
                Ok(ScopedRelation::from_lowered(lowered, qualifier))
            }
            Target::Leaf(leaf) => self.lower_leaf(&leaf, qualifier),
        }
    }

    fn lower_leaf(
        &mut self,
        leaf: &ParsedRelationLeaf,
        qualifier: Option<&str>,
    ) -> NativeResult<ScopedRelation> {
        let lowered = self.lowerer.scan(leaf)?;
        Ok(ScopedRelation::from_lowered(lowered, qualifier))
    }

    fn lower_join(
        &mut self,
        left: &LogicalRelation,
        right: &LogicalRelation,
        join_type: LogicalJoinType,
        on: Option<&LogicalExpr>,
    ) -> NativeResult<ScopedRelation> {
        let left_rel = self.lower_relation(left)?;
        let right_rel = self.lower_relation(right)?;
        let kind = match join_type {
            LogicalJoinType::Inner => JoinKind::Inner,
            LogicalJoinType::LeftOuter => JoinKind::Left,
            LogicalJoinType::RightOuter => JoinKind::Right,
            LogicalJoinType::FullOuter => JoinKind::Full,
            LogicalJoinType::Cross => JoinKind::Cross,
            LogicalJoinType::Semi => JoinKind::LeftSemi,
            LogicalJoinType::Anti => JoinKind::LeftAnti,
            LogicalJoinType::AsOfInner | LogicalJoinType::AsOfLeft => {
                return Err(unsupported_sql_error(
                    "ASOF joins continue through the specialized ASOF lowering path",
                ));
            }
        };
        let mut used = BTreeSet::new();
        let mut columns = Vec::with_capacity(left_rel.entries.len() + right_rel.entries.len());
        let mut entries = Vec::with_capacity(columns.capacity());
        push_join_side(
            Side::Left,
            &left_rel.entries,
            &mut used,
            &mut columns,
            &mut entries,
        )?;
        if !matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
            push_join_side(
                Side::Right,
                &right_rel.entries,
                &mut used,
                &mut columns,
                &mut entries,
            )?;
        }
        let mut keys = Vec::new();
        let expression = on
            .map(|expr| self.lower_join_on_expr(expr, &left_rel, &right_rel))
            .transpose()?;
        let condition = join_residual(expression, &mut keys)?;
        if !matches!(kind, JoinKind::Cross) && keys.is_empty() && condition.is_none() {
            return Err(unsupported_sql_error("JOIN requires an ON condition"));
        }
        Ok(ScopedRelation {
            plan: Plan::Join(Box::new(Join {
                left: left_rel.plan,
                right: right_rel.plan,
                kind,
                keys,
                condition,
                columns,
            })),
            entries,
        })
    }

    fn lower_sort(
        &mut self,
        input: &LogicalRelation,
        keys: &[LogicalSortKey],
    ) -> NativeResult<ScopedRelation> {
        if let LogicalRelation::Project {
            input: proj_input,
            items,
            distinct,
        } = input
        {
            return self.lower_project(proj_input, items, *distinct, Some(keys));
        }
        let mut rel = self.lower_relation(input)?;
        let saved_entries = rel.entries.clone();
        let mut owned_keys = keys.to_vec();
        for key in &mut owned_keys {
            rel = subquery::materialize_expr_subqueries(self, rel, &mut key.expr)?;
        }
        let mut extra_exprs = Vec::new();
        let mut order_keys = Vec::with_capacity(owned_keys.len());
        for key in &owned_keys {
            if let Some(ord) = extract_ordinal_literal(&key.expr) {
                let idx = usize::try_from(ord)
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .filter(|&i| i < saved_entries.len())
                    .ok_or_else(|| {
                        unsupported_sql_error(&format!(
                            "ORDER BY ordinal {ord} is outside the 1..={} output column list",
                            saved_entries.len()
                        ))
                    })?;
                push_order_key(&mut order_keys, &saved_entries[idx].internal, key)?;
            } else if let LogicalExpr::Column { qualifier, name } = &key.expr {
                let resolved = rel.resolve(qualifier.as_deref(), name)?;
                push_order_key(&mut order_keys, &resolved, key)?;
            } else {
                let hidden = fresh_col(&rel.entries, &mut self.lowerer.serial);
                let lowered = self.lower_expr(&key.expr, &rel)?;
                extra_exprs.push((hidden.clone(), lowered));
                push_order_key(&mut order_keys, &hidden, key)?;
            }
        }
        let added_extra = !extra_exprs.is_empty() || rel.entries.len() != saved_entries.len();
        if !extra_exprs.is_empty() {
            let mut exprs = rel
                .entries
                .iter()
                .map(|e| Ok((e.internal.clone(), column(&e.internal)?)))
                .collect::<NativeResult<Vec<_>>>()?;
            exprs.extend(extra_exprs);
            rel.plan = Plan::Project(Box::new(Project {
                input: rel.plan,
                expressions: exprs,
            }));
        }
        rel.plan = Plan::Sort(Box::new(Sort {
            input: rel.plan,
            keys: order_keys,
        }));
        if added_extra {
            rel.entries = saved_entries;
            let restore = rel
                .entries
                .iter()
                .map(|e| Ok((e.internal.clone(), column(&e.internal)?)))
                .collect::<NativeResult<Vec<_>>>()?;
            rel.plan = Plan::Project(Box::new(Project {
                input: rel.plan,
                expressions: restore,
            }));
        }
        Ok(rel)
    }

    fn lower_limit(
        &mut self,
        input: &LogicalRelation,
        limit: Option<&LogicalExpr>,
        offset: Option<&LogicalExpr>,
    ) -> NativeResult<ScopedRelation> {
        let mut rel = self.lower_relation(input)?;
        let offset_val = offset
            .map(|expr| self.eval_non_negative_usize(expr, "OFFSET"))
            .transpose()?
            .unwrap_or(0);
        let Some(limit_expr) = limit else {
            if offset_val > 0 {
                return Err(unsupported_sql_error(
                    "native SQL OFFSET requires an outer LIMIT",
                ));
            }
            return Ok(rel);
        };
        let count = self.eval_non_negative_usize(limit_expr, "LIMIT")?;
        rel.plan = Plan::Limit(Box::new(Limit {
            input: rel.plan,
            offset: offset_val,
            count,
        }));
        Ok(rel)
    }

    fn eval_non_negative_usize(&self, expr: &LogicalExpr, clause: &str) -> NativeResult<usize> {
        let literal = match expr {
            LogicalExpr::Literal(v) => v.clone(),
            LogicalExpr::Parameter(name) => match self.lowerer.parameters.get(name) {
                Some(param) => match &param.kind {
                    ExpressionKind::Literal(v) => v.clone(),
                    _ => {
                        return Err(unsupported_sql_error(&format!(
                            "{clause} parameter :{name} must be an integer literal"
                        )));
                    }
                },
                None => {
                    return Err(unsupported_sql_error(&format!(
                        "unbound SQL parameter :{name}"
                    )));
                }
            },
            _ => {
                return Err(unsupported_sql_error(&format!(
                    "{clause} admits a single non-negative integer literal only"
                )));
            }
        };
        match literal {
            ScalarValue::Int64(v) => usize::try_from(v).map_err(|_| {
                unsupported_sql_error(&format!(
                    "{clause} admits a single non-negative integer literal only"
                ))
            }),
            ScalarValue::UInt64(v) => usize::try_from(v).map_err(|_| {
                unsupported_sql_error(&format!("{clause} value exceeds supported platform range"))
            }),
            _ => Err(unsupported_sql_error(&format!(
                "{clause} admits a single non-negative integer literal only"
            ))),
        }
    }

    fn lower_project(
        &mut self,
        input: &LogicalRelation,
        items: &[LogicalProjectionItem],
        distinct: bool,
        outer_sort: Option<&[LogicalSortKey]>,
    ) -> NativeResult<ScopedRelation> {
        let mut renamed;
        let items = if self.file_names.is_empty() {
            items
        } else {
            renamed = items.to_vec();
            for (index, name) in std::mem::take(&mut self.file_names) {
                let Some(LogicalProjectionItem::Expr { expr, alias }) = renamed.get_mut(index)
                else {
                    return Err(unsupported_sql_error(
                        "bound aggregate projection has no matching measure",
                    ));
                };
                if !matches!(expr.as_ref(), LogicalExpr::Function { name, over: None, .. } if is_agg_name(name))
                {
                    return Err(unsupported_sql_error(
                        "bound aggregate projection has no matching measure",
                    ));
                }
                *alias = Some(name);
            }
            &renamed
        };
        super::validate_aliases(items.iter().filter_map(|item| match item {
            LogicalProjectionItem::Expr { alias, .. } => alias.as_deref(),
            LogicalProjectionItem::Wildcard { .. } | LogicalProjectionItem::EditedWildcard(_) => {
                None
            }
        }))?;
        // Window functions are projected after grouping. Both shapes share
        // the same alias, HAVING and order-key rewriting.
        let base = match input {
            LogicalRelation::Window { input, .. } => input.as_ref(),
            _ => input,
        };
        if let LogicalRelation::Aggregate {
            input,
            group_by,
            having,
            ..
        } = base
        {
            return self.lower_aggregate_project(
                input,
                group_by,
                having.as_ref(),
                items,
                distinct,
                outer_sort,
            );
        }
        let rel = self.lower_relation(base)?;
        self.lower_window_project_over_scope(rel, items, distinct, outer_sort)
    }

    fn count_wildcard_duplicate_outputs(
        items: &[LogicalProjectionItem],
        wildcard_entries: &[ScopeColumn],
    ) -> BTreeMap<String, usize> {
        let mut duplicate_outputs = BTreeMap::<String, usize>::new();
        for item in items {
            if let LogicalProjectionItem::Wildcard { qualifier } = item {
                for entry in wildcard_entries {
                    if qualifier
                        .as_deref()
                        .is_none_or(|q| entry.qualifier.as_deref() == Some(q))
                    {
                        *duplicate_outputs.entry(entry.output.clone()).or_insert(0) += 1;
                    }
                }
            }
        }
        duplicate_outputs
    }

    fn visit_wildcard(
        source_names: bool,
        entries: &[ScopeColumn],
        qualifier: Option<&str>,
        duplicates: &BTreeMap<String, usize>,
        mut append_column: impl FnMut(&ScopeColumn, String) -> NativeResult<()>,
    ) -> NativeResult<()> {
        let mut matched = false;
        for entry in entries {
            if qualifier.is_some_and(|q| entry.qualifier.as_deref() != Some(q)) {
                continue;
            }
            matched = true;
            let name = if qualifier.is_none()
                && (source_names || duplicates.get(&entry.output).copied().unwrap_or(0) > 1)
            {
                &entry.internal
            } else {
                &entry.output
            };
            append_column(entry, name.clone())?;
        }
        if let Some(q) = qualifier
            && !matched
        {
            return Err(unsupported_sql_error(&format!(
                "wildcard qualifier {q:?} matches no columns"
            )));
        }
        Ok(())
    }

    /// Expand against the FROM scope, before a reduction removes ungrouped
    /// columns or introduces hidden measures. Each field then needs the same
    /// group-key proof as a column written out by the caller.
    fn grouped_projection<'a>(
        &self,
        items: &'a [LogicalProjectionItem],
        raw: &ScopedRelation,
    ) -> NativeResult<std::borrow::Cow<'a, [LogicalProjectionItem]>> {
        if !items
            .iter()
            .any(|item| matches!(item, LogicalProjectionItem::Wildcard { .. }))
        {
            return Ok(std::borrow::Cow::Borrowed(items));
        }
        let duplicates = Self::count_wildcard_duplicate_outputs(items, &raw.entries);
        let mut expanded = Vec::new();
        for item in items {
            if let LogicalProjectionItem::Wildcard { qualifier } = item {
                Self::visit_wildcard(
                    self.source_names,
                    &raw.entries,
                    qualifier.as_deref(),
                    &duplicates,
                    |entry, name| {
                        expanded.push(LogicalProjectionItem::Expr {
                            expr: Box::new(LogicalExpr::Column {
                                qualifier: entry.qualifier.clone(),
                                name: entry.output.clone(),
                            }),
                            alias: Some(name),
                        });
                        Ok(())
                    },
                )?;
            } else {
                expanded.push(item.clone());
            }
        }
        Ok(std::borrow::Cow::Owned(expanded))
    }

    fn expand_projection_items<'a>(
        &mut self,
        items: &'a [LogicalProjectionItem],
        wildcard_entries: &[ScopeColumn],
        scope: &ScopedRelation,
        ordered: bool,
    ) -> NativeResult<ExpandedProjection<'a>> {
        const ALL: &[LogicalProjectionItem] =
            &[LogicalProjectionItem::Wildcard { qualifier: None }];
        let map = fields::FieldMap::parse(items);
        let items = if map.is_some() { ALL } else { items };
        let source_names = self.source_names;
        let mut computed = Vec::new();
        let mut expressions = Vec::with_capacity(items.len());
        let mut visible = Vec::with_capacity(items.len());
        let duplicate_outputs = Self::count_wildcard_duplicate_outputs(items, wildcard_entries);
        let mut used_names = BTreeSet::new();
        for (idx, item) in items.iter().enumerate() {
            let mut append_column = |entry: &ScopeColumn, out_name: String| -> NativeResult<()> {
                if !used_names.insert(out_name.clone()) {
                    return Err(unsupported_sql_error(&format!(
                        "duplicate projected column name {out_name:?}; assign distinct aliases"
                    )));
                }
                let input = column(&entry.internal)?;
                let expression = match &map {
                    Some(op) => op.apply(self, input, scope)?,
                    None => input,
                };
                expressions.push((out_name.clone(), expression));
                visible.push(ScopeColumn {
                    internal: out_name.clone(),
                    qualifier: entry.qualifier.clone(),
                    implicit_name: if out_name == entry.output {
                        entry.implicit_name.clone()
                    } else if matches!(item, LogicalProjectionItem::Wildcard { .. }) {
                        Some(entry.output.clone())
                    } else {
                        None
                    },
                    output: out_name,
                });
                Ok(())
            };
            match item {
                LogicalProjectionItem::EditedWildcard(edit) => {
                    let fields = wildcard_entries
                        .iter()
                        .map(|entry| (entry.output.clone(), entry))
                        .collect();
                    for (name, entry) in edit.apply(fields)? {
                        append_column(entry, name)?;
                    }
                }
                LogicalProjectionItem::Wildcard { qualifier } => {
                    Self::visit_wildcard(
                        source_names,
                        wildcard_entries,
                        qualifier.as_deref(),
                        &duplicate_outputs,
                        append_column,
                    )?;
                }
                LogicalProjectionItem::Expr { expr, alias } => {
                    let out_name = self.projection_name(idx, expr, alias.as_deref());
                    if !used_names.insert(out_name.clone()) {
                        return Err(unsupported_sql_error(&format!(
                            "duplicate projected column name {out_name:?}; assign distinct aliases"
                        )));
                    }
                    let lowered = self.lower_expr(expr, scope)?;
                    if ordered && !matches!(expr.as_ref(), LogicalExpr::Column { .. }) {
                        computed.push((expressions.len(), expr.as_ref()));
                    }
                    expressions.push((out_name.clone(), lowered));
                    visible.push(ScopeColumn {
                        internal: out_name.clone(),
                        qualifier: None,
                        implicit_name: implicit_leaf(item, &out_name),
                        output: out_name,
                    });
                }
            }
        }
        Ok(ExpandedProjection {
            expressions,
            visible,
            computed,
        })
    }

    fn finish_projection(
        &mut self,
        source: ScopedRelation,
        mut projection: ExpandedProjection<'_>,
        distinct: bool,
        keys: &[LogicalSortKey],
    ) -> NativeResult<ScopedRelation> {
        let mut order_keys = Vec::with_capacity(keys.len());
        for key in keys {
            let name =
                self.resolve_sort_key_column(&key.expr, &source, &mut projection, distinct)?;
            push_order_key(&mut order_keys, &name, key)?;
        }
        let ExpandedProjection {
            expressions,
            visible,
            ..
        } = projection;
        let trim_hidden = expressions.len() > visible.len();
        let mut plan = Plan::Project(Box::new(Project {
            input: source.plan,
            expressions,
        }));
        if distinct {
            let group_by = visible
                .iter()
                .map(|entry| ColumnRef::new(entry.output.clone()))
                .collect::<NativeResult<Vec<_>>>()?;
            plan = Plan::Aggregate(Box::new(Aggregate {
                grouping_sets: None,
                input: plan,
                group_by,
                measures: Vec::new(),
            }));
        }
        if !order_keys.is_empty() {
            plan = Plan::Sort(Box::new(Sort {
                input: plan,
                keys: order_keys,
            }));
        }
        if trim_hidden {
            let trim = visible
                .iter()
                .map(|entry| Ok((entry.output.clone(), column(&entry.output)?)))
                .collect::<NativeResult<Vec<_>>>()?;
            plan = Plan::Project(Box::new(Project {
                input: plan,
                expressions: trim,
            }));
        }
        Ok(ScopedRelation {
            plan,
            entries: visible,
        })
    }

    fn resolve_sort_key_column(
        &mut self,
        expr: &LogicalExpr,
        source: &ScopedRelation,
        projection: &mut ExpandedProjection<'_>,
        distinct: bool,
    ) -> NativeResult<String> {
        if let Some(ord) = extract_ordinal_literal(expr) {
            let idx = usize::try_from(ord)
                .ok()
                .and_then(|n| n.checked_sub(1))
                .filter(|&i| i < projection.visible.len())
                .ok_or_else(|| {
                    unsupported_sql_error(&format!(
                        "ORDER BY ordinal {ord} is outside the 1..={} SELECT list",
                        projection.visible.len()
                    ))
                })?;
            return Ok(projection.visible[idx].output.clone());
        }
        if let LogicalExpr::Column { qualifier, name } = expr {
            if qualifier.is_none() && projection.visible.iter().any(|entry| entry.output == *name) {
                return Ok(name.clone());
            }
            let resolved = source.resolve(qualifier.as_deref(), name)?;
            if let Some((output, _)) = projection.expressions.iter().find(|(_, expr)| {
                matches!(&expr.kind, ExpressionKind::Column(col) if col.as_str() == resolved)
            }) {
                return Ok(output.clone());
            }
        } else if let Some((idx, _)) = projection
            .computed
            .iter()
            .find(|(_, projected)| *projected == expr)
        {
            return Ok(projection.visible[*idx].output.clone());
        }
        if distinct {
            return Err(unsupported_sql_error(
                "SELECT DISTINCT requires ORDER BY columns to be projected",
            ));
        }
        let lowered = self.lower_expr(expr, source)?;
        let hidden = fresh_name(&mut self.lowerer.serial, |candidate| {
            projection
                .expressions
                .iter()
                .any(|(name, _)| name == candidate)
        });
        projection.expressions.push((hidden.clone(), lowered));
        Ok(hidden)
    }

    fn lower_aggregate_only(
        &mut self,
        agg_input: &LogicalRelation,
        group_by: &[LogicalExpr],
        aggregates: &[LogicalAggregateSpec],
        having: Option<&LogicalExpr>,
    ) -> NativeResult<ScopedRelation> {
        let mut items = Vec::with_capacity(group_by.len() + aggregates.len());
        for (idx, expr) in group_by.iter().enumerate() {
            items.push(LogicalProjectionItem::Expr {
                expr: Box::new(expr.clone()),
                alias: Some(format!("group_{idx}")),
            });
        }
        for (idx, spec) in aggregates.iter().enumerate() {
            let expr = LogicalExpr::Function {
                name: spec.name.clone(),
                args: spec.args.clone(),
                distinct: spec.distinct,
                filter: spec.filter.clone().map(Box::new),
                order_by: spec.order_by.clone(),
                over: None,
            };
            items.push(LogicalProjectionItem::Expr {
                expr: Box::new(expr),
                alias: spec.alias.clone().or_else(|| Some(format!("agg_{idx}"))),
            });
        }
        self.lower_aggregate_project(agg_input, group_by, having, &items, false, None)
    }

    fn lower_aggregate_project(
        &mut self,
        agg_input: &LogicalRelation,
        group_by: &[LogicalExpr],
        having: Option<&LogicalExpr>,
        items: &[LogicalProjectionItem],
        distinct: bool,
        outer_sort: Option<&[LogicalSortKey]>,
    ) -> NativeResult<ScopedRelation> {
        let raw = self.lower_relation(agg_input)?;
        let expanded = self.grouped_projection(items, &raw)?;
        let items = expanded.as_ref();
        let (post, bindings) =
            self.lower_aggregate_prefix_from_scope(raw, group_by, having, items, outer_sort)?;
        let post = self.materialize_having(post, having, &bindings)?;
        self.finish_aggregate_project(post, items, distinct, outer_sort, &bindings)
    }

    fn lower_aggregate_prefix_from_scope(
        &mut self,
        raw_scope: ScopedRelation,
        group_by: &[LogicalExpr],
        having: Option<&LogicalExpr>,
        items: &[LogicalProjectionItem],
        outer_sort: Option<&[LogicalSortKey]>,
    ) -> NativeResult<(ScopedRelation, AggregateBindings)> {
        let alias_exprs = collect_select_alias_map(items);
        let resolved_group_by =
            resolve_group_by_aliases(group_by, items, &raw_scope, &alias_exprs)?;
        let agg_specs = collect_all_aggregate_specs(items, having, outer_sort, &alias_exprs, self);
        if resolved_group_by.is_empty() && agg_specs.is_empty() && having.is_some() {
            return Err(unsupported_sql_error(
                "HAVING requires grouped or scalar aggregation",
            ));
        }

        let mut pre_names: Vec<String> = raw_scope
            .entries
            .iter()
            .map(|entry| entry.internal.clone())
            .collect();
        let mut pre_projections = Vec::<(String, Expression)>::new();
        let (group_cols, group_map) = self.lower_group_by_columns(
            &resolved_group_by,
            items,
            &raw_scope,
            &mut pre_names,
            &mut pre_projections,
        )?;
        let (measures, agg_map) = self.lower_aggregate_measures(
            &agg_specs,
            &group_cols,
            &raw_scope,
            &mut pre_names,
            &mut pre_projections,
        )?;

        let mut plan = raw_scope.plan;
        if !pre_projections.is_empty() {
            let mut full_pre = raw_scope
                .entries
                .iter()
                .map(|entry| Ok((entry.internal.clone(), column(&entry.internal)?)))
                .collect::<NativeResult<Vec<_>>>()?;
            full_pre.extend(pre_projections);
            plan = Plan::Project(Box::new(Project {
                input: plan,
                expressions: full_pre,
            }));
        }
        let group_by_refs = group_cols
            .iter()
            .map(|c| ColumnRef::new(c.clone()))
            .collect::<NativeResult<Vec<_>>>()?;
        plan = Plan::Aggregate(Box::new(Aggregate {
            grouping_sets: None,
            input: plan,
            group_by: group_by_refs,
            measures,
        }));

        let post_entries = group_cols
            .iter()
            .chain(agg_map.iter().map(|(_, col)| col))
            .map(|col| ScopeColumn::named(col))
            .collect();
        Ok((
            ScopedRelation {
                plan,
                entries: post_entries,
            },
            AggregateBindings {
                measures: agg_map,
                groups: group_map,
                aliases: alias_exprs,
            },
        ))
    }

    fn lower_group_by_columns(
        &mut self,
        resolved_group_by: &[LogicalExpr],
        items: &[LogicalProjectionItem],
        raw_scope: &ScopedRelation,
        pre_names: &mut Vec<String>,
        pre_projections: &mut Vec<(String, Expression)>,
    ) -> NativeResult<GroupByColumns> {
        let mut group_cols = Vec::with_capacity(resolved_group_by.len());
        let mut group_map = Vec::with_capacity(resolved_group_by.len());
        for gb in resolved_group_by {
            if group_map.iter().any(|(prior, _)| prior == gb) {
                continue;
            }
            if let LogicalExpr::Column { qualifier, name } = gb {
                let col = raw_scope.resolve(qualifier.as_deref(), name)?;
                if !group_cols.contains(&col) {
                    group_cols.push(col.clone());
                }
                // Only the same resolved field can supply another spelling.
                // An unqualified name on a join must still be unambiguous.
                if let Some(source) = raw_scope.entries.iter().find(|entry| entry.internal == col) {
                    for visible in std::iter::once(&source.output).chain(&source.implicit_name) {
                        for scope in
                            std::iter::once(None).chain(source.qualifier.as_deref().map(Some))
                        {
                            if scope == qualifier.as_deref() && visible == name {
                                continue;
                            }
                            if ScopeColumn::lookup(&raw_scope.entries, scope, visible)
                                .is_ok_and(|found| found.is_some_and(|entry| entry.internal == col))
                            {
                                group_map.push((
                                    LogicalExpr::Column {
                                        qualifier: scope.map(str::to_owned),
                                        name: visible.clone(),
                                    },
                                    col.clone(),
                                ));
                            }
                        }
                    }
                }
                group_map.push((gb.clone(), col));
            } else {
                let expr = self.lower_expr(gb, raw_scope)?;
                let col = items
                    .iter()
                    .enumerate()
                    .find_map(|(idx, item)| match item {
                        LogicalProjectionItem::Expr { expr, alias } if expr.as_ref() == gb => {
                            Some(self.projection_name(idx, expr, alias.as_deref()))
                        }
                        _ => None,
                    })
                    .filter(|col| !pre_names.contains(col))
                    .unwrap_or_else(|| fresh_col_names(pre_names, &mut self.lowerer.serial));
                pre_names.push(col.clone());
                pre_projections.push((col.clone(), expr));
                group_cols.push(col.clone());
                group_map.push((gb.clone(), col));
            }
        }
        Ok((group_cols, group_map))
    }

    fn lower_aggregate_measures(
        &mut self,
        agg_specs: &[CollectedAgg],
        group_cols: &[String],
        raw_scope: &ScopedRelation,
        pre_names: &mut Vec<String>,
        pre_projections: &mut Vec<(String, Expression)>,
    ) -> NativeResult<AggregateMeasures> {
        let mut measures = Vec::with_capacity(agg_specs.len());
        let mut agg_map = Vec::with_capacity(agg_specs.len());
        let mut outputs = group_cols.iter().cloned().collect::<BTreeSet<_>>();
        for spec in agg_specs {
            let alias = spec
                .output
                .as_ref()
                .filter(|name| !outputs.contains(*name))
                .cloned()
                .unwrap_or_else(|| fresh_col_names(pre_names, &mut self.lowerer.serial));
            outputs.insert(alias.clone());
            pre_names.push(alias.clone());
            let measure =
                self.lower_single_measure(spec, &alias, raw_scope, pre_names, pre_projections)?;
            measures.push(measure);
            agg_map.push((spec.expr.clone(), alias));
        }
        if group_cols.is_empty() && measures.is_empty() {
            let dummy = fresh_col_names(pre_names, &mut self.lowerer.serial);
            pre_names.push(dummy.clone());
            measures.push(VortexSimpleAggregateMeasure::new("count", None, dummy));
        }
        Ok((measures, agg_map))
    }

    fn materialize_having(
        &mut self,
        mut post_scope: ScopedRelation,
        having: Option<&LogicalExpr>,
        bindings: &AggregateBindings,
    ) -> NativeResult<ScopedRelation> {
        let Some(having_expr) = having else {
            return Ok(post_scope);
        };
        let mut rewritten = bindings.rewrite_aliases(having_expr);
        let saved_entries = post_scope.entries.clone();
        post_scope = subquery::materialize_expr_subqueries(self, post_scope, &mut rewritten)?;
        let pred = self.lower_expr(&rewritten, &post_scope)?;
        post_scope.plan = Plan::Filter(Box::new(Filter {
            input: post_scope.plan,
            predicate: pred,
        }));
        if post_scope.entries.len() != saved_entries.len() {
            let exprs = saved_entries
                .iter()
                .map(|entry| Ok((entry.internal.clone(), column(&entry.internal)?)))
                .collect::<NativeResult<Vec<_>>>()?;
            post_scope.entries = saved_entries;
            post_scope.plan = Plan::Project(Box::new(Project {
                input: post_scope.plan,
                expressions: exprs,
            }));
        }
        Ok(post_scope)
    }

    fn finish_aggregate_project(
        &mut self,
        post_scope: ScopedRelation,
        items: &[LogicalProjectionItem],
        distinct: bool,
        outer_sort: Option<&[LogicalSortKey]>,
        bindings: &AggregateBindings,
    ) -> NativeResult<ScopedRelation> {
        let rewritten_items = items
            .iter()
            .enumerate()
            .map(|(idx, item)| {
                let LogicalProjectionItem::Expr { expr, alias } = item else {
                    return Ok(item.clone());
                };
                bindings.check_projection(expr, &post_scope)?;
                Ok(LogicalProjectionItem::Expr {
                    alias: Some(self.projection_name(idx, expr, alias.as_deref())),
                    expr: Box::new(bindings.rewrite(expr)),
                })
            })
            .collect::<NativeResult<Vec<_>>>()?;
        let rewritten_sort = outer_sort.map(|keys| {
            keys.iter()
                .map(|key| LogicalSortKey {
                    expr: if let LogicalExpr::Column {
                        qualifier: None,
                        name,
                    } = &key.expr
                        && items_has_alias(items, name)
                    {
                        key.expr.clone()
                    } else {
                        bindings.rewrite_aliases(&key.expr)
                    },
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                })
                .collect::<Vec<_>>()
        });
        let mut result = self.lower_window_project_over_scope(
            post_scope,
            &rewritten_items,
            distinct,
            rewritten_sort.as_deref(),
        )?;
        for (field, item) in result.entries.iter_mut().zip(items) {
            field.implicit_name = implicit_leaf(item, &field.output);
        }
        Ok(result)
    }

    fn lower_agg_filter_and_guard(
        &mut self,
        filter: Option<&LogicalExpr>,
        raw_scope: &ScopedRelation,
        pre_names: &mut Vec<String>,
        pre_projections: &mut Vec<(String, Expression)>,
    ) -> NativeResult<(Option<ColumnRef>, Option<Expression>)> {
        let Some(filter) = filter else {
            return Ok((None, None));
        };
        if let LogicalExpr::Column { qualifier, name } = filter {
            let resolved = raw_scope.resolve(qualifier.as_deref(), name)?;
            return Ok((
                Some(ColumnRef::new(resolved.clone())?),
                Some(column(&resolved)?),
            ));
        }
        let lowered = self.lower_expr(filter, raw_scope)?;
        let col = fresh_col_names(pre_names, &mut self.lowerer.serial);
        pre_names.push(col.clone());
        pre_projections.push((col.clone(), lowered.clone()));
        Ok((Some(ColumnRef::new(col)?), Some(lowered)))
    }

    fn lower_filtered_agg_expr(
        &mut self,
        expr: &LogicalExpr,
        filter_guard: Option<&Expression>,
        raw_scope: &ScopedRelation,
        pre_names: &mut Vec<String>,
        pre_projections: &mut Vec<(String, Expression)>,
    ) -> NativeResult<String> {
        if let LogicalExpr::Column { qualifier, name } = expr {
            return raw_scope.resolve(qualifier.as_deref(), name);
        }
        let lowered = self.lower_expr(expr, raw_scope)?;
        let guarded = super::scalar::guard_aggregate_argument(lowered, filter_guard)?;
        let col = fresh_col_names(pre_names, &mut self.lowerer.serial);
        pre_names.push(col.clone());
        pre_projections.push((col.clone(), guarded));
        Ok(col)
    }

    fn lower_single_measure(
        &mut self,
        spec: &CollectedAgg,
        alias: &str,
        raw_scope: &ScopedRelation,
        pre_names: &mut Vec<String>,
        pre_projections: &mut Vec<(String, Expression)>,
    ) -> NativeResult<VortexSimpleAggregateMeasure> {
        let (agg_fn, effective_distinct) =
            reduction_kind(&spec.name, spec.distinct).ok_or_else(|| {
                unsupported_sql_error(&format!(
                    "aggregate function {:?} is not admitted in canonical native lowering",
                    spec.name
                ))
            })?;
        let native_name = agg_fn.native_name(effective_distinct)?;

        let (filter_col, filter_guard) = self.lower_agg_filter_and_guard(
            spec.filter.as_ref(),
            raw_scope,
            pre_names,
            pre_projections,
        )?;

        let expected_args = 1 + usize::from(
            agg_fn.requires_secondary()
                || agg_fn.requires_quantile_level()
                || agg_fn.requires_separator(),
        );
        if spec.args.len() != expected_args {
            return Err(unsupported_sql_error(&format!(
                "aggregate function {:?} requires {expected_args} argument(s)",
                spec.name
            )));
        }

        let mut arg_col = None;
        let mut secondary_col = None;
        let mut quantile_level = None;
        let mut separator = None;

        if let Some(first) = spec.args.first()
            && !matches!(first, LogicalExpr::Wildcard { qualifier: None })
        {
            let col = self.lower_filtered_agg_expr(
                first,
                filter_guard.as_ref(),
                raw_scope,
                pre_names,
                pre_projections,
            )?;
            arg_col = Some(ColumnRef::new(col)?);
        }
        if let Some(second) = spec.args.get(1) {
            if agg_fn.requires_separator() {
                separator = Some(self.extract_utf8_literal(second, "STRING_AGG separator")?);
            } else if agg_fn.requires_quantile_level() {
                quantile_level = Some(extract_quantile_level_literal(second)?);
            } else if agg_fn.requires_secondary()
                && !matches!(second, LogicalExpr::Wildcard { qualifier: None })
            {
                let col = self.lower_filtered_agg_expr(
                    second,
                    filter_guard.as_ref(),
                    raw_scope,
                    pre_names,
                    pre_projections,
                )?;
                secondary_col = Some(ColumnRef::new(col)?);
            }
        }

        let mut order_keys = Vec::with_capacity(spec.order_by.len());
        for key in &spec.order_by {
            let target = self.lower_filtered_agg_expr(
                &key.expr,
                filter_guard.as_ref(),
                raw_scope,
                pre_names,
                pre_projections,
            )?;
            order_keys.push(make_order_key(&target, key)?);
        }

        let mut measure =
            VortexSimpleAggregateMeasure::new(native_name, arg_col, alias.to_string());
        measure.secondary_column = secondary_col;
        measure.quantile_level = quantile_level;
        measure.filter_column = filter_col;
        measure.separator = separator;
        measure.order_by = order_keys;
        Ok(measure)
    }

    fn lower_join_on_expr(
        &mut self,
        expr: &LogicalExpr,
        left: &ScopedRelation,
        right: &ScopedRelation,
    ) -> NativeResult<Expression> {
        let resolve_join_col = |qualifier: Option<&str>, name: &str| -> NativeResult<String> {
            let in_left = left.resolve(qualifier, name);
            let in_right = right.resolve(qualifier, name);
            match (in_left, in_right) {
                (Ok(l), Err(_)) => Ok(format!("left.{l}")),
                (Err(_), Ok(r)) => Ok(format!("right.{r}")),
                (Ok(_), Ok(_)) => {
                    let label = match qualifier {
                        Some(q) => format!("{q}.{name}"),
                        None => name.to_string(),
                    };
                    Err(unsupported_sql_error(&format!(
                        "column {label:?} is ambiguous in JOIN ON; qualify it with a source alias"
                    )))
                }
                (Err(err), Err(_)) => Err(err),
            }
        };
        self.lower_expr_with_resolver(expr, &resolve_join_col)
    }

    fn lower_expr(
        &mut self,
        expr: &LogicalExpr,
        scope: &ScopedRelation,
    ) -> NativeResult<Expression> {
        self.lower_expr_with_resolver(expr, &|qualifier, name| scope.resolve(qualifier, name))
    }

    #[allow(clippy::too_many_lines)]
    fn lower_expr_with_resolver(
        &mut self,
        expr: &LogicalExpr,
        resolve_col: &dyn Fn(Option<&str>, &str) -> NativeResult<String>,
    ) -> NativeResult<Expression> {
        match expr {
            LogicalExpr::Literal(v) => {
                Ok(Expression::literal(self.next_id("canon.lit")?, v.clone()))
            }
            LogicalExpr::Parameter(name) => self
                .lowerer
                .parameters
                .get(name)
                .cloned()
                .ok_or_else(|| unsupported_sql_error(&format!("unbound SQL parameter :{name}"))),
            LogicalExpr::Column { qualifier, name } => {
                let col = resolve_col(qualifier.as_deref(), name)?;
                Ok(Expression::column(
                    self.next_id("canon.col")?,
                    ColumnRef::new(col)?,
                ))
            }
            LogicalExpr::Unary { op, expr } => Ok(Expression::new(
                self.next_id("canon.unary")?,
                ExpressionKind::Unary {
                    op: *op,
                    expr: Box::new(self.lower_expr_with_resolver(expr, resolve_col)?),
                },
            )),
            LogicalExpr::Binary { left, op, right } => Ok(Expression::new(
                self.next_id("canon.bin")?,
                ExpressionKind::Binary {
                    left: Box::new(self.lower_expr_with_resolver(left, resolve_col)?),
                    op: *op,
                    right: Box::new(self.lower_expr_with_resolver(right, resolve_col)?),
                },
            )),
            LogicalExpr::Compare { left, op, right } => Ok(Expression::new(
                self.next_id("canon.cmp")?,
                ExpressionKind::Compare {
                    left: Box::new(self.lower_expr_with_resolver(left, resolve_col)?),
                    op: *op,
                    right: Box::new(self.lower_expr_with_resolver(right, resolve_col)?),
                },
            )),
            LogicalExpr::IsDistinctFrom {
                left,
                right,
                negated,
            } => {
                let l = self.lower_expr_with_resolver(left, resolve_col)?;
                let r = self.lower_expr_with_resolver(right, resolve_col)?;
                self.build_is_distinct_from(l, r, *negated)
            }
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let e = self.lower_expr_with_resolver(expr, resolve_col)?;
                let lo = self.lower_expr_with_resolver(low, resolve_col)?;
                let hi = self.lower_expr_with_resolver(high, resolve_col)?;
                let ge = Expression::new(
                    self.next_id("canon.ge")?,
                    ExpressionKind::Compare {
                        left: Box::new(e.clone()),
                        op: ComparisonOp::GtEq,
                        right: Box::new(lo),
                    },
                );
                let le = Expression::new(
                    self.next_id("canon.le")?,
                    ExpressionKind::Compare {
                        left: Box::new(e),
                        op: ComparisonOp::LtEq,
                        right: Box::new(hi),
                    },
                );
                let inside = Expression::new(
                    self.next_id("canon.between")?,
                    ExpressionKind::Binary {
                        left: Box::new(ge),
                        op: BinaryOp::And,
                        right: Box::new(le),
                    },
                );
                if *negated {
                    Ok(Expression::new(
                        self.next_id("canon.not_between")?,
                        ExpressionKind::Unary {
                            op: UnaryOp::Not,
                            expr: Box::new(inside),
                        },
                    ))
                } else {
                    Ok(inside)
                }
            }
            LogicalExpr::InList {
                expr,
                list,
                negated,
            } => {
                if list.is_empty() {
                    return Ok(Expression::literal(
                        self.next_id("canon.in_empty")?,
                        ScalarValue::Boolean(*negated),
                    ));
                }
                let lhs = self.lower_expr_with_resolver(expr, resolve_col)?;
                let disjunction = self.balanced_expression(
                    0..list.len(),
                    BinaryOp::Or,
                    "canon.in_or",
                    &|ctx, index| {
                        let rhs = ctx.lower_expr_with_resolver(&list[index], resolve_col)?;
                        Ok(Expression::new(
                            ctx.next_id("canon.in_eq")?,
                            ExpressionKind::Compare {
                                left: Box::new(lhs.clone()),
                                op: ComparisonOp::Eq,
                                right: Box::new(rhs),
                            },
                        ))
                    },
                )?;
                if *negated {
                    Ok(Expression::new(
                        self.next_id("canon.not_in")?,
                        ExpressionKind::Unary {
                            op: UnaryOp::Not,
                            expr: Box::new(disjunction),
                        },
                    ))
                } else {
                    Ok(disjunction)
                }
            }
            LogicalExpr::Like {
                expr,
                pattern,
                escape,
                negated,
                case_insensitive,
            } => {
                let target = self.lower_expr_with_resolver(expr, resolve_col)?;
                let pat = self.extract_utf8_literal(pattern, "LIKE pattern")?;
                let esc = match escape.as_deref() {
                    None => None,
                    Some(s) => {
                        let mut chars = s.chars();
                        match (chars.next(), chars.next()) {
                            (Some(ch), None) => Some(ch),
                            _ => {
                                return Err(unsupported_sql_error(
                                    "LIKE ESCAPE must be a single character string",
                                ));
                            }
                        }
                    }
                };
                let regex = canonical_like_to_regex(&pat, esc, *case_insensitive)?;
                let call = Expression::new(
                    self.next_id("canon.like")?,
                    ExpressionKind::FunctionCall {
                        name: "utf8_regex_match".into(),
                        args: vec![
                            target,
                            Expression::literal(
                                self.next_id("canon.like_pat")?,
                                ScalarValue::Utf8(regex),
                            ),
                        ],
                    },
                );
                if *negated {
                    Ok(Expression::new(
                        self.next_id("canon.not_like")?,
                        ExpressionKind::Unary {
                            op: UnaryOp::Not,
                            expr: Box::new(call),
                        },
                    ))
                } else {
                    Ok(call)
                }
            }
            LogicalExpr::Cast {
                expr,
                target_dtype,
                try_cast,
            } => {
                let inner = self.lower_expr_with_resolver(expr, resolve_col)?;
                let dtype = parse_core_dtype_label(target_dtype)?;
                let kind = if *try_cast {
                    ExpressionKind::TryCast {
                        expr: Box::new(inner),
                        target_dtype: dtype,
                    }
                } else {
                    ExpressionKind::Cast {
                        expr: Box::new(inner),
                        target_dtype: dtype,
                    }
                };
                Ok(Expression::new(self.next_id("canon.cast")?, kind))
            }
            LogicalExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let op_expr = operand
                    .as_deref()
                    .map(|op| self.lower_expr_with_resolver(op, resolve_col))
                    .transpose()?;
                let mut acc = match else_expr.as_deref() {
                    Some(el) => self.lower_expr_with_resolver(el, resolve_col)?,
                    None => {
                        Expression::literal(self.next_id("canon.case_null")?, ScalarValue::Null)
                    }
                };
                for (when_expr, then_expr) in when_then.iter().rev() {
                    let when_low = self.lower_expr_with_resolver(when_expr, resolve_col)?;
                    let cond = match &op_expr {
                        Some(op) => Expression::new(
                            self.next_id("canon.case_eq")?,
                            ExpressionKind::Compare {
                                left: Box::new(op.clone()),
                                op: ComparisonOp::Eq,
                                right: Box::new(when_low),
                            },
                        ),
                        None => when_low,
                    };
                    let then_low = self.lower_expr_with_resolver(then_expr, resolve_col)?;
                    acc = Expression::new(
                        self.next_id("canon.case")?,
                        ExpressionKind::FunctionCall {
                            name: "case_when".into(),
                            args: vec![cond, then_low, acc],
                        },
                    );
                }
                Ok(acc)
            }
            LogicalExpr::Array(items) => {
                let values = items
                    .iter()
                    .map(|item| self.lower_expr_with_resolver(item, resolve_col))
                    .collect::<NativeResult<Vec<_>>>()?;
                Ok(Expression::new(
                    self.next_id("canon.list")?,
                    ExpressionKind::List { values },
                ))
            }
            LogicalExpr::Function {
                name,
                args,
                distinct,
                filter,
                order_by,
                over: None,
            } => {
                if *distinct || filter.is_some() || !order_by.is_empty() {
                    return Err(unsupported_sql_error(
                        "scalar function DISTINCT, FILTER, and ORDER BY modifiers are not admitted",
                    ));
                }
                let lower_name = name.to_ascii_lowercase();
                let mut lowered_args = args
                    .iter()
                    .map(|arg| self.lower_expr_with_resolver(arg, resolve_col))
                    .collect::<NativeResult<Vec<_>>>()?;
                let mapped_name = match lower_name.as_str() {
                    "substring" | "substr" => {
                        if lowered_args.len() == 2 {
                            let len_arg = Expression::new(
                                self.next_id("canon.substr_len")?,
                                ExpressionKind::FunctionCall {
                                    name: "length".into(),
                                    args: vec![lowered_args[0].clone()],
                                },
                            );
                            lowered_args.push(len_arg);
                        }
                        "substr".to_string()
                    }
                    "char_length" | "character_length" => "length".to_string(),
                    "lcase" => "lower".to_string(),
                    "ucase" => "upper".to_string(),
                    _ => lower_name,
                };
                Ok(Expression::new(
                    self.next_id("canon.fn")?,
                    ExpressionKind::FunctionCall {
                        name: mapped_name,
                        args: lowered_args,
                    },
                ))
            }
            other => Err(unsupported_sql_error(&format!(
                "expression `{other:?}` is not admitted in canonical native lowering"
            ))),
        }
    }

    fn build_is_distinct_from(
        &mut self,
        left: Expression,
        right: Expression,
        negated: bool,
    ) -> NativeResult<Expression> {
        let l_is_null = Expression::new(
            self.next_id("canon.l_null")?,
            ExpressionKind::Unary {
                op: UnaryOp::IsNull,
                expr: Box::new(left.clone()),
            },
        );
        let r_is_null = Expression::new(
            self.next_id("canon.r_null")?,
            ExpressionKind::Unary {
                op: UnaryOp::IsNull,
                expr: Box::new(right.clone()),
            },
        );
        let not_distinct = {
            let eq = Expression::new(
                self.next_id("canon.ndf_eq")?,
                ExpressionKind::Compare {
                    left: Box::new(left),
                    op: ComparisonOp::Eq,
                    right: Box::new(right),
                },
            );
            let inner = Expression::new(
                self.next_id("canon.ndf_inner")?,
                ExpressionKind::FunctionCall {
                    name: "case_when".into(),
                    args: vec![
                        r_is_null.clone(),
                        Expression::literal(
                            self.next_id("canon.ndf_false")?,
                            ScalarValue::Boolean(false),
                        ),
                        eq,
                    ],
                },
            );
            Expression::new(
                self.next_id("canon.ndf")?,
                ExpressionKind::FunctionCall {
                    name: "case_when".into(),
                    args: vec![l_is_null, r_is_null, inner],
                },
            )
        };
        if negated {
            Ok(not_distinct)
        } else {
            Ok(Expression::new(
                self.next_id("canon.df")?,
                ExpressionKind::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(not_distinct),
                },
            ))
        }
    }

    fn extract_utf8_literal(&self, expr: &LogicalExpr, context: &str) -> NativeResult<String> {
        let scalar = match expr {
            LogicalExpr::Literal(v) => v.clone(),
            LogicalExpr::Parameter(name) => match self.lowerer.parameters.get(name) {
                Some(param) => match &param.kind {
                    ExpressionKind::Literal(v) => v.clone(),
                    _ => {
                        return Err(unsupported_sql_error(&format!(
                            "{context} parameter :{name} must be a UTF8 string literal"
                        )));
                    }
                },
                None => {
                    return Err(unsupported_sql_error(&format!(
                        "unbound SQL parameter :{name}"
                    )));
                }
            },
            _ => {
                return Err(unsupported_sql_error(&format!(
                    "{context} requires a literal string value"
                )));
            }
        };
        match scalar {
            ScalarValue::Utf8(s) => Ok(s),
            _ => Err(unsupported_sql_error(&format!(
                "{context} requires a UTF8 string literal"
            ))),
        }
    }
}

#[derive(Clone)]
struct CollectedAgg {
    expr: LogicalExpr,
    output: Option<String>,
    name: String,
    args: Vec<LogicalExpr>,
    distinct: bool,
    filter: Option<LogicalExpr>,
    order_by: Vec<LogicalSortKey>,
}

fn push_join_side(
    side: Side,
    side_entries: &[ScopeColumn],
    used: &mut BTreeSet<String>,
    columns: &mut Vec<JoinColumn>,
    out_entries: &mut Vec<ScopeColumn>,
) -> NativeResult<()> {
    for entry in side_entries {
        let out_name = allocate_internal_name(used, entry.qualifier.as_deref(), &entry.output);
        columns.push(JoinColumn {
            side,
            column: ColumnRef::new(entry.internal.clone())?,
            output_column: out_name.clone(),
        });
        out_entries.push(ScopeColumn {
            internal: out_name,
            qualifier: entry.qualifier.clone(),
            output: entry.output.clone(),
            implicit_name: entry.implicit_name.clone(),
        });
    }
    Ok(())
}

fn allocate_internal_name(
    used: &mut BTreeSet<String>,
    qualifier: Option<&str>,
    output: &str,
) -> String {
    let base = match qualifier {
        Some(q) => format!("{q}.{output}"),
        None => output.to_string(),
    };
    if used.insert(base.clone()) {
        return base;
    }
    let mut suffix = 1usize;
    loop {
        let candidate = format!("{base}__{suffix}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        suffix += 1;
    }
}

fn push_order_key(
    keys: &mut Vec<OrderKey>,
    column: &str,
    key: &LogicalSortKey,
) -> NativeResult<()> {
    super::super::check_order_column(column, keys.iter().map(|key| key.column.as_str()))?;
    keys.push(make_order_key(column, key)?);
    Ok(())
}

fn make_order_key(column: &str, key: &LogicalSortKey) -> NativeResult<OrderKey> {
    Ok(OrderKey {
        column: ColumnRef::new(column)?,
        descending: key.descending,
        nulls: key.nulls_first.map(|first| {
            if first {
                NullOrder::First
            } else {
                NullOrder::Last
            }
        }),
    })
}

fn fresh_col(entries: &[ScopeColumn], serial: &mut usize) -> String {
    fresh_name(serial, |name| entries.iter().any(|e| &e.internal == name))
}

fn fresh_col_names(existing: &[String], serial: &mut usize) -> String {
    fresh_name(serial, |name| existing.contains(name))
}

fn fresh_name(serial: &mut usize, occupied: impl Fn(&String) -> bool) -> String {
    loop {
        let name = format!("__shardloom_expression_{}", *serial);
        *serial += 1;
        if !occupied(&name) {
            return name;
        }
    }
}

fn collect_expr_aggregates(expr: &LogicalExpr, out: &mut Vec<CollectedAgg>) {
    match expr {
        LogicalExpr::Function {
            name,
            args,
            distinct,
            filter,
            order_by,
            over: None,
        } if is_agg_name(name) => {
            if !out.iter().any(|existing| existing.expr == *expr) {
                out.push(CollectedAgg {
                    expr: expr.clone(),
                    output: None,
                    name: name.clone(),
                    args: args.clone(),
                    distinct: *distinct,
                    filter: filter.as_deref().cloned(),
                    order_by: order_by.clone(),
                });
            }
        }
        _ => expr.for_each_child(|child| collect_expr_aggregates(child, out)),
    }
}

fn collect_all_aggregate_specs(
    items: &[LogicalProjectionItem],
    having: Option<&LogicalExpr>,
    outer_sort: Option<&[LogicalSortKey]>,
    alias_exprs: &BTreeMap<String, LogicalExpr>,
    lowerer: &CanonicalLowering<'_, '_, '_>,
) -> Vec<CollectedAgg> {
    let mut agg_specs = Vec::<CollectedAgg>::new();
    for (idx, item) in items.iter().enumerate() {
        if let LogicalProjectionItem::Expr { expr, alias } = item {
            let next = agg_specs.len();
            collect_expr_aggregates(expr, &mut agg_specs);
            // A directly projected measure owns its requested name. The same
            // reduction used again stays shared, even under another alias.
            if let Some(spec) = agg_specs.get_mut(next)
                && spec.expr == **expr
            {
                spec.output = Some(lowerer.projection_name(idx, expr, alias.as_deref()));
            }
        }
    }
    if let Some(having_expr) = having {
        let substituted = substitute_alias_expr(having_expr, alias_exprs);
        collect_expr_aggregates(&substituted, &mut agg_specs);
    }
    if let Some(keys) = outer_sort {
        for key in keys {
            let substituted = substitute_alias_expr(&key.expr, alias_exprs);
            collect_expr_aggregates(&substituted, &mut agg_specs);
        }
    }
    agg_specs
}

fn collect_select_alias_map(items: &[LogicalProjectionItem]) -> BTreeMap<String, LogicalExpr> {
    let mut map = BTreeMap::new();
    for item in items {
        if let LogicalProjectionItem::Expr {
            expr,
            alias: Some(alias),
        } = item
        {
            map.insert(alias.clone(), expr.as_ref().clone());
        }
    }
    map
}

fn items_has_alias(items: &[LogicalProjectionItem], target: &str) -> bool {
    items.iter().any(|item| {
        matches!(
            item,
            LogicalProjectionItem::Expr { alias: Some(a), .. } if a == target
        )
    })
}

fn extract_ordinal_literal(expr: &LogicalExpr) -> Option<i128> {
    match expr {
        LogicalExpr::Literal(ScalarValue::Int64(v)) => Some(i128::from(*v)),
        LogicalExpr::Literal(ScalarValue::UInt64(v)) => Some(i128::from(*v)),
        LogicalExpr::Unary {
            op: UnaryOp::Negate,
            expr: inner,
        } => match inner.as_ref() {
            LogicalExpr::Literal(ScalarValue::Int64(v)) => Some(-i128::from(*v)),
            LogicalExpr::Literal(ScalarValue::UInt64(v)) => Some(-i128::from(*v)),
            _ => None,
        },
        _ => None,
    }
}

fn expr_has_window(expr: &LogicalExpr) -> bool {
    matches!(expr, LogicalExpr::Function { over: Some(_), .. }) || expr.any_child(expr_has_window)
}

fn resolve_group_by_aliases(
    group_by: &[LogicalExpr],
    items: &[LogicalProjectionItem],
    raw_scope: &ScopedRelation,
    aliases: &BTreeMap<String, LogicalExpr>,
) -> NativeResult<Vec<LogicalExpr>> {
    group_by
        .iter()
        .map(|gb| {
            if let Some(ord) = extract_ordinal_literal(gb) {
                if items.iter().any(|i| {
                    matches!(
                        i,
                        LogicalProjectionItem::Wildcard { .. }
                            | LogicalProjectionItem::EditedWildcard(_)
                    )
                }) {
                    return Err(unsupported_sql_error(
                        "GROUP BY ordinal cannot be combined with wildcard SELECT items",
                    ));
                }
                let idx = usize::try_from(ord)
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .filter(|&i| i < items.len())
                    .ok_or_else(|| {
                        unsupported_sql_error("GROUP BY ordinal is outside the SELECT list")
                    })?;
                let LogicalProjectionItem::Expr {
                    expr: target_expr, ..
                } = &items[idx]
                else {
                    return Err(unsupported_sql_error(
                        "GROUP BY ordinal cannot be combined with wildcard SELECT items",
                    ));
                };
                let mut aggs = Vec::new();
                collect_expr_aggregates(target_expr, &mut aggs);
                if !aggs.is_empty() || expr_has_window(target_expr) {
                    return Err(unsupported_sql_error(
                        "GROUP BY ordinal cannot reference an aggregate or window",
                    ));
                }
                return Ok(target_expr.as_ref().clone());
            }
            if let LogicalExpr::Column {
                qualifier: None,
                name,
            } = gb
                && ScopeColumn::lookup(&raw_scope.entries, None, name)?.is_none()
                && let Some(expr) = aliases.get(name)
            {
                return Ok(expr.clone());
            }
            Ok(gb.clone())
        })
        .collect()
}

fn substitute_alias_expr(
    expr: &LogicalExpr,
    aliases: &BTreeMap<String, LogicalExpr>,
) -> LogicalExpr {
    if let LogicalExpr::Column {
        qualifier: None,
        name,
    } = expr
        && let Some(replacement) = aliases.get(name)
    {
        return replacement.clone();
    }
    if let LogicalExpr::Function {
        name, over: None, ..
    } = expr
        && is_agg_name(name)
    {
        return expr.clone();
    }
    map_logical_children(expr, &|child| substitute_alias_expr(child, aliases))
}

struct AggregateBindings {
    groups: Vec<(LogicalExpr, String)>,
    measures: Vec<(LogicalExpr, String)>,
    aliases: BTreeMap<String, LogicalExpr>,
}

impl AggregateBindings {
    fn column(&self, expr: &LogicalExpr) -> Option<&str> {
        self.measures
            .iter()
            .chain(&self.groups)
            .find(|(key, _)| key == expr)
            .map(|(_, name)| name.as_str())
    }

    // A physical measure may carry its final name for the native reducer.
    // That does not make it an input to a sibling SELECT expression.
    fn check_projection(&self, expr: &LogicalExpr, post: &ScopedRelation) -> NativeResult<()> {
        if self.column(expr).is_some() {
            return Ok(());
        }
        if let LogicalExpr::Column { qualifier, name } = expr {
            let col = post.resolve(qualifier.as_deref(), name)?;
            if self
                .measures
                .iter()
                .chain(&self.groups)
                .any(|(_, output)| *output == col)
            {
                return Err(unsupported_sql_error(&format!(
                    "column {name:?} must be grouped or used in an aggregate"
                )));
            }
            // Only a reattached outer column can enter the post-aggregate
            // scope without being a group key or a reduction.
            return Ok(());
        }
        expr.try_for_each_child(|child| self.check_projection(child, post))
    }

    fn rewrite(&self, expr: &LogicalExpr) -> LogicalExpr {
        if let Some(name) = self.column(expr) {
            return LogicalExpr::Column {
                qualifier: None,
                name: name.to_owned(),
            };
        }
        map_logical_children(expr, &|child| self.rewrite(child))
    }

    fn rewrite_aliases(&self, expr: &LogicalExpr) -> LogicalExpr {
        self.rewrite(&substitute_alias_expr(expr, &self.aliases))
    }
}

fn map_logical_children(
    expr: &LogicalExpr,
    f: &dyn Fn(&LogicalExpr) -> LogicalExpr,
) -> LogicalExpr {
    match expr {
        LogicalExpr::Unary { op, expr } => LogicalExpr::Unary {
            op: *op,
            expr: Box::new(f(expr)),
        },
        LogicalExpr::Binary { left, op, right } => LogicalExpr::Binary {
            left: Box::new(f(left)),
            op: *op,
            right: Box::new(f(right)),
        },
        LogicalExpr::Compare { left, op, right } => LogicalExpr::Compare {
            left: Box::new(f(left)),
            op: *op,
            right: Box::new(f(right)),
        },
        LogicalExpr::IsDistinctFrom {
            left,
            right,
            negated,
        } => LogicalExpr::IsDistinctFrom {
            left: Box::new(f(left)),
            right: Box::new(f(right)),
            negated: *negated,
        },
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated,
        } => LogicalExpr::Between {
            expr: Box::new(f(expr)),
            low: Box::new(f(low)),
            high: Box::new(f(high)),
            negated: *negated,
        },
        LogicalExpr::InList {
            expr,
            list,
            negated,
        } => LogicalExpr::InList {
            expr: Box::new(f(expr)),
            list: list.iter().map(f).collect(),
            negated: *negated,
        },
        LogicalExpr::InSubquery {
            expr,
            subquery,
            negated,
        } => LogicalExpr::InSubquery {
            expr: Box::new(f(expr)),
            subquery: subquery.clone(),
            negated: *negated,
        },
        expr @ LogicalExpr::Like { .. } => map_logical_like(expr, f),
        LogicalExpr::Cast {
            expr,
            target_dtype,
            try_cast,
        } => LogicalExpr::Cast {
            expr: Box::new(f(expr)),
            target_dtype: target_dtype.clone(),
            try_cast: *try_cast,
        },
        expr @ LogicalExpr::Case { .. } => map_logical_case(expr, f),
        LogicalExpr::Function {
            name,
            args,
            distinct,
            filter,
            order_by,
            over,
        } => map_logical_function(
            name,
            args,
            *distinct,
            filter.as_deref(),
            order_by,
            over.as_ref(),
            f,
        ),
        LogicalExpr::Array(items) => LogicalExpr::Array(items.iter().map(f).collect()),
        LogicalExpr::Tuple(items) => LogicalExpr::Tuple(items.iter().map(f).collect()),
        other => other.clone(),
    }
}

fn map_logical_like(expr: &LogicalExpr, f: &dyn Fn(&LogicalExpr) -> LogicalExpr) -> LogicalExpr {
    let LogicalExpr::Like {
        expr,
        pattern,
        escape,
        negated,
        case_insensitive,
    } = expr
    else {
        return expr.clone();
    };
    LogicalExpr::Like {
        expr: Box::new(f(expr)),
        pattern: Box::new(f(pattern)),
        escape: escape.clone(),
        negated: *negated,
        case_insensitive: *case_insensitive,
    }
}

fn map_logical_case(expr: &LogicalExpr, f: &dyn Fn(&LogicalExpr) -> LogicalExpr) -> LogicalExpr {
    let LogicalExpr::Case {
        operand,
        when_then,
        else_expr,
    } = expr
    else {
        return expr.clone();
    };
    LogicalExpr::Case {
        operand: operand.as_deref().map(f).map(Box::new),
        when_then: when_then.iter().map(|(w, t)| (f(w), f(t))).collect(),
        else_expr: else_expr.as_deref().map(f).map(Box::new),
    }
}

fn map_logical_function(
    name: &str,
    args: &[LogicalExpr],
    distinct: bool,
    filter: Option<&LogicalExpr>,
    order_by: &[LogicalSortKey],
    over: Option<&LogicalWindowSpec>,
    f: &dyn Fn(&LogicalExpr) -> LogicalExpr,
) -> LogicalExpr {
    LogicalExpr::Function {
        name: name.to_owned(),
        args: args.iter().map(f).collect(),
        distinct,
        filter: filter.map(f).map(Box::new),
        order_by: order_by
            .iter()
            .map(|k| LogicalSortKey {
                expr: f(&k.expr),
                descending: k.descending,
                nulls_first: k.nulls_first,
            })
            .collect(),
        over: over.map(|spec| LogicalWindowSpec {
            name: spec.name.clone(),
            partition_by: spec.partition_by.iter().map(f).collect(),
            order_by: spec
                .order_by
                .iter()
                .map(|k| LogicalSortKey {
                    expr: f(&k.expr),
                    descending: k.descending,
                    nulls_first: k.nulls_first,
                })
                .collect(),
            frame: spec.frame.clone(),
        }),
    }
}

fn count_rel_cte_refs(
    rel: &LogicalRelation,
    shadowed: &BTreeSet<String>,
    counts: &mut BTreeMap<String, usize>,
) {
    match rel {
        LogicalRelation::Source {
            reference,
            quoted_path: false,
            ..
        } => {
            let key = reference.to_ascii_lowercase();
            if !shadowed.contains(&key) {
                *counts.entry(key).or_insert(0) += 1;
            }
        }
        LogicalRelation::Subquery { input, .. } | LogicalRelation::Limit { input, .. } => {
            count_rel_cte_refs(input, shadowed, counts);
        }
        LogicalRelation::Filter { input, predicate } => {
            count_rel_cte_refs(input, shadowed, counts);
            subquery::count_expr_cte_refs(predicate, shadowed, counts);
        }
        LogicalRelation::Project { input, items, .. } => {
            count_rel_cte_refs(input, shadowed, counts);
            for item in items {
                if let LogicalProjectionItem::Expr { expr, .. } = item {
                    subquery::count_expr_cte_refs(expr, shadowed, counts);
                }
            }
        }
        LogicalRelation::Aggregate {
            input,
            group_by,
            aggregates,
            having,
            ..
        } => {
            count_rel_cte_refs(input, shadowed, counts);
            for g in group_by {
                subquery::count_expr_cte_refs(g, shadowed, counts);
            }
            for agg in aggregates {
                for a in &agg.args {
                    subquery::count_expr_cte_refs(a, shadowed, counts);
                }
                if let Some(f) = &agg.filter {
                    subquery::count_expr_cte_refs(f, shadowed, counts);
                }
            }
            if let Some(h) = having {
                subquery::count_expr_cte_refs(h, shadowed, counts);
            }
        }
        LogicalRelation::Window { input, windows } => {
            count_rel_cte_refs(input, shadowed, counts);
            for (_, spec) in windows {
                for p in &spec.partition_by {
                    subquery::count_expr_cte_refs(p, shadowed, counts);
                }
                for k in &spec.order_by {
                    subquery::count_expr_cte_refs(&k.expr, shadowed, counts);
                }
            }
        }
        LogicalRelation::Sort { input, keys } => {
            count_rel_cte_refs(input, shadowed, counts);
            for k in keys {
                subquery::count_expr_cte_refs(&k.expr, shadowed, counts);
            }
        }
        LogicalRelation::Join {
            left, right, on, ..
        } => {
            count_rel_cte_refs(left, shadowed, counts);
            count_rel_cte_refs(right, shadowed, counts);
            if let Some(cond) = on {
                subquery::count_expr_cte_refs(cond, shadowed, counts);
            }
        }
        LogicalRelation::SetOperation { left, right, .. } => {
            count_rel_cte_refs(left, shadowed, counts);
            count_rel_cte_refs(right, shadowed, counts);
        }
        LogicalRelation::WithCte { ctes, body, .. } => {
            let mut inner_shadowed = shadowed.clone();
            for cte in ctes {
                count_rel_cte_refs(&cte.query, &inner_shadowed, counts);
                inner_shadowed.insert(cte.name.to_ascii_lowercase());
            }
            count_rel_cte_refs(body, &inner_shadowed, counts);
        }
        LogicalRelation::Source {
            quoted_path: true, ..
        }
        | LogicalRelation::Values { .. }
        | LogicalRelation::Unit
        | LogicalRelation::TableFunction { .. } => {}
    }
}

fn canonical_like_to_regex(
    pattern: &str,
    escape: Option<char>,
    case_insensitive: bool,
) -> NativeResult<String> {
    let mut regex = String::from(if case_insensitive { r"\A(?i)" } else { r"\A" });
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if escape.is_some_and(|esc| ch == esc) {
            let Some(next) = chars.next() else {
                return Err(unsupported_sql_error(
                    "LIKE ESCAPE pattern cannot end with the escape character",
                ));
            };
            if next != '%' && next != '_' && Some(next) != escape {
                return Err(unsupported_sql_error(
                    "LIKE ESCAPE may only escape %, _, or the escape character",
                ));
            }
            push_regex_escaped(&mut regex, next);
            continue;
        }
        match ch {
            '%' => regex.push_str("(?s:.*)"),
            '_' => regex.push_str("(?s:.)"),
            ch => push_regex_escaped(&mut regex, ch),
        }
    }
    regex.push_str(r"\z");
    regex::Regex::new(&regex)
        .map_err(|_| unsupported_sql_error("LIKE pattern could not be compiled as regex"))?;
    Ok(regex)
}

fn push_regex_escaped(regex: &mut String, ch: char) {
    match ch {
        '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$' => {
            regex.push('\\');
            regex.push(ch);
        }
        ch => regex.push(ch),
    }
}
