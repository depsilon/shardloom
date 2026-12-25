//! Backward column demand after SQL name resolution and before native binding.
//! Explicit expressions, grouping keys and set identity keep their full semantics.

use super::{
    AsOfJoin, BTreeSet, ColumnRef, ExprId, Expression, ExpressionKind, Join, JoinColumn, JoinKey,
    Lowerer, NativeResult, NativeWindowFunction, Plan, Project, ProjectionRequest, Side, Subquery,
    SubqueryKind, Window, expression_source_columns, unsupported_sql_error,
};
use shardloom_vortex::relational_query::{
    VortexRelationalFrameFunction as FrameFunction, VortexRelationalStage as Stage,
};

type Columns = BTreeSet<String>;

/// Resolve and prune the same input fields, including paired arguments,
/// local filters and order keys. Grouping sets reference existing group keys.
pub(super) fn aggregate_inputs(aggregate: &super::Aggregate) -> impl Iterator<Item = &ColumnRef> {
    aggregate.group_by.iter().chain(
        aggregate
            .measures
            .iter()
            .flat_map(super::VortexSimpleAggregateMeasure::input_columns),
    )
}

fn project_inputs(items: &[(String, Expression)]) -> Columns {
    items
        .iter()
        .flat_map(|(_, expression)| expression_source_columns(expression))
        .collect()
}

fn aggregate_columns(aggregate: &super::Aggregate) -> Columns {
    aggregate_inputs(aggregate)
        .map(|column| column.as_str().to_owned())
        .collect()
}

fn sort_columns(sort: &super::Sort, required: &mut Option<Columns>) {
    if let Some(required) = required {
        required.extend(sort.keys.iter().map(|key| key.column.as_str().to_owned()));
    }
}

/// One backward walk across typed inputs and SQL subqueries. A limit
/// precludes speculative retention unless a lower operation still has to
/// consume its input. A second limit below that operation starts over.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[derive(Clone, Default)]
pub(crate) struct ProjectionHint {
    pub(crate) columns: Option<Columns>,
    pending_limit: bool,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
impl ProjectionHint {
    pub(super) fn limit(&mut self, count: usize) -> Option<()> {
        self.pending_limit = true;
        (count > 0).then_some(())
    }

    pub(super) fn consumes_input(&mut self) {
        self.pending_limit = false;
    }

    pub(crate) fn finish(self) -> Option<Columns> {
        // An empty set still needs the first row-bearing field, as in prune_at.
        self.columns.filter(|_| !self.pending_limit)
    }

    /// Named projections below a row-identity operator must include every
    /// input field of that operator, even after a narrower outer SELECT.
    pub(crate) fn branches<'a>(&self, plan: &'a Plan) -> Option<[(&'a Plan, Self); 2]> {
        let (left, right, names) = match plan {
            Plan::Join(join) => {
                let mut inputs = join_inputs(&join.columns, join.keys.iter());
                condition_columns(&mut inputs, join.condition.as_ref()).ok()?;
                (&join.left, &join.right, inputs)
            }
            Plan::AsOfJoin(join) => {
                let keys = join.by.iter().chain(std::iter::once(&join.on));
                let mut inputs = join_inputs(&join.columns, keys);
                require_valid_from(&mut inputs.1, join);
                (&join.left, &join.right, inputs)
            }
            Plan::Set(set) => {
                return Some([
                    (&set.left, self.whole_row()),
                    (&set.right, self.whole_row()),
                ]);
            }
            _ => return None,
        };
        let side = |columns| Self {
            columns: Some(columns),
            pending_limit: self.pending_limit,
        };
        Some([(left, side(names.0)), (right, side(names.1))])
    }

    pub(super) fn whole_row(&self) -> Self {
        Self {
            columns: None,
            pending_limit: self.pending_limit,
        }
    }

    /// Follow a unary chain until the source, input or next branch. Actual
    /// pruning and name resolution still run in full after discovery.
    pub(crate) fn suggest_projection<'a>(&mut self, mut plan: &'a Plan) -> Option<&'a Plan> {
        loop {
            plan =
                match plan {
                    Plan::Input(_)
                    | Plan::Scan(_)
                    | Plan::Join(_)
                    | Plan::AsOfJoin(_)
                    | Plan::Set(_) => return Some(plan),
                    Plan::Unary(unary)
                        if matches!(unary.request.kind,
                    shardloom_vortex::query_primitive::VortexQueryPrimitiveKind::DistinctRows
                        | shardloom_vortex::query_primitive::VortexQueryPrimitiveKind::ExplodeRows) =>
                    {
                        self.columns = None;
                        &unary.input
                    }
                    Plan::Filter(filter) => {
                        add_expression(&mut self.columns, &filter.predicate);
                        &filter.input
                    }
                    Plan::Limit(limit) => {
                        self.limit(limit.count)?;
                        &limit.input
                    }
                    Plan::Sort(sort) => {
                        if !sort.keys.is_empty() {
                            self.consumes_input();
                        }
                        sort_columns(sort, &mut self.columns);
                        &sort.input
                    }
                    Plan::Project(project) => {
                        self.columns = Some(project_inputs(&project.expressions));
                        &project.input
                    }
                    Plan::Aggregate(aggregate) => {
                        self.consumes_input();
                        self.columns = Some(aggregate_columns(aggregate));
                        &aggregate.input
                    }
                    Plan::Window(window) => {
                        self.columns = Some(window_columns(window, self.columns.as_ref()));
                        &window.input
                    }
                    Plan::Pipeline(pipeline) => {
                        for stage in pipeline.stages.iter().rev() {
                            match stage {
                                Stage::Limit { count, .. } => self.limit(*count)?,
                                Stage::ApplicationBatch(_) => return None,
                                _ => pipeline_columns(stage, &mut self.columns),
                            }
                        }
                        &pipeline.input
                    }
                    _ => return None,
                };
        }
    }
}

/// Keep name resolution, reader hints and pruning on the same Vortex
/// dependencies. Pass-through fields are resolved before outer demand can
/// remove them. Partition, ordering and measure fields always drive the window.
pub(super) fn window_inputs<'a>(
    window: &'a Window,
    required: Option<&'a Columns>,
) -> impl Iterator<Item = &'a ColumnRef> {
    let columns = window
        .columns
        .iter()
        .filter(move |column| required.is_none_or(|names| names.contains(column.as_str())));
    // Match SQL diagnostics when more than one reference is invalid.
    let dependencies = window.expressions.iter().flat_map(|expression| {
        let source = match &expression.function {
            NativeWindowFunction::Lag { column, .. }
            | NativeWindowFunction::Lead { column, .. }
            | NativeWindowFunction::Fill { column, .. } => Some(column),
            _ => None,
        };
        let frame = match &expression.function {
            NativeWindowFunction::Framed(function) => Some(function),
            _ => None,
        };
        expression
            .partition_by
            .iter()
            .chain(expression.order_by.iter().map(|key| &key.column))
            .chain(source)
            .chain(frame.into_iter().flat_map(FrameFunction::input_columns))
    });
    dependencies.chain(columns)
}

fn window_columns(window: &Window, required: Option<&Columns>) -> Columns {
    window_inputs(window, required)
        .map(|column| column.as_str().to_owned())
        .collect()
}

/// SQL supplies a namespace of possible join outputs. A typed join supplies
/// its SELECT list. Carry the latter as relational references to the join's
/// own output slots until backward demand reaches that declaration. This
/// keeps validation in the native join binder even after a later projection.
pub(crate) fn project_join_outputs(plan: &mut Plan) -> NativeResult<&mut Plan> {
    let Some(columns) = join_columns(plan) else {
        return Ok(plan);
    };
    let expressions = columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let binding = ExprId::new(format!("join.output.{index}"))?;
            Ok((
                column.output_column.clone(),
                Expression::new(binding.clone(), ExpressionKind::RelationalValue { binding }),
            ))
        })
        .collect::<NativeResult<_>>()?;
    let input = std::mem::replace(plan, Plan::Input(usize::MAX));
    *plan = Plan::Project(Box::new(Project { input, expressions }));
    let Plan::Project(node) = plan else {
        unreachable!("explicit join projection")
    };
    Ok(&mut node.input)
}

/// A join declaration gives us both the input field and its published
/// output. Carry a short name only for an actual qualification of that
/// field. An arbitrary dotted rename has no such binding.
pub(crate) fn join_names(mut plan: &Plan) -> Option<super::BTreeMap<String, String>> {
    while let Plan::Materialized(input) = plan {
        plan = input;
    }
    let fields = join_columns(plan)?;
    let mut names = super::BTreeMap::new();
    for field in fields {
        if let Some((qualifier, leaf)) = field.output_column.split_once('.')
            && !qualifier.is_empty()
            && leaf == field.column.as_str()
        {
            names.insert(field.output_column.clone(), leaf.to_owned());
        }
    }
    Some(names)
}

fn join_columns(plan: &Plan) -> Option<&[JoinColumn]> {
    match plan {
        Plan::Join(join) => Some(&join.columns),
        Plan::AsOfJoin(join) => Some(&join.columns),
        _ => None,
    }
}

/// Authored typed expressions cannot contain unresolved relational values.
/// SQL resolves its scalar bindings before pruning. Only these direct slots
/// with the complete declared names and order denote the join's own list.
pub(crate) fn declared_join_outputs(input: &Plan, items: &[(String, Expression)]) -> bool {
    let Some(columns) = join_columns(input) else {
        return false;
    };
    items.len() == columns.len()
        && items.iter().zip(columns).all(|((name, expr), column)| {
            name == &column.output_column
                && matches!(&expr.kind, ExpressionKind::RelationalValue { binding } if binding == &expr.id)
        })
}

impl Lowerer<'_, '_> {
    pub(super) fn prune(
        &mut self,
        plan: &mut Plan,
        required: Option<Columns>,
        outer: &mut Columns,
    ) -> NativeResult<()> {
        self.prune_at(plan, required, outer, 0)
    }

    #[allow(clippy::too_many_lines)] // Exhaustive demand transfer for the native operator variants.
    fn prune_at(
        &mut self,
        plan: &mut Plan,
        mut required: Option<Columns>,
        outer: &mut Columns,
        depth: usize,
    ) -> NativeResult<()> {
        if depth > 24 {
            return Err(unsupported_sql_error(
                "native relational plan exceeds 24 levels",
            ));
        }
        // Consume the selection here. A join already publishes these fields
        // in order, so the scope must cost neither a physical projection nor
        // an extra recursive level. Real projects keep ordinary validation.
        if let Plan::Project(node) = plan
            && declared_join_outputs(&node.input, &node.expressions)
        {
            *plan = std::mem::replace(&mut node.input, Plan::Input(usize::MAX));
            required = None;
        }
        match plan {
            Plan::Input(_) => Err(unsupported_sql_error(
                "native declaration input must be bound before SQL pruning",
            )),
            Plan::ExecutionResult(_)
            | Plan::DeferredSubquery(_)
            | Plan::Materialized(_)
            | Plan::Recursive(_)
            | Plan::RecursiveInput(_) => Ok(()),
            Plan::Scan(scan) => {
                if let Some(mut required) = required {
                    // Native batches retain a row-bearing field even for COUNT(*)
                    // or literal-only EXISTS; no input row count is fabricated.
                    if required.is_empty() {
                        let columns = self.schemas.source_columns(&scan.source_uri)?;
                        let Some(first) = columns.first() else {
                            // Leave the unprojected cardinality declaration
                            // intact. The native binder admits only an exact
                            // footer count for a scalar Vortex root.
                            return Ok(());
                        };
                        required.insert(first.clone());
                    }
                    if matches!(&scan.projection, ProjectionRequest::All) {
                        let columns = self.schemas.source_columns(&scan.source_uri)?;
                        if required.len() == columns.len()
                            && columns.iter().all(|column| required.contains(column))
                        {
                            // No column is removed. Preserve the source's field
                            // order so an identity SELECT stays identical when
                            // the native binder validates and normalizes it.
                            return Ok(());
                        }
                    }
                    scan.projection = ProjectionRequest::Columns(
                        required
                            .into_iter()
                            .map(ColumnRef::new)
                            .collect::<NativeResult<_>>()?,
                    );
                }
                Ok(())
            }
            Plan::Project(project) => {
                // Do not remove an explicitly written expression: all its names,
                // types and supported operations still require native admission.
                let needed = project_inputs(&project.expressions);
                self.prune_at(&mut project.input, Some(needed), outer, depth + 1)
            }
            Plan::Filter(filter) => {
                add_expression(&mut required, &filter.predicate);
                self.prune_at(&mut filter.input, required, outer, depth + 1)
            }
            Plan::Sort(sort) => {
                sort_columns(sort, &mut required);
                self.prune_at(&mut sort.input, required, outer, depth + 1)
            }
            Plan::Limit(limit) => self.prune_at(&mut limit.input, required, outer, depth + 1),
            Plan::Pipeline(pipeline) => {
                if let Some(Stage::Project(items)) = pipeline.stages.first()
                    && declared_join_outputs(&pipeline.input, items)
                {
                    // Compaction may put the same declaration at the start
                    // of a flat chain. Its output list fixes input demand.
                    self.cancellation.check()?;
                    pipeline.stages.remove(0);
                    required = None;
                } else {
                    for stage in pipeline.stages.iter().rev() {
                        self.cancellation.check()?;
                        pipeline_columns(stage, &mut required);
                    }
                }
                self.prune_at(&mut pipeline.input, required, outer, depth + 1)
            }
            Plan::Unary(unary) => {
                // Deduplication identity, rewrite dependencies and weight/reshape
                // inputs remain complete even when a later SELECT drops fields.
                self.prune_at(&mut unary.input, None, outer, depth + 1)
            }
            Plan::GapFill(fill) => {
                // Gap filling expands rows; keep complete input rows and leave
                // predicates, projections, and limits above the expansion.
                self.prune_at(&mut fill.input, None, outer, depth + 1)
            }
            Plan::Aggregate(aggregate) => {
                let needed = aggregate_columns(aggregate);
                self.prune_at(&mut aggregate.input, Some(needed), outer, depth + 1)
            }
            Plan::Join(join) => self.prune_join(join, required.as_ref(), outer, depth),
            Plan::AsOfJoin(join) => self.prune_asof(join, required.as_ref(), outer, depth),
            Plan::Set(set) => {
                // DISTINCT/INTERSECT/EXCEPT compare complete rows; pruning a set
                // key because a later projection drops it would change results.
                self.prune_at(&mut set.left, None, outer, depth + 1)?;
                self.prune_at(&mut set.right, None, outer, depth + 1)
            }
            Plan::Window(window) => self.prune_window(window, required.as_ref(), outer, depth),
            Plan::Subquery(query) => self.prune_subquery(query, required, outer, false, depth),
            Plan::CorrelatedSubquery(query) => {
                self.prune_subquery(query, required, outer, true, depth)
            }
            Plan::Outer => {
                outer.extend(required.ok_or_else(|| {
                    unsupported_sql_error(
                        "native outer-row projection requires explicit column demand",
                    )
                })?);
                Ok(())
            }
        }
    }

    fn prune_window(
        &mut self,
        window: &mut Window,
        required: Option<&Columns>,
        outer: &mut Columns,
        depth: usize,
    ) -> NativeResult<()> {
        if let Some(required) = required {
            window
                .columns
                .retain(|column| required.contains(column.as_str()));
        }
        let needed = window_columns(window, None);
        self.prune_at(&mut window.input, Some(needed), outer, depth + 1)
    }

    fn prune_asof(
        &mut self,
        join: &mut AsOfJoin,
        required: Option<&Columns>,
        outer: &mut Columns,
        depth: usize,
    ) -> NativeResult<()> {
        let keys = join.by.iter().chain(std::iter::once(&join.on));
        let (left, mut right) = join_demand(&mut join.columns, required, keys);
        require_valid_from(&mut right, join);
        self.prune_at(&mut join.left, Some(left), outer, depth + 1)?;
        self.prune_at(&mut join.right, Some(right), outer, depth + 1)
    }

    fn prune_join(
        &mut self,
        join: &mut Join,
        required: Option<&Columns>,
        outer: &mut Columns,
        depth: usize,
    ) -> NativeResult<()> {
        let mut inputs = join_demand(&mut join.columns, required, join.keys.iter());
        condition_columns(&mut inputs, join.condition.as_ref())?;
        let (left, right) = inputs;
        self.prune_at(&mut join.left, Some(left), outer, depth + 1)?;
        self.prune_at(&mut join.right, Some(right), outer, depth + 1)
    }

    fn prune_subquery(
        &mut self,
        query: &mut Subquery,
        mut required: Option<Columns>,
        outer: &mut Columns,
        parameterized: bool,
        depth: usize,
    ) -> NativeResult<()> {
        if matches!(query.relation, Plan::DeferredSubquery(_)) {
            // The inner tree binds after discovery for each parameter. Keep its
            // entire declared outer schema; pruning it here would invalidate
            // names captured by that deferred declaration.
            return self.prune_at(&mut query.input, None, outer, depth + 1);
        }
        let mut relation = Columns::new();
        let mut input = Columns::new();
        if let Some(guard) = &query.evaluation_guard {
            input.extend(expression_source_columns(guard));
        }
        let keys = match &query.kind {
            SubqueryKind::In { columns } => columns.as_slice(),
            SubqueryKind::Quantified { columns, .. } => std::slice::from_ref(columns),
            SubqueryKind::Exists | SubqueryKind::Scalar => &[],
        };
        for key in keys.iter().chain(&query.correlation) {
            input.insert(key.left.as_str().to_owned());
            relation.insert(key.right.as_str().to_owned());
        }
        let mut scoped_outer = Columns::new();
        self.prune_at(
            &mut query.relation,
            if matches!(query.kind, SubqueryKind::Scalar) {
                None
            } else {
                Some(relation)
            },
            &mut scoped_outer,
            depth + 1,
        )?;
        if parameterized {
            input.extend(scoped_outer);
        } else {
            outer.extend(scoped_outer);
        }
        if let Some(required) = &mut required {
            required.remove(&query.output_column);
            required.extend(input);
        }
        self.prune_at(&mut query.input, required, outer, depth + 1)
    }
}

/// Transfer both kinds of join through the same field and row-carrier rules.
/// Keys stay mandatory even if the output list contains neither input key.
fn require_valid_from(right: &mut Columns, join: &AsOfJoin) {
    if let Some(column) = &join.right_valid_from {
        right.insert(column.as_str().to_owned());
    }
}

fn join_demand<'a>(
    columns: &mut Vec<JoinColumn>,
    required: Option<&Columns>,
    keys: impl Iterator<Item = &'a JoinKey>,
) -> (Columns, Columns) {
    if let Some(required) = required {
        let row_field = columns.first().cloned();
        columns.retain(|column| required.contains(&column.output_column));
        if columns.is_empty() {
            columns.extend(row_field);
        }
    }
    join_inputs(columns, keys)
}

fn condition_columns(
    (left, right): &mut (Columns, Columns),
    condition: Option<&Expression>,
) -> NativeResult<()> {
    if let Some(condition) = condition {
        for name in expression_source_columns(condition) {
            if let Some(name) = name.strip_prefix("left.") {
                left.insert(name.to_owned());
            } else if let Some(name) = name.strip_prefix("right.") {
                right.insert(name.to_owned());
            } else {
                return Err(unsupported_sql_error(
                    "native JOIN ON column has no input side",
                ));
            }
        }
    }
    Ok(())
}

fn join_inputs<'a>(
    columns: &[JoinColumn],
    keys: impl Iterator<Item = &'a JoinKey>,
) -> (Columns, Columns) {
    let mut left = Columns::new();
    let mut right = Columns::new();
    for key in keys {
        left.insert(key.left.as_str().to_owned());
        right.insert(key.right.as_str().to_owned());
    }
    for column in columns {
        let needed = match column.side {
            Side::Left => &mut left,
            Side::Right => &mut right,
        };
        needed.insert(column.column.as_str().to_owned());
    }
    (left, right)
}

fn pipeline_columns(stage: &Stage, required: &mut Option<Columns>) {
    match stage {
        Stage::Project(expressions) => {
            *required = Some(project_inputs(expressions));
        }
        Stage::Filter(predicate) => add_expression(required, predicate),
        // The complete declared input is observable by application code. Output
        // names and a downstream range cannot prove narrower callback demand.
        Stage::ApplicationBatch(_) => *required = None,
        Stage::Observe(observation) => {
            if observation.projection.is_empty() {
                if let Some(required) = required {
                    required.extend(
                        observation
                            .measures
                            .iter()
                            .flat_map(shardloom_vortex::VortexSimpleAggregateMeasure::input_columns)
                            .map(|column| column.as_str().to_owned()),
                    );
                }
            } else {
                for (_, expression) in &observation.projection {
                    add_expression(required, expression);
                }
            }
        }
        Stage::Limit { .. } => {}
    }
}

fn add_expression(required: &mut Option<Columns>, expression: &Expression) {
    if let Some(required) = required {
        required.extend(expression_source_columns(expression));
    }
}
