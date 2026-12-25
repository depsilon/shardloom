//! Owned declarations of the existing typed IR. This layer only binds sources;
//! expression, operator and storage semantics remain in the shared native engine.

use super::super::resident_sql::FileAggregateNames;
use super::{
    CancellationToken, DatasetUri, ExecutionResources, PreparedVortexRelational,
    ResidentVortexSession, Result, SqlSourceBinding, failed, register_sources, resident_relational,
    sql_request, validate_sql_spill,
};
use crate::sql_local_source_runtime::native_relational::{
    BoundRelations, Lowered, LoweringMemo, NativeSqlDeclaration, NativeSqlLowering,
    ParsedRelationLeaf, ResolvedSources, inherited_names, join_names, observation_plan,
    project_join_outputs, prune_bound_plan,
};
use shardloom_vortex::relational_query::{
    NATIVE_RECURSION_LIMIT, VortexRelationalPlan as Plan, VortexRelationalScan,
};
use std::{collections::BTreeMap, fmt::Write as _, path::Path, sync::Arc};

#[path = "native_runtime_plan_expressions.rs"]
mod expressions;
#[path = "native_runtime_plan_lowering.rs"]
mod lowering;
#[cfg(test)]
#[path = "native_runtime_retained_tests.rs"]
mod retained_tests;

#[derive(Clone)]
enum Body {
    Typed(Arc<Plan>),
    Sql(Arc<NativeSqlDeclaration>),
}

/// An inert native relation declaration, retaining exactly the same typed tree
/// produced by SQL lowering. It never stores input rows or an external evaluator.
#[derive(Clone)]
pub struct NativeRelationDeclaration {
    identity: Arc<()>,
    body: Body,
    pub(crate) standalone_sql: bool,
    pub(in crate::public_workflow_route) file_names: Option<Arc<FileAggregateNames>>,
    inputs: BoundRelations,
    pub(crate) sources: BTreeMap<ParsedRelationLeaf, u8>,
    pub(crate) metadata_bytes: usize,
    pub(crate) dynamic: bool,
    pub(crate) outer: bool,
    depth: usize,
    recursive_depth: usize,
    observation_names: std::collections::BTreeSet<String>,
}

struct SqlSourceScope<'a> {
    candidates: Vec<&'a str>,
    shorthand: Option<&'a str>,
}

impl<'a> SqlSourceScope<'a> {
    fn resolve(
        &self,
        name: &str,
        syntax: Option<&shardloom_plan::sql_binder::SqlRoutingSyntax>,
    ) -> Result<&'a str> {
        if let Some(uri) = self.shorthand
            && syntax.is_some_and(|syntax| super::super::single_sql_identifier(syntax, name))
        {
            return Ok(uri);
        }
        super::resolve_sql_identifier(name, self.candidates.iter().copied())
    }
}

impl NativeRelationDeclaration {
    /// Optional columns by held leaf. Declared fields are checked in full
    /// before an ordinary scan can use any of these values. Repeated references
    /// contribute to the same projection, never to separate page owners.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(crate) fn suggested_columns(
        &self,
    ) -> BTreeMap<ParsedRelationLeaf, std::collections::BTreeSet<String>> {
        use crate::sql_local_source_runtime::native_relational::ProjectionHint;
        use shardloom_plan::ProjectionRequest;
        use std::collections::BTreeSet;
        // Counts in sources saturate at two. Bound work on a shared declaration
        // DAG independently of its number of distinct sources. Exhausting this
        // optional walk does not restrict execution of the actual declaration.
        const MAX_VISITS: usize = 256;
        let mut output: BTreeMap<_, (u8, Option<BTreeSet<String>>)> = BTreeMap::new();
        if self.dynamic || self.outer || self.sources.len() > 8 {
            return BTreeMap::new();
        }
        let mut suggest = |leaf, hint: ProjectionHint| {
            let (uses, names) = output.entry(leaf).or_insert((0, Some(BTreeSet::new())));
            *uses = (*uses + 1).min(2);
            if let (Some(columns), Some(requested)) = (names.as_mut(), hint.finish()) {
                columns.extend(requested);
            } else {
                *names = None;
            }
        };
        let mut pending = vec![(self, None, ProjectionHint::default())];
        let mut visits = 0;
        while let Some((node, next, mut hint)) = pending.pop() {
            visits += 1;
            if visits > MAX_VISITS || pending.len() >= MAX_VISITS {
                return BTreeMap::new();
            }
            let mut child = |index: usize, hint| {
                if let Some(input) = node.inputs.get(&index)
                    && pending.len() <= MAX_VISITS
                {
                    pending.push((input.as_ref(), None, hint));
                }
            };
            let typed = match (&node.body, next) {
                (_, Some(plan)) => plan,
                (Body::Typed(plan), None) => plan.as_ref(),
                (Body::Sql(sql), None) => {
                    sql.suggest_projection(hint, &mut suggest, child);
                    continue;
                }
            };
            let Some(branch) = hint.suggest_projection(typed) else {
                continue;
            };
            match branch {
                Plan::Scan(scan) => {
                    if let ProjectionRequest::Columns(columns) = &scan.projection {
                        hint.columns.get_or_insert_with(|| {
                            columns
                                .iter()
                                .map(|column| column.as_str().to_owned())
                                .collect()
                        });
                    }
                    suggest(lowering::leaf(&scan.source_uri), hint);
                }
                Plan::Input(slot) => child(*slot, hint),
                _ => {
                    if let Some(sides) = hint.branches(branch) {
                        pending.extend(sides.map(|(plan, side)| (node, Some(plan), side)));
                    }
                }
            }
        }
        output
            .into_iter()
            .filter_map(|(leaf, (uses, names))| {
                (self.sources.get(&leaf) == Some(&uses)).then_some((leaf, names?))
            })
            .collect()
    }

    /// Durable projections must account for every branch. Speculative reader
    /// hints above can be partial and source multiplicities saturate at two.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(super) fn explicit_file_columns(
        &self,
    ) -> Option<BTreeMap<ParsedRelationLeaf, std::collections::BTreeSet<String>>> {
        let Body::Sql(sql) = &self.body else {
            return None;
        };
        if !self.standalone_sql || !self.inputs.is_empty() || self.dynamic || self.outer {
            return None;
        }
        let mut columns = BTreeMap::<_, std::collections::BTreeSet<_>>::new();
        let mut whole = std::collections::BTreeSet::new();
        let mut has_input = false;
        let complete = sql.suggest_projection(
            crate::sql_local_source_runtime::native_relational::ProjectionHint::default(),
            |leaf, hint| match hint.columns {
                Some(names) => columns.entry(leaf).or_default().extend(names),
                None => {
                    whole.insert(leaf);
                }
            },
            |_, _| has_input = true,
        );
        columns.retain(|leaf, _| !whole.contains(leaf));
        (complete && !has_input).then_some(columns)
    }

    /// Evidence counts distinct source references, regardless of quoting.
    pub(crate) fn source_count(&self) -> usize {
        let mut previous = None;
        let mut count = 0;
        for leaf in self.sources.keys() {
            if previous != Some(&leaf.reference) {
                count += 1;
                previous = Some(&leaf.reference);
            }
        }
        count
    }

    /// Inspect the shared named-parameter contract without binding or executing.
    /// # Errors
    /// Rejects malformed quoting, parameter names and positional placeholders.
    pub fn parameter_names(raw: &str) -> Result<Vec<String>> {
        NativeSqlDeclaration::parameter_names(raw)
    }

    /// Wrap an existing typed plan without inspecting a source. Recursive depth
    /// uses the existing binder guard; total node count is not a workload limit.
    /// # Errors
    /// Rejects execution-scoped references, recursive depth and size overflow.
    pub fn new(plan: Plan) -> Result<Self> {
        Self::compose(plan, Vec::new())
    }

    /// Compose one typed operator template over immutable child declarations.
    /// Input slots are local to this template. Construction does not copy child
    /// trees, inspect sources, or retain execution state.
    /// # Errors
    /// Rejects unbound slots, execution-scoped references and metadata overflow.
    pub fn compose(plan: Plan, inputs: Vec<Arc<Self>>) -> Result<Self> {
        let mut plan = plan.compact_streaming();
        let mut inputs = inputs.into_iter().enumerate().collect::<BoundRelations>();
        let mut inspection = PlanInspection::default();
        let depth = inspect(&plan, &inputs, 0, &mut inspection)?;
        let PlanInspection {
            used_inputs,
            sources,
            mut nodes,
            dynamic,
            child_bytes,
            observation_names,
        } = inspection;
        inputs.retain(|index, _| used_inputs.contains(index));
        let outer = inputs.values().any(|input| input.outer);
        let recursive_depth = recursive_depth(&plan, &inputs)?;
        expressions::visit(&mut plan, &mut nodes)?;
        // Counting formatting writes only a byte count, never a rendered plan.
        // The allowance covers descriptor containers and overlapping lowering
        // copies, separately from the binder's actual native state reservations.
        let mut description = CountBytes(0);
        write!(&mut description, "{plan:?}")
            .map_err(|_| failed("native plan metadata size overflow"))?;
        let metadata_bytes = description
            .0
            .checked_mul(8)
            .and_then(|bytes| nodes.checked_mul(4096).and_then(|n| bytes.checked_add(n)))
            .and_then(|bytes| bytes.checked_add(child_bytes))
            .ok_or_else(|| failed("native plan metadata size overflow"))?;
        Ok(Self {
            identity: Arc::default(),
            body: Body::Typed(Arc::new(plan)),
            standalone_sql: false,
            file_names: None,
            inputs,
            sources,
            metadata_bytes,
            dynamic,
            outer,
            depth,
            recursive_depth,
            observation_names,
        })
    }

    /// Parse SQL and snapshot its named relation inputs without inspecting data.
    /// Names bind syntax nodes, with case-insensitive ordinary identifiers and
    /// lexical WITH scopes. Repeated references share declarations, not results.
    /// # Errors
    /// Rejects malformed/duplicate names, unsupported SQL and metadata overflow.
    pub fn sql(raw: &str, relations: Vec<(String, Arc<Self>)>) -> Result<Self> {
        Self::sql_with_parameters(raw, relations, BTreeMap::new())
    }

    /// Bind exact named scalar values into a new immutable SQL declaration.
    /// Parameter names are case-sensitive; values never represent identifiers
    /// or relations. Every action uses fresh parameter-sensitive native state.
    /// # Errors
    /// Rejects missing, extra or malformed parameters and unsupported SQL/types.
    pub fn sql_with_parameters(
        raw: &str,
        relations: Vec<(String, Arc<Self>)>,
        parameters: BTreeMap<String, shardloom_core::ScalarValue>,
    ) -> Result<Self> {
        let parameters = parameters
            .into_iter()
            .map(|(name, value)| {
                Ok((
                    name.clone(),
                    shardloom_core::Expression::literal(
                        shardloom_core::ExprId::new(format!("parameter.{name}"))?,
                        value,
                    ),
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        Self::sql_with_bound_parameters(raw, relations, parameters)
    }

    /// Bind scalar literal nodes with optional explicit checked type casts.
    /// This preserves typed nulls and exact declared decimal/unsigned types.
    /// # Errors
    /// Rejects arbitrary expressions/identifiers as parameters, invalid names,
    /// unsupported SQL and metadata overflow. Execution never evaluates a host
    /// callback to produce a parameter value.
    pub fn sql_with_bound_parameters(
        raw: &str,
        relations: Vec<(String, Arc<Self>)>,
        parameters: BTreeMap<String, shardloom_core::Expression>,
    ) -> Result<Self> {
        Self::bind_sql(raw, relations, parameters, None, None)
    }

    /// Bind explicit source names in this statement's lexical scope. A child
    /// retains its own file identity when two plans use the same table name.
    /// # Errors
    /// Rejects unresolved or ambiguous names before opening files or producers,
    /// in addition to the ordinary SQL and parameter admission checks.
    pub fn sql_with_named_sources<'a>(
        raw: &str,
        relations: Vec<(String, Arc<Self>)>,
        parameters: BTreeMap<String, shardloom_core::Expression>,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        let names = SqlSourceScope {
            candidates: names.into_iter().collect(),
            shorthand: None,
        };
        Self::bind_sql(raw, relations, parameters, None, Some(&names))
    }

    pub(in crate::public_workflow_route) fn routed_sql(
        raw: &str,
        route: &mut shardloom_plan::sql_binder::SqlRoutingSyntax,
        request: Option<&super::super::PublicWorkflowRouteRequest>,
    ) -> Result<Self> {
        let names = request.map(|request| SqlSourceScope {
            candidates: request
                .input_uri
                .as_deref()
                .into_iter()
                .chain(request.source_bindings.keys().map(String::as_str))
                .collect(),
            shorthand: request.single_input_shorthand(),
        });
        Self::bind_sql(
            raw,
            Vec::new(),
            BTreeMap::new(),
            Some(route),
            names.as_ref(),
        )
    }

    fn bind_sql(
        raw: &str,
        relations: Vec<(String, Arc<Self>)>,
        parameters: BTreeMap<String, shardloom_core::Expression>,
        route: Option<&mut shardloom_plan::sql_binder::SqlRoutingSyntax>,
        source_names: Option<&SqlSourceScope<'_>>,
    ) -> Result<Self> {
        let has_parameters = !parameters.is_empty();
        // An embedded SQL declaration has no command to request route syntax.
        // Unnamed file measures can still need their original projection. Keep
        // it from this parse only when a function call is possible.
        let mut file_syntax = shardloom_plan::sql_binder::SqlRoutingSyntax::default();
        let mut route =
            route.or_else(|| (!has_parameters && raw.contains('(')).then_some(&mut file_syntax));
        let mut parameter_bytes = CountBytes(0);
        for value in parameters.values() {
            expressions::parameter(value, 0)?;
        }
        write!(&mut parameter_bytes, "{parameters:?}")
            .map_err(|_| failed("parameter metadata size overflow"))?;
        let mut sql =
            NativeSqlDeclaration::bind(raw, &relations, parameters, route.as_deref_mut())?;
        if let Some(names) = source_names {
            sql.bind_sources(|name| names.resolve(name, route.as_deref()))?;
        }
        // An unrelated catalog entry must not change output names or relax
        // the binding rules for a standalone statement.
        let standalone = sql.input_uses.is_empty() && !has_parameters;
        let inputs = relations
            .into_iter()
            .enumerate()
            .filter(|(index, _)| sql.input_uses.contains_key(index))
            .map(|(index, (_, input))| (index, input))
            .collect::<BoundRelations>();
        sql.validate_inputs(&inputs)?;
        let outer = sql.references_outer(&inputs)?;
        let mut metadata_bytes = parameter_bytes
            .0
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(sql.metadata_bytes))
            .ok_or_else(|| failed("parameter metadata size overflow"))?;
        let mut sources = sql.sources.clone();
        let mut dynamic = sql.dynamic;
        let mut depth = sql.depth;
        let mut recursive_depth = sql.recursive_depth;
        let mut observation_names = std::collections::BTreeSet::new();
        for (&index, &uses) in &sql.input_uses {
            let child = &inputs[&index];
            for name in &child.observation_names {
                if uses != 1 || !observation_names.insert(name.clone()) {
                    return Err(failed(
                        "observation names must be unique across the complete action",
                    ));
                }
            }
            metadata_bytes = child
                .metadata_bytes
                .checked_mul(uses)
                .and_then(|bytes| bytes.checked_add(metadata_bytes))
                .ok_or_else(|| failed("native plan metadata size overflow"))?;
            for (source, &count) in &child.sources {
                let total = sources.entry(source.clone()).or_default();
                *total = (*total + count * (u8::from(uses > 0) + u8::from(uses > 1))).min(2);
            }
            dynamic |= child.dynamic;
            depth = depth.max(
                sql.depth
                    .checked_add(child.depth)
                    .ok_or_else(|| failed("native plan depth overflow"))?,
            );
            recursive_depth = recursive_depth.max(
                sql.recursive_depth
                    .checked_add(child.recursive_depth)
                    .ok_or_else(|| failed("native plan depth overflow"))?,
            );
        }
        let file_names =
            if !has_parameters && !dynamic && sources.len() == 1 && sql.has_unnamed_aggregate() {
                route
                    .and_then(|syntax| syntax.single_source.as_ref())
                    .and_then(FileAggregateNames::from_shape)
                    .map(Arc::new)
            } else {
                None
            };
        if file_names.is_some() {
            // Include the projection metadata and its transient bound copy.
            metadata_bytes = raw
                .len()
                .checked_mul(64)
                .and_then(|extra| metadata_bytes.checked_add(extra))
                .ok_or_else(|| failed("aggregate output metadata overflow"))?;
        }
        Ok(Self {
            identity: Arc::default(),
            body: Body::Sql(Arc::new(sql)),
            standalone_sql: standalone,
            file_names,
            inputs,
            sources,
            metadata_bytes,
            dynamic,
            outer,
            depth,
            recursive_depth,
            observation_names,
        })
    }

    /// Resolve file slots on a fresh standalone statement. The worker first
    /// authorizes the lexical leaves, then selects their admitted files.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(super) fn bind_file_slots<'a>(
        mut self,
        original_native_file: bool,
        resolve: impl Fn(&ParsedRelationLeaf) -> Result<&'a str>,
    ) -> Result<Self> {
        let Body::Sql(sql) = &mut self.body else {
            return Err(failed("source slots require a SQL declaration"));
        };
        let sql = Arc::get_mut(sql)
            .filter(|_| self.standalone_sql && self.inputs.is_empty())
            .ok_or_else(|| failed("source slots require an unshared standalone declaration"))?;
        // Preparation changes storage, never the public names of an aggregate.
        if !original_native_file {
            self.file_names = None;
        }
        let before = sql.metadata_bytes;
        sql.bind_files(|leaf| resolve(leaf).map(Some))?;
        self.metadata_bytes = self
            .metadata_bytes
            .checked_add(sql.metadata_bytes - before)
            .ok_or_else(|| failed("source metadata size overflow"))?;
        self.sources.clone_from(&sql.sources);
        Ok(self)
    }

    /// Declare a native scan. File compatibility and collections are resolved
    /// through the same source adapter used by SQL after resource admission.
    /// # Errors
    /// Rejects invalid source references.
    pub fn scan(reference: &str) -> Result<Self> {
        Self::scan_projected(reference, shardloom_plan::ProjectionRequest::All)
    }

    pub(super) fn scan_projected(
        reference: &str,
        projection: shardloom_plan::ProjectionRequest,
    ) -> Result<Self> {
        Self::new(Plan::Scan(VortexRelationalScan {
            source_uri: DatasetUri::new(reference)?,
            projection,
            predicate: None,
        }))
    }

    /// Logical operator depth, computed without walking shared children.
    #[must_use]
    pub fn depth(&self) -> usize {
        self.depth
    }

    pub(crate) fn recursive_depth(&self) -> usize {
        self.recursive_depth
    }

    /// Bound input slots retained by this declaration. Unused supplied names
    /// retain neither declarations nor input owners.
    pub fn input_indices(&self) -> impl Iterator<Item = usize> + '_ {
        self.inputs.keys().copied()
    }

    /// Describe the bound declaration without opening a source or expanding a
    /// shared child. Multiplicity saturates at two, so count repeated sources,
    /// never inferred scans. Paths, parameter values and SQL stay private.
    #[must_use]
    pub fn declaration_fields(&self) -> BTreeMap<&'static str, String> {
        let repeated = self.sources.values().filter(|&&uses| uses > 1).count();
        BTreeMap::from([
            ("declaration_depth", self.depth.to_string()),
            ("bound_relation_count", self.inputs.len().to_string()),
            ("source_count", self.sources.len().to_string()),
            ("repeated_source_count", repeated.to_string()),
            ("data_dependent_schema", self.dynamic.to_string()),
            (
                "observation_count",
                self.observation_names.len().to_string(),
            ),
        ])
    }

    /// Reserve lowering metadata before a caller opens an input producer.
    /// # Errors
    /// Rejects excessive depth, cancellation and insufficient shared capacity.
    pub fn admit(
        &self,
        session: &ResidentVortexSession,
        cancellation: &CancellationToken,
    ) -> Result<shardloom_exec::live_memory::MemoryLease> {
        cancellation.check()?;
        if self.recursive_depth > NATIVE_RECURSION_LIMIT
            || self.dynamic && self.depth > NATIVE_RECURSION_LIMIT
        {
            return Err(failed("recursive plan exceeds 24 levels"));
        }
        session.reserve_input_scratch(
            u64::try_from(self.metadata_bytes).map_err(|_| failed("plan metadata overflow"))?,
        )
    }

    /// Apply an existing native unary operator to this relation. Options use
    /// the same bounded metadata grammar as SQL/DataFrame declarations: column
    /// lists for distinct/duplicates, a positive count for tail, and JSON for
    /// sample/rewrite/melt/rolling/explode/pivot. This performs no source I/O.
    /// # Errors
    /// Rejects unknown operations/options and excessive declaration depth.
    pub fn unary(
        self: &Arc<Self>,
        operation: &str,
        options: &str,
        keep: Option<&str>,
    ) -> Result<Self> {
        let request =
            crate::sql_local_source_runtime::native_unary_request(operation, options, keep)?;
        Self::compose(
            Plan::Unary(Box::new(
                shardloom_vortex::relational_query::VortexRelationalUnary {
                    input: Plan::Input(0),
                    request,
                },
            )),
            vec![Arc::clone(self)],
        )
    }

    /// Capture an explicitly admitted local application function at this exact
    /// relation position. Binding retains the declaration and does not run code.
    /// # Errors
    /// Rejects declaration depth and metadata overflow under ordinary admission.
    pub fn map_batches(
        self: &Arc<Self>,
        function: shardloom_vortex::application_batch::ApplicationBatchFunction,
    ) -> Result<Self> {
        Self::compose(Plan::Input(0).map_batches(function), vec![Arc::clone(self)])
    }

    /// Observe native scalar aggregates at this plan position without changing
    /// its rows or evaluating another query. Metrics use the shared SQL binder.
    /// # Errors
    /// Rejects non-aggregate expressions, distinct state, subqueries, invalid
    /// names and metadata overflow. Construction performs no input effects.
    pub fn observe(self: &Arc<Self>, name: &str, measures: &[String]) -> Result<Self> {
        Self::compose(observation_plan(name, measures)?, vec![Arc::clone(self)])
    }

    /// These templates consume exactly one occurrence of their parent. A
    /// dynamic result can flow into that occurrence without being replayed.
    fn direct_stage(&self) -> bool {
        let Body::Typed(template) = &self.body else {
            return false;
        };
        let input = match template.as_ref() {
            Plan::Project(node) => &node.input,
            Plan::Filter(node) => &node.input,
            Plan::Sort(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::Aggregate(node) => &node.input,
            Plan::Window(node) => &node.input,
            Plan::Unary(node) => &node.input,
            Plan::Pipeline(node)
                if matches!(
                    node.stages.as_slice(),
                    [shardloom_vortex::relational_query::VortexRelationalStage::Observe(_)]
                ) =>
            {
                &node.input
            }
            _ => return false,
        };
        matches!(input, Plan::Input(_))
    }

    /// Produce action-local operator descriptions only after the caller has
    /// reserved `metadata_bytes`. The explicit work stack also owns failure
    /// cleanup; composing a long declaration does not grow the call stack.
    fn instantiate(
        &self,
        lower_sql: &mut impl FnMut(&Self, Option<&Plan>) -> Result<Plan>,
        cancellation: &CancellationToken,
        lowered_input: Option<(usize, &Lowered)>,
        template: Option<&Plan>,
    ) -> Result<Plan> {
        let template = match template {
            Some(template) => template,
            None => match &self.body {
                Body::Typed(template) => template.as_ref(),
                Body::Sql(_) => return lower_sql(self, None),
            },
        };
        let mut plan = template.clone();
        if let Some((_, input)) = lowered_input
            && self.direct_stage()
        {
            input.resolve_typed_stage(&mut plan)?;
        }
        let mut pending = vec![(&mut plan, self)];
        while let Some((node, declaration)) = pending.pop() {
            cancellation.check()?;
            let node = project_join_outputs(node)?;
            match node {
                Plan::Input(index) => {
                    if let Some((slot, lowered)) = lowered_input
                        && *index == slot
                        && std::ptr::eq(declaration, self)
                    {
                        *node = lowered.plan.clone();
                        continue;
                    }
                    let input = declaration
                        .inputs
                        .get(index)
                        .ok_or_else(|| failed("native declaration input is not bound"))?;
                    // A composed stage needs the same parent namespace under a
                    // branch as at the root. Keep deep children compact too.
                    if input.depth > 12 || !input.outer && input.direct_stage() {
                        *node = lower_sql(input, None)?;
                        continue;
                    }
                    match &input.body {
                        Body::Typed(template) => {
                            *node = template.as_ref().clone();
                            pending.push((node, input.as_ref()));
                        }
                        Body::Sql(_) => *node = lower_sql(input, None)?,
                    }
                }
                Plan::Project(node) => pending.push((&mut node.input, declaration)),
                Plan::Filter(node) => pending.push((&mut node.input, declaration)),
                Plan::Sort(node) => pending.push((&mut node.input, declaration)),
                Plan::Limit(node) => pending.push((&mut node.input, declaration)),
                Plan::Pipeline(node) => pending.push((&mut node.input, declaration)),
                Plan::Aggregate(node) => pending.push((&mut node.input, declaration)),
                Plan::Window(node) => pending.push((&mut node.input, declaration)),
                Plan::GapFill(node) => pending.push((&mut node.input, declaration)),
                Plan::Unary(node) => pending.push((&mut node.input, declaration)),
                Plan::Join(node) => {
                    pending.push((&mut node.right, declaration));
                    pending.push((&mut node.left, declaration));
                }
                Plan::AsOfJoin(node) => {
                    pending.push((&mut node.right, declaration));
                    pending.push((&mut node.left, declaration));
                }
                Plan::Set(node) => {
                    pending.push((&mut node.right, declaration));
                    pending.push((&mut node.left, declaration));
                }
                Plan::Subquery(node) | Plan::CorrelatedSubquery(node) => {
                    pending.push((&mut node.relation, declaration));
                    pending.push((&mut node.input, declaration));
                }
                Plan::Materialized(_) | Plan::Recursive(_) => {
                    *node = lower_sql(declaration, Some(node))?;
                }
                Plan::Scan(_) | Plan::Outer | Plan::RecursiveInput(_) => {}
                Plan::ExecutionResult(_) | Plan::DeferredSubquery(_) => {
                    return Err(failed(
                        "execution-scoped relation is not a reusable declaration",
                    ));
                }
            }
        }
        Ok(plan.compact_streaming())
    }

    pub(crate) fn lower(
        &self,
        schemas: &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<'_>,
        sources: &Arc<ResolvedSources>,
        cancellation: &CancellationToken,
    ) -> Result<Lowered> {
        let mut memo = LoweringMemo::new(schemas)?;
        self.lower_with_outer(schemas, sources, cancellation, None, &mut memo)
    }

    pub(crate) fn lower_with_outer(
        &self,
        schemas: &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<'_>,
        sources: &Arc<ResolvedSources>,
        cancellation: &CancellationToken,
        outer: Option<&[String]>,
        memo: &mut LoweringMemo,
    ) -> Result<Lowered> {
        let mut current = self;
        let mut pending = Vec::new();
        loop {
            cancellation.check()?;
            if current.inputs.len() != 1 {
                break;
            }
            let (&index, child) = current.inputs.first_key_value().expect("one input");
            // Correlated children must acquire scope at use. A dynamic child
            // can pass its resolved columns only to a single consumer.
            if child.outer || child.dynamic && !current.direct_stage() {
                break;
            }
            pending.push((current, index));
            current = child;
        }
        let mut lowered = current.lower_one(schemas, sources, cancellation, outer, None, memo)?;
        for (parent, index) in pending.into_iter().rev() {
            cancellation.check()?;
            lowered = parent.lower_one(
                schemas,
                sources,
                cancellation,
                outer,
                Some((index, lowered)),
                memo,
            )?;
        }
        Ok(lowered)
    }

    fn lower_one(
        &self,
        schemas: &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<'_>,
        sources: &Arc<ResolvedSources>,
        cancellation: &CancellationToken,
        outer: Option<&[String]>,
        lowered_input: Option<(usize, Lowered)>,
        memo: &mut LoweringMemo,
    ) -> Result<Lowered> {
        cancellation.check()?;
        if let Body::Sql(sql) = &self.body {
            let aliases = if let Some(names) = &self.file_names
                && (self.standalone_sql
                    || lowered_input
                        .as_ref()
                        .is_some_and(|(_, input)| input.preserves_file_fields()))
                && let Some(leaf) = self.sources.keys().next()
                && let Some(uri) = sources.get(leaf).and_then(|source| source.native_file())
            {
                names.bind(uri, schemas)?
            } else {
                Vec::new()
            };
            return sql.lower(
                schemas,
                cancellation,
                NativeSqlLowering {
                    aliases,
                    sources: sources.clone(),
                    inputs: self.inputs.clone(),
                    declaration_bytes: self.metadata_bytes,
                    outer: outer.map(<[String]>::to_vec),
                    lowered_input,
                },
                memo,
            );
        }
        self.lower_typed(
            None,
            schemas,
            sources,
            cancellation,
            outer,
            lowered_input
                .as_ref()
                .map(|(index, lowered)| (*index, lowered)),
            memo,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn lower_typed(
        &self,
        template: Option<&Plan>,
        schemas: &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<'_>,
        sources: &Arc<ResolvedSources>,
        cancellation: &CancellationToken,
        outer: Option<&[String]>,
        lowered_input: Option<(usize, &Lowered)>,
        memo: &mut LoweringMemo,
    ) -> Result<Lowered> {
        let mut lower_sql = |declaration: &Self, shared: Option<&Plan>| {
            match shared {
                Some(plan) => declaration.lower_shared(
                    plan,
                    schemas,
                    sources,
                    cancellation,
                    outer,
                    lowered_input.filter(|_| std::ptr::eq(declaration, self)),
                    memo,
                ),
                None => declaration.lower_with_outer(schemas, sources, cancellation, outer, memo),
            }
            .map(|result| result.plan)
        };
        let mut plan = self.instantiate(&mut lower_sql, cancellation, lowered_input, template)?;
        lowering::rebind(&mut plan, sources, schemas, cancellation)?;
        if template.is_some() {
            // Retained and recursive definitions are immutable once published.
            // Resolve their own output scopes before sealing them, as in SQL.
            prune_bound_plan(&mut plan, schemas, cancellation)?;
        }
        let columns = lowering::columns(&mut plan, schemas, cancellation)?;
        let implicit_names = if let Body::Typed(root) = &self.body {
            let declaration = template.unwrap_or(root);
            if let Some(names) = join_names(declaration) {
                names
            } else if let Some((slot, input)) = lowered_input {
                inherited_names(&input.implicit_names, &columns, |name| {
                    lowering::preserves_name(declaration, slot, name)
                })
            } else {
                BTreeMap::new()
            }
        } else {
            BTreeMap::new()
        };
        Ok(Lowered {
            plan,
            columns,
            implicit_names,
            qualifiers: BTreeMap::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn lower_shared(
        &self,
        plan: &Plan,
        schemas: &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<'_>,
        sources: &Arc<ResolvedSources>,
        cancellation: &CancellationToken,
        outer: Option<&[String]>,
        lowered_input: Option<(usize, &Lowered)>,
        memo: &mut LoweringMemo,
    ) -> Result<Lowered> {
        if outer.is_some() {
            return Err(failed(
                "retained definitions do not admit parameter-dependent lowering",
            ));
        }
        let (position, kind) = match plan {
            Plan::Materialized(input) => (Arc::as_ptr(input) as usize, 1),
            Plan::Recursive(input) => (Arc::as_ptr(input) as usize, 2),
            _ => {
                return Err(failed(
                    "shared lowering requires a retained native definition",
                ));
            }
        };
        if let Some(lowered) = memo.get(&self.identity, position, kind) {
            return Ok(lowered);
        }
        let lowered = match plan {
            Plan::Materialized(input) => {
                let mut lowered = self.lower_typed(
                    Some(input),
                    schemas,
                    sources,
                    cancellation,
                    None,
                    lowered_input,
                    memo,
                )?;
                lowered.plan = Plan::Materialized(Arc::new(lowered.plan.compact_streaming()));
                lowered
            }
            Plan::Recursive(input) => {
                let anchor = self.lower_typed(
                    Some(&input.anchor),
                    schemas,
                    sources,
                    cancellation,
                    None,
                    lowered_input,
                    memo,
                )?;
                let step = self.lower_typed(
                    Some(&input.step),
                    schemas,
                    sources,
                    cancellation,
                    None,
                    lowered_input,
                    memo,
                )?;
                Lowered {
                    plan: Plan::Recursive(Arc::new(
                        shardloom_vortex::relational_query::VortexRelationalRecursive {
                            identity: input.identity.clone(),
                            anchor: anchor.plan.compact_streaming(),
                            step: step.plan.compact_streaming(),
                            distinct: input.distinct,
                        },
                    )),
                    columns: anchor.columns,
                    implicit_names: anchor.implicit_names,
                    qualifiers: BTreeMap::new(),
                }
            }
            _ => unreachable!("retained variant checked above"),
        };
        memo.insert(&self.identity, position, kind, &lowered)?;
        Ok(lowered)
    }

    /// Bind a typed declaration inside the supplied resource owner. The boolean
    /// reports whether its source membership permits retained preparation reuse.
    /// # Errors
    /// Propagates source, schema, policy, memory, spill and cancellation failures.
    pub fn prepare(
        &self,
        resources: ExecutionResources,
        session: &ResidentVortexSession,
        bindings: &[SqlSourceBinding],
        spill: Option<&str>,
        cancellation: &CancellationToken,
    ) -> Result<(PreparedVortexRelational, bool)> {
        let admission = self.admit(session, cancellation)?;
        self.prepare_admitted(resources, session, bindings, spill, cancellation, admission)
    }

    /// Check that schema binding cannot trigger compatibility ingest or a
    /// data-dependent operator. This check performs no source inspection.
    /// # Errors
    /// Rejects sources without an admitted metadata-only schema path.
    pub fn validate_schema_inspection(&self, bindings: &[SqlSourceBinding]) -> Result<()> {
        if self.dynamic {
            return Err(failed(
                "output schema depends on data; inspect the completed Result schema",
            ));
        }
        for leaf in self.sources.keys() {
            if leaf.memory_input.is_some() {
                continue;
            }
            let reference = leaf.reference.as_str();
            let binding = bindings
                .iter()
                .find(|binding| binding.reference == reference);
            let supported = match binding.map(|binding| &binding.source) {
                Some(super::SqlSource::Table { .. }) => false,
                Some(super::SqlSource::File { format, .. }) => {
                    matches!(format.as_str(), "vortex" | "parquet" | "arrow-ipc" | "orc")
                }
                Some(_) => true,
                None => matches!(
                    Path::new(reference)
                        .extension()
                        .and_then(|value| value.to_str()),
                    Some("vortex" | "parquet" | "arrow" | "ipc" | "feather" | "orc")
                ),
            };
            if !supported {
                return Err(failed(
                    "schema inspection requires native Vortex metadata or a declared native input schema; compatibility schema inference is an explicit data action",
                ));
            }
        }
        Ok(())
    }

    /// Bind output schema from declared sources or self-describing file metadata.
    /// Inspection never starts compatibility ingestion, producers, or a query.
    /// # Errors
    /// Rejects data-dependent schemas, unavailable metadata, resource denial and
    /// normal native type/binding errors.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn schema_json_admitted(
        &self,
        resources: ExecutionResources,
        session: &ResidentVortexSession,
        bindings: &[SqlSourceBinding],
        spill: Option<&str>,
        cancellation: &CancellationToken,
        admission: shardloom_exec::live_memory::MemoryLease,
    ) -> Result<shardloom_exec::live_memory::Budgeted<String>> {
        self.validate_schema_inspection(bindings)?;
        validate_sql_spill(spill, resources)?;
        // Check the original declarations before reading a footer. The aliases
        // below only substitute schemas while lowering the admitted plan.
        let request = sql_request("", resources, bindings, spill)?;
        resident_relational::source_kinds(self, &request)?;
        let mut bindings = bindings.to_vec();
        let mut metadata = Vec::new();
        let mut aliases = BTreeMap::new();
        let mut serial = 0usize;
        for leaf in self
            .sources
            .keys()
            .filter(|leaf| leaf.memory_input.is_none())
        {
            cancellation.check()?;
            let reference = leaf.reference.as_str();
            let index = bindings
                .iter()
                .position(|binding| binding.reference == reference);
            let format = match index.map(|index| &bindings[index].source) {
                Some(super::SqlSource::File { format, .. }) => format.as_str(),
                Some(_) => continue,
                None => match Path::new(reference)
                    .extension()
                    .and_then(|value| value.to_str())
                {
                    Some("parquet") => "parquet",
                    Some("orc") => "orc",
                    Some("arrow" | "ipc" | "feather") => "arrow-ipc",
                    _ => continue,
                },
            };
            if format == "vortex" {
                continue;
            }
            let schema = shardloom_vortex::universal_format_io::inspect_local_columnar_schema(
                Path::new(reference),
                format,
                session,
                cancellation,
            )?;
            let source = super::SqlSource::ColumnarStream(Arc::clone(schema.value()));
            metadata.push(schema);
            let alias = loop {
                let name = format!("memory://schema-inspection/{serial}");
                serial += 1;
                if !self.sources.keys().any(|source| source.reference == name) {
                    break DatasetUri::new(name)?;
                }
            };
            aliases.insert(reference.to_string(), alias);
            if let Some(index) = index {
                bindings[index].source = source;
            } else {
                bindings.push(SqlSourceBinding {
                    reference: reference.to_owned(),
                    source,
                });
            }
        }
        let (prepared, _) = resident_relational::prepare_native_in_session(
            self,
            &request,
            session,
            |schemas| {
                for binding in &mut bindings {
                    if let Some(alias) = aliases.get(&binding.reference) {
                        binding.reference = alias.as_str().to_owned();
                    }
                }
                register_sources(schemas, &bindings, cancellation)
            },
            cancellation,
            admission,
            Some(&aliases),
        )?;
        prepared.output_schema_json()?.ok_or_else(|| {
            failed("output schema depends on data; inspect the completed Result schema")
        })
    }

    /// Resolve remaining ordinary source identifiers against explicit source
    /// declarations. Child snapshots have already passed their own admission.
    /// # Errors
    /// Rejects unknown relation names before producers or file inspection.
    pub fn validate_named_sources<'a>(
        &self,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<()> {
        let Body::Sql(sql) = &self.body else {
            return Ok(());
        };
        let names = names.into_iter().collect::<Vec<_>>();
        for leaf in sql.sources.keys().filter(|leaf| leaf.declared_identifier) {
            super::resolve_sql_identifier(&leaf.reference, names.iter().copied())?;
        }
        Ok(())
    }

    /// Exact source references retained by the bound declaration. Unused
    /// catalog snapshots are excluded before any owner or producer is opened.
    pub fn source_references(&self) -> impl Iterator<Item = String> + '_ {
        self.sources.keys().map(|leaf| leaf.reference.clone())
    }

    /// Prepare using an admission retained while input adapters were opened.
    /// # Errors
    /// Rejects foreign/insufficient admission and normal preparation failures.
    pub fn prepare_admitted(
        &self,
        resources: ExecutionResources,
        session: &ResidentVortexSession,
        bindings: &[SqlSourceBinding],
        spill: Option<&str>,
        cancellation: &CancellationToken,
        admission: shardloom_exec::live_memory::MemoryLease,
    ) -> Result<(PreparedVortexRelational, bool)> {
        cancellation.check()?;
        validate_sql_spill(spill, resources)?;
        let request = sql_request("", resources, bindings, spill)?;
        resident_relational::prepare_native_in_session(
            self,
            &request,
            session,
            |schemas| register_sources(schemas, bindings, cancellation),
            cancellation,
            admission,
            None,
        )
    }
}

impl Drop for NativeRelationDeclaration {
    fn drop(&mut self) {
        let mut pending = std::mem::take(&mut self.inputs)
            .into_values()
            .collect::<Vec<_>>();
        while let Some(input) = pending.pop() {
            if let Ok(mut declaration) = Arc::try_unwrap(input) {
                pending.extend(std::mem::take(&mut declaration.inputs).into_values());
            }
        }
    }
}

struct CountBytes(usize);
impl std::fmt::Write for CountBytes {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.0 = self.0.checked_add(value.len()).ok_or(std::fmt::Error)?;
        Ok(())
    }
}

#[derive(Default)]
struct PlanInspection {
    nodes: usize,
    sources: BTreeMap<ParsedRelationLeaf, u8>,
    dynamic: bool,
    child_bytes: usize,
    used_inputs: std::collections::BTreeSet<usize>,
    observation_names: std::collections::BTreeSet<String>,
}

#[allow(clippy::too_many_lines)] // One exhaustive declaration admission table preserves all operators.
fn inspect(
    plan: &Plan,
    inputs: &BoundRelations,
    depth: usize,
    state: &mut PlanInspection,
) -> Result<usize> {
    if depth > NATIVE_RECURSION_LIMIT {
        return Err(failed("recursive plan exceeds 24 levels"));
    }
    state.nodes = state
        .nodes
        .checked_add(1)
        .ok_or_else(|| failed("native plan size overflow"))?;
    let mut descend = |input: &Plan| inspect(input, inputs, depth + 1, state);
    Ok(match plan {
        Plan::Input(index) => {
            let input = inputs
                .get(index)
                .ok_or_else(|| failed("native declaration input is not bound"))?;
            for name in &input.observation_names {
                if !state.observation_names.insert(name.clone()) {
                    return Err(failed(
                        "observation names must be unique across the complete action",
                    ));
                }
            }
            state.child_bytes = state
                .child_bytes
                .checked_add(input.metadata_bytes)
                .ok_or_else(|| failed("native plan metadata size overflow"))?;
            for (source, &count) in &input.sources {
                let total = state.sources.entry(source.clone()).or_default();
                *total = (*total + count).min(2);
            }
            state.dynamic |= input.dynamic;
            state.used_inputs.insert(*index);
            depth
                .checked_add(input.depth)
                .ok_or_else(|| failed("native plan depth overflow"))?
        }
        Plan::Scan(scan) => {
            let total = state
                .sources
                .entry(lowering::leaf(&scan.source_uri))
                .or_default();
            *total = (*total + 1).min(2);
            depth
        }
        Plan::Project(node) => descend(&node.input)?,
        Plan::Filter(node) => descend(&node.input)?,
        Plan::Sort(node) => descend(&node.input)?,
        Plan::Limit(node) => descend(&node.input)?,
        Plan::Pipeline(node) => {
            let depth = descend(&node.input)?;
            for stage in &node.stages {
                if let shardloom_vortex::relational_query::VortexRelationalStage::Observe(
                    observation,
                ) = stage
                    && !state.observation_names.insert(observation.name.clone())
                {
                    return Err(failed(
                        "observation names must be unique across the complete action",
                    ));
                }
            }
            depth
                .checked_add(node.stages.len())
                .ok_or_else(|| failed("native plan depth overflow"))?
        }
        Plan::Aggregate(node) => descend(&node.input)?,
        Plan::Window(node) => descend(&node.input)?,
        Plan::GapFill(node) => {
            let depth = descend(&node.input)?;
            for column in std::iter::once(&node.time).chain(node.partition_by.iter()) {
                state.child_bytes = state
                    .child_bytes
                    .checked_add(
                        column
                            .as_str()
                            .len()
                            .checked_mul(8)
                            .ok_or_else(|| failed("native plan metadata size overflow"))?,
                    )
                    .ok_or_else(|| failed("native plan metadata size overflow"))?;
            }
            depth
        }
        Plan::Unary(node) => {
            let result = descend(&node.input)?;
            state.dynamic |=
                node.request.kind == shardloom_vortex::VortexQueryPrimitiveKind::PivotRows;
            result
        }
        Plan::Materialized(input) => {
            validate_retained_template(input, inputs)?;
            descend(input)?
        }
        Plan::Recursive(input) => {
            validate_retained_template(&input.anchor, inputs)?;
            validate_retained_template(&input.step, inputs)?;
            descend(&input.anchor)?.max(descend(&input.step)?)
        }
        Plan::Join(node) => descend(&node.left)?.max(descend(&node.right)?),
        Plan::AsOfJoin(node) => descend(&node.left)?.max(descend(&node.right)?),
        Plan::Set(node) => descend(&node.left)?.max(descend(&node.right)?),
        Plan::Subquery(node) | Plan::CorrelatedSubquery(node) => {
            descend(&node.input)?.max(descend(&node.relation)?)
        }
        Plan::Outer | Plan::RecursiveInput(_) => depth,
        Plan::ExecutionResult(_) | Plan::DeferredSubquery(_) => {
            return Err(failed(
                "execution-scoped relations cannot be reused as declarations",
            ));
        }
    })
}

fn recursive_depth(plan: &Plan, inputs: &BoundRelations) -> Result<usize> {
    let mut pending = vec![(plan, 0usize)];
    let mut maximum = 0usize;
    while let Some((plan, depth)) = pending.pop() {
        maximum = maximum.max(depth);
        let nested = depth
            .checked_add(1)
            .ok_or_else(|| failed("native plan depth overflow"))?;
        match plan {
            Plan::Input(index) => {
                maximum = maximum.max(
                    depth
                        .checked_add(
                            inputs
                                .get(index)
                                .ok_or_else(|| failed("native input is unbound"))?
                                .recursive_depth,
                        )
                        .ok_or_else(|| failed("native plan depth overflow"))?,
                );
            }
            Plan::Project(node) => pending.push((&node.input, depth)),
            Plan::Filter(node) => pending.push((&node.input, depth)),
            Plan::Limit(node) => pending.push((&node.input, depth)),
            Plan::Pipeline(node) => pending.push((&node.input, depth)),
            Plan::Sort(node) => pending.push((&node.input, nested)),
            Plan::Aggregate(node) => pending.push((&node.input, nested)),
            Plan::Window(node) => pending.push((&node.input, nested)),
            Plan::GapFill(node) => pending.push((&node.input, nested)),
            Plan::Unary(node) => pending.push((&node.input, nested)),
            Plan::Join(node) => pending.extend([(&node.left, nested), (&node.right, nested)]),
            Plan::AsOfJoin(node) => pending.extend([(&node.left, nested), (&node.right, nested)]),
            Plan::Set(node) => pending.extend([(&node.left, nested), (&node.right, nested)]),
            Plan::Subquery(node) | Plan::CorrelatedSubquery(node) => {
                pending.extend([(&node.input, nested), (&node.relation, nested)]);
            }
            Plan::Materialized(input) => pending.push((input, nested)),
            Plan::Recursive(node) => pending.extend([(&node.anchor, nested), (&node.step, nested)]),
            Plan::Scan(_)
            | Plan::Outer
            | Plan::RecursiveInput(_)
            | Plan::ExecutionResult(_)
            | Plan::DeferredSubquery(_) => {}
        }
    }
    Ok(maximum)
}

fn validate_retained_template(plan: &Plan, inputs: &BoundRelations) -> Result<()> {
    let mut pending = vec![plan];
    while let Some(plan) = pending.pop() {
        match plan {
            Plan::Input(index) => {
                let input = inputs
                    .get(index)
                    .ok_or_else(|| failed("native declaration input is not bound"))?;
                if input.dynamic || input.outer {
                    return Err(failed(
                        "retained definitions require static parameter-independent schemas",
                    ));
                }
            }
            Plan::Outer | Plan::ExecutionResult(_) | Plan::DeferredSubquery(_) => {
                return Err(failed(
                    "retained definitions require static parameter-independent schemas",
                ));
            }
            Plan::Unary(node) => {
                if node.request.kind == shardloom_vortex::VortexQueryPrimitiveKind::PivotRows {
                    return Err(failed(
                        "retained definitions do not admit data-dependent pivot schemas",
                    ));
                }
                pending.push(&node.input);
            }
            Plan::Project(node) => pending.push(&node.input),
            Plan::Filter(node) => pending.push(&node.input),
            Plan::Sort(node) => pending.push(&node.input),
            Plan::Limit(node) => pending.push(&node.input),
            Plan::Pipeline(node) => pending.push(&node.input),
            Plan::Aggregate(node) => pending.push(&node.input),
            Plan::Window(node) => pending.push(&node.input),
            Plan::GapFill(node) => pending.push(&node.input),
            Plan::Join(node) => pending.extend([&node.left, &node.right]),
            Plan::AsOfJoin(node) => pending.extend([&node.left, &node.right]),
            Plan::Set(node) => pending.extend([&node.left, &node.right]),
            Plan::Subquery(node) | Plan::CorrelatedSubquery(node) => {
                pending.extend([&node.input, &node.relation]);
            }
            Plan::Materialized(node) => pending.push(node),
            Plan::Recursive(node) => pending.extend([&node.anchor, &node.step]),
            Plan::Scan(_) | Plan::RecursiveInput(_) => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_vortex::relational_query::{
        VortexRelationalLimit, VortexRelationalSet, VortexRelationalSetKind,
    };

    #[test]
    fn native_declarations_share_children_and_instantiate_fresh_operator_trees() {
        let input = Arc::new(NativeRelationDeclaration::scan("absent.vortex").unwrap());
        let declaration = NativeRelationDeclaration::compose(
            Plan::Set(Box::new(VortexRelationalSet {
                left: Plan::Input(0),
                right: Plan::Input(1),
                kind: VortexRelationalSetKind::UnionAll,
            })),
            vec![Arc::clone(&input), Arc::clone(&input)],
        )
        .unwrap();
        assert!(Arc::ptr_eq(
            &declaration.inputs[&0],
            &declaration.inputs[&1]
        ));
        assert!(declaration.metadata_bytes > 2 * input.metadata_bytes);
        assert_eq!(
            declaration.sources.keys().collect::<Vec<_>>(),
            input.sources.keys().collect::<Vec<_>>()
        );
        assert!(declaration.sources.values().all(|count| *count == 2));
        let first = declaration
            .instantiate(
                &mut |_, _| panic!("no SQL in this template"),
                &CancellationToken::default(),
                None,
                None,
            )
            .unwrap();
        let second = declaration
            .instantiate(
                &mut |_, _| panic!("no SQL in this template"),
                &CancellationToken::default(),
                None,
                None,
            )
            .unwrap();
        assert_eq!(first, second);
        let (Plan::Set(first), Plan::Set(second)) = (&first, &second) else {
            panic!("set")
        };
        assert!(!std::ptr::eq(first.as_ref(), second.as_ref()));
        assert!(matches!(
            (&first.left, &first.right),
            (Plan::Scan(_), Plan::Scan(_))
        ));
        assert!(NativeRelationDeclaration::new(Plan::Input(0)).is_err());
    }

    #[test]
    fn native_declarations_construct_and_release_deep_chains_without_recursive_copies() {
        let source = Arc::new(NativeRelationDeclaration::scan("absent.vortex").unwrap());
        let mut declaration = Arc::clone(&source);
        for _ in 0..2048 {
            declaration = Arc::new(
                NativeRelationDeclaration::compose(
                    Plan::Limit(Box::new(VortexRelationalLimit {
                        input: Plan::Input(0),
                        offset: 0,
                        count: 1,
                    })),
                    vec![declaration],
                )
                .unwrap(),
            );
        }
        assert_eq!(declaration.depth(), 2048);
        assert_eq!(Arc::strong_count(&source), 2);
        drop(declaration);
        assert_eq!(Arc::strong_count(&source), 1);
    }

    #[test]
    fn native_declaration_multiplicity_is_admitted_without_expanding_the_graph() {
        let mut declaration = Arc::new(NativeRelationDeclaration::scan("absent.vortex").unwrap());
        let mut denied = false;
        for _ in 0..64 {
            let result = NativeRelationDeclaration::compose(
                Plan::Set(Box::new(VortexRelationalSet {
                    left: Plan::Input(0),
                    right: Plan::Input(1),
                    kind: VortexRelationalSetKind::UnionAll,
                })),
                vec![Arc::clone(&declaration), Arc::clone(&declaration)],
            );
            match result {
                Ok(next) => declaration = Arc::new(next),
                Err(error) => {
                    assert!(
                        error.to_string().contains("metadata size overflow"),
                        "{error}"
                    );
                    denied = true;
                    break;
                }
            }
        }
        assert!(denied);
    }

    fn collect(declaration: &NativeRelationDeclaration) -> serde_json::Value {
        use shardloom_core::ExecutionResourceOrigin;
        let resources =
            ExecutionResources::from_bytes(64 << 20, 2, ExecutionResourceOrigin::Context).unwrap();
        let session = ResidentVortexSession::new(64 << 20, 2).unwrap();
        let cancellation = CancellationToken::default();
        let (operation, reusable) = declaration
            .prepare(resources, &session, &[], None, &cancellation)
            .unwrap();
        assert!(reusable);
        cancellation.cancel();
        let mut observed = None;
        for _ in 0..2 {
            let action = CancellationToken::default();
            let result = operation.collect_jsonl(&action).unwrap();
            let values = serde_json::Value::Array(
                result
                    .result_jsonl
                    .value()
                    .lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect(),
            );
            if let Some(previous) = &observed {
                assert_eq!(previous, &values);
            }
            observed = Some(values);
        }
        assert_eq!(session.snapshot().prepared_source_opens, 0);
        observed.unwrap()
    }

    #[test]
    fn typed_window_validates_hidden_columns_before_outer_pruning() {
        use shardloom_core::{ColumnRef, ExecutionResourceOrigin};
        use shardloom_vortex::relational_query::{
            VortexRelationalOrderKey, VortexRelationalWindow, VortexRelationalWindowExpression,
            VortexRelationalWindowFunction,
        };

        let parent = Arc::new(
            NativeRelationDeclaration::sql("SELECT 1 AS k,2 AS x,3 AS ord", vec![]).unwrap(),
        );
        let build = |column: &str, partition: &str, order: &str, value: &str| {
            let window = NativeRelationDeclaration::compose(
                Plan::Window(Box::new(VortexRelationalWindow {
                    input: Plan::Input(0),
                    columns: vec![ColumnRef::new(column).unwrap()],
                    expressions: vec![VortexRelationalWindowExpression {
                        output_column: "previous".into(),
                        partition_by: vec![ColumnRef::new(partition).unwrap()],
                        order_by: vec![VortexRelationalOrderKey {
                            column: ColumnRef::new(order).unwrap(),
                            descending: false,
                            nulls: None,
                        }],
                        function: VortexRelationalWindowFunction::Lag {
                            column: ColumnRef::new(value).unwrap(),
                            offset: 1,
                        },
                        frame: None,
                    }],
                })),
                vec![Arc::clone(&parent)],
            )
            .unwrap();
            assert!(window.direct_stage());
            NativeRelationDeclaration::sql(
                "SELECT previous FROM w",
                vec![("w".into(), Arc::new(window))],
            )
            .unwrap()
        };
        assert_eq!(
            collect(&build("x", "k", "ord", "x")),
            serde_json::json!([{"previous": null}])
        );
        let resources =
            ExecutionResources::from_bytes(64 << 20, 2, ExecutionResourceOrigin::Context).unwrap();
        let session = ResidentVortexSession::new(64 << 20, 2).unwrap();
        for (declaration, expected) in [
            (build("missing", "k", "ord", "x"), "missing"),
            (
                build("missing", "bad_partition", "bad_order", "bad_value"),
                "bad_partition",
            ),
            (build("missing", "k", "bad_order", "bad_value"), "bad_order"),
            (build("missing", "k", "ord", "bad_value"), "bad_value"),
            (
                build("previous", "k", "ord", "x"),
                "duplicate projected column name",
            ),
        ] {
            let error = declaration
                .prepare(
                    resources,
                    &session,
                    &[],
                    None,
                    &CancellationToken::default(),
                )
                .err()
                .expect("invalid window must fail before demand pruning");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn observations_are_position_preserving_typed_stages_without_sql_sources() {
        let input = Arc::new(NativeRelationDeclaration::scan("absent.vortex").unwrap());
        let observed = Arc::new(
            input
                .observe(
                    "Quality",
                    &[
                        "COUNT(*) AS rows".into(),
                        "SUM(k+1) FILTER (WHERE keep) AS total".into(),
                        "COUNT(DISTINCT k) FILTER (WHERE keep) AS keys".into(),
                    ],
                )
                .unwrap(),
        );
        let Body::Typed(plan) = &observed.body else {
            panic!("an observation cannot introduce a separately bound SQL request")
        };
        let Plan::Pipeline(stage) = plan.as_ref() else {
            panic!("expected a pipeline")
        };
        assert!(matches!(stage.input, Plan::Input(0)));
        assert_eq!(stage.stages.len(), 1);
        assert!(observed.direct_stage());
        assert_eq!(observed.sources, input.sources);
        assert_eq!(observed.recursive_depth, input.recursive_depth);
        assert!(observed.observe("QUALITY", &["COUNT(*)".into()]).is_err());
        for invalid in [
            "",
            "COUNT(*) AS n, SUM(k) AS n",
            "SUM(:value)",
            "SUM(id) FROM another",
            "SUM(DISTINCT id)",
            "COUNT(DISTINCT *)",
            "SUM((SELECT 1 AS x))",
        ] {
            assert!(
                input.observe("invalid", &[invalid.into()]).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn native_declaration_resolves_only_its_own_unquoted_identifiers() {
        let first = "a/orders.parquet";
        let other = "b/ORDERS.vortex";
        let bind = |sql: &str, names: &[&str]| {
            NativeRelationDeclaration::sql_with_named_sources(
                sql,
                Vec::new(),
                BTreeMap::new(),
                names.iter().copied(),
            )
        };
        let sql = "SELECT id FROM orders";
        let unresolved = NativeRelationDeclaration::sql(sql, vec![]).unwrap();
        for (names, expected) in [
            (vec![], "unknown relation"),
            (vec![first, other], "ambiguous"),
            (vec![other, first], "ambiguous"),
        ] {
            assert!(
                unresolved
                    .validate_named_sources(names.iter().copied())
                    .is_err_and(|error| error.to_string().contains(expected))
            );
            assert!(bind(sql, &names).is_err_and(|error| error.to_string().contains(expected)));
        }
        let child = Arc::new(bind(sql, &[first, first]).unwrap());
        assert_eq!(child.source_references().collect::<Vec<_>>(), [first]);
        child.validate_named_sources([]).unwrap();
        let parent = NativeRelationDeclaration::sql_with_named_sources(
            "SELECT id FROM snapshot UNION ALL SELECT id FROM OrDeRs",
            vec![("snapshot".into(), Arc::clone(&child))],
            BTreeMap::new(),
            [other],
        )
        .unwrap();
        assert_eq!(
            parent.source_references().collect::<Vec<_>>(),
            [first, other]
        );
        assert!(
            NativeRelationDeclaration::sql_with_named_sources(
                "SELECT id FROM snapshot UNION ALL SELECT id FROM orders",
                vec![("snapshot".into(), child)],
                BTreeMap::new(),
                [],
            )
            .is_err_and(|error| error.to_string().contains("unknown relation"))
        );
        let quoted = bind("SELECT id FROM 'orders'", &[first, other]).unwrap();
        assert_eq!(quoted.source_references().collect::<Vec<_>>(), ["orders"]);
        let cte = bind(
            "WITH orders AS (SELECT 1 AS id) SELECT id FROM orders",
            &[first, other],
        )
        .unwrap();
        assert!(
            cte.source_references()
                .all(|uri| uri != first && uri != other)
        );
    }

    #[test]
    fn native_declaration_unused_bindings_do_not_retain_inputs() {
        let unused = Arc::new(NativeRelationDeclaration::scan("absent.vortex").unwrap());
        let used = Arc::new(NativeRelationDeclaration::sql("SELECT 7 AS value", vec![]).unwrap());
        let relation = NativeRelationDeclaration::sql(
            "SELECT * FROM actual",
            vec![
                ("unused".into(), unused.clone()),
                ("actual".into(), used.clone()),
            ],
        )
        .unwrap();
        assert_eq!(Arc::strong_count(&unused), 1);
        assert_eq!(Arc::strong_count(&used), 2);
        assert_eq!(relation.input_indices().collect::<Vec<_>>(), vec![1]);
        assert_eq!(collect(&relation), serde_json::json!([{"value":7}]));
        let typed =
            NativeRelationDeclaration::compose(Plan::Input(1), vec![unused.clone(), used]).unwrap();
        assert_eq!(Arc::strong_count(&unused), 1);
        assert_eq!(collect(&typed), serde_json::json!([{"value":7}]));
    }

    #[test]
    fn native_declaration_sql_and_typed_plans_form_one_computation() {
        use shardloom_core::{ColumnRef, ExprId, Expression, ScalarValue};
        use shardloom_vortex::relational_query::VortexRelationalProject;
        let sql = Arc::new(NativeRelationDeclaration::sql("SELECT 3 AS x", vec![]).unwrap());
        let typed = Arc::new(
            NativeRelationDeclaration::compose(
                Plan::Project(Box::new(VortexRelationalProject {
                    input: Plan::Input(0),
                    expressions: vec![
                        (
                            "value".into(),
                            Expression::column(
                                ExprId::new("value").unwrap(),
                                ColumnRef::new("x").unwrap(),
                            ),
                        ),
                        (
                            "added".into(),
                            Expression::literal(
                                ExprId::new("added").unwrap(),
                                ScalarValue::Int64(9),
                            ),
                        ),
                    ],
                })),
                vec![sql],
            )
            .unwrap(),
        );
        let connected = NativeRelationDeclaration::sql(
            "WITH chosen AS (SELECT value+added AS total FROM named) SELECT a.total+b.total AS answer FROM chosen AS a CROSS JOIN chosen AS b",
            vec![("NAMED".into(), typed)],
        ).unwrap();
        assert_eq!(collect(&connected), serde_json::json!([{"answer":24}]));
        assert!(connected.sources.values().all(|count| *count == 2));
    }

    #[test]
    fn native_declaration_named_snapshots_preserve_scopes_and_subqueries() {
        let mut registered =
            Arc::new(NativeRelationDeclaration::sql("SELECT 5 AS value", vec![]).unwrap());
        let bound = NativeRelationDeclaration::sql(
            "SELECT (SELECT value FROM named) AS original FROM named WHERE value IN (SELECT value FROM named)",
            vec![("named".into(), registered.clone())],
        ).unwrap();
        registered =
            Arc::new(NativeRelationDeclaration::sql("SELECT 99 AS value", vec![]).unwrap());
        assert_eq!(collect(&bound), serde_json::json!([{"original":5}]));
        let shadowed = NativeRelationDeclaration::sql(
            "WITH named AS (SELECT 7 AS value) SELECT value FROM named",
            vec![("named".into(), registered)],
        )
        .unwrap();
        assert_eq!(collect(&shadowed), serde_json::json!([{"value":7}]));
        let child = Arc::new(NativeRelationDeclaration::scan("absent.vortex").unwrap());
        assert!(
            NativeRelationDeclaration::sql(
                "SELECT * FROM named",
                vec![
                    ("named".into(), child.clone()),
                    ("NAMED".into(), child.clone())
                ]
            )
            .is_err()
        );
        assert!(
            NativeRelationDeclaration::sql(
                "SELECT * FROM named",
                vec![("invalid name".into(), child)]
            )
            .is_err()
        );
    }

    #[test]
    fn native_declaration_parameters_bind_exact_values_without_sql_interpolation() {
        use shardloom_core::ScalarValue;
        let declaration = NativeRelationDeclaration::sql_with_parameters(
            "SELECT :amount AS money,CAST(:date AS utf8) AS day,:missing AS missing,:text AS text,:n+2 AS plus WHERE :n>1",
            vec![], BTreeMap::from([
                ("amount".into(), ScalarValue::Decimal128 { value: 12345, precision: 12, scale: 3 }),
                ("date".into(), ScalarValue::Date32(0)),
                ("missing".into(), ScalarValue::Null),
                ("text".into(), ScalarValue::Utf8("'; SELECT * FROM absent -- :fake".into())),
                ("n".into(), ScalarValue::Int64(3)),
            ]),
        ).unwrap();
        assert_eq!(
            collect(&declaration),
            serde_json::json!([{
                "money":"decimal128(12,3):12345", "day":"1970-01-01", "missing":null,
                "text":"'; SELECT * FROM absent -- :fake", "plus":5,
            }])
        );
    }

    #[test]
    fn native_declaration_parameter_failures_are_inert_and_values_rebind_freshly() {
        use shardloom_core::ScalarValue;
        for (sql, parameters, expected) in [
            (
                "SELECT :required AS n",
                BTreeMap::new(),
                "missing scalar parameter :required",
            ),
            (
                "SELECT 1 AS n",
                BTreeMap::from([("extra".into(), ScalarValue::Int64(1))]),
                "extra scalar parameter :extra",
            ),
            (
                "SELECT :Name AS n",
                BTreeMap::from([("name".into(), ScalarValue::Int64(1))]),
                "missing scalar parameter :Name",
            ),
            ("SELECT ? AS n", BTreeMap::new(), "positional parameters"),
            (
                "SELECT * FROM :table",
                BTreeMap::from([("table".into(), ScalarValue::Utf8("absent.vortex".into()))]),
                "cannot name a relation",
            ),
        ] {
            let error = NativeRelationDeclaration::sql_with_parameters(sql, vec![], parameters)
                .err()
                .expect("must reject during declaration");
            assert!(error.to_string().contains(expected), "{error}");
        }
        let input = Arc::new(NativeRelationDeclaration::sql("SELECT 5 AS value", vec![]).unwrap());
        for threshold in [2, 9, 1] {
            let plan = NativeRelationDeclaration::sql_with_parameters(
                "SELECT value FROM named WHERE value>:minimum",
                vec![("named".into(), input.clone())],
                BTreeMap::from([("minimum".into(), ScalarValue::Int64(threshold))]),
            )
            .unwrap();
            assert_eq!(
                collect(&plan),
                if threshold < 5 {
                    serde_json::json!([{"value":5}])
                } else {
                    serde_json::json!([])
                }
            );
        }
        let plan = NativeRelationDeclaration::sql_with_parameters(
            "WITH unused AS (SELECT :n AS n) SELECT ':ignored' AS text",
            vec![],
            BTreeMap::from([("n".into(), ScalarValue::Int64(3))]),
        )
        .unwrap();
        assert_eq!(collect(&plan), serde_json::json!([{"text":":ignored"}]));
    }

    #[test]
    fn native_declaration_dynamic_inputs_get_fresh_action_state_and_scalar_admission() {
        let options =
            r#"{"index":"entity","columns":"category","values":"amount","aggregate":"sum"}"#;
        let pivot = Arc::new(NativeRelationDeclaration::sql(
            &format!("SELECT * FROM PIVOT((SELECT 1 AS entity,'a' AS category,4 AS amount), '{options}') AS p"), vec![],
        ).unwrap());
        let relation = NativeRelationDeclaration::sql(
            "SELECT a.pivot_a+b.pivot_a AS total FROM named AS a CROSS JOIN named AS b",
            vec![("named".into(), pivot.clone())],
        )
        .unwrap();
        assert_eq!(collect(&relation), serde_json::json!([{"total":8.0}]));
        let error = NativeRelationDeclaration::sql(
            "SELECT (SELECT pivot_a FROM named) AS value",
            vec![("named".into(), pivot)],
        )
        .err()
        .expect("dynamic scalar shape fails before action");
        assert!(
            error.to_string().contains("statically bound output schema"),
            "{error}"
        );
    }
}
