//! Parsed SQL templates use the same immutable inputs as typed declarations.
//! Source names bind into syntax slots; no SQL string or data is substituted.

use super::super::memory_inputs::Series;
use super::{
    BTreeMap, BTreeSet, BoundRelations, DatasetUri, Expression, Lowered, Lowerer, NativeResult,
    ParsedRelationLeaf, ParsedRelationQuery, Plan, VortexRelationalPreparation, dynamic,
    parsed_native_query, predicate, relation_sources, scalar, unsupported_sql_error, visit,
};
use shardloom_exec::compute_pool::CancellationToken;
use std::sync::Arc;

/// Immutable after source admission. Every lowering of this declaration
/// borrows the same lexical slots and exact generated input identities.
#[derive(Default)]
pub(super) struct SourceBindings {
    pub(super) names: BTreeMap<String, usize>,
    series: BTreeMap<Series, ParsedRelationLeaf>,
}

impl SourceBindings {
    fn new<'a>(names: impl Iterator<Item = &'a str>) -> NativeResult<Self> {
        let mut bindings = Self::default();
        for (index, name) in names.enumerate() {
            super::validate_sql_identifier(name)?;
            if bindings
                .names
                .insert(name.to_ascii_lowercase(), index)
                .is_some()
            {
                return Err(unsupported_sql_error(
                    "relation bindings must be distinct ignoring case",
                ));
            }
        }
        Ok(bindings)
    }

    pub(super) fn declare_series(&mut self, series: Series) -> NativeResult<ParsedRelationLeaf> {
        use std::collections::btree_map::Entry;
        let leaf = match self.series.entry(series) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(ParsedRelationLeaf::memory(series.into())?),
        };
        Ok(leaf.clone())
    }

    pub(super) fn series(&self, series: Series) -> NativeResult<&ParsedRelationLeaf> {
        self.series
            .get(&series)
            .ok_or_else(|| unsupported_sql_error("generated SQL source was not declared"))
    }
}

/// Every alias borrows the exact listing admitted at the source boundary.
/// Only a direct single-file Vortex binding can supply file column names.
#[derive(Clone)]
pub(crate) struct ResolvedSource {
    pub(crate) uris: Arc<[DatasetUri]>,
    single_native_file: bool,
}

impl ResolvedSource {
    pub(crate) fn new(uris: Vec<DatasetUri>, single_native_file: bool) -> Self {
        Self {
            uris: uris.into(),
            single_native_file,
        }
    }

    pub(crate) fn native_file(&self) -> Option<&DatasetUri> {
        match self.uris.as_ref() {
            [uri] if self.single_native_file => Some(uri),
            _ => None,
        }
    }
}

pub(crate) type ResolvedSources = BTreeMap<ParsedRelationLeaf, ResolvedSource>;

pub(crate) struct NativeSqlLowering {
    pub(crate) aliases: Vec<(usize, String)>,
    pub(crate) sources: Arc<ResolvedSources>,
    pub(crate) inputs: BoundRelations,
    pub(crate) declaration_bytes: usize,
    pub(crate) outer: Option<Vec<String>>,
    pub(crate) lowered_input: Option<(usize, Lowered)>,
}

enum SqlDeclarationBody {
    Legacy(ParsedRelationQuery),
    Canonical {
        plan: Box<super::canonical::CanonicalPlan>,
        requirements: super::canonical::Requirements,
        bindings: SourceBindings,
    },
}

pub(crate) struct NativeSqlDeclaration {
    query: SqlDeclarationBody,
    source_names: Option<Arc<dynamic::SourceNames>>,
    pub(crate) metadata_bytes: usize,
    pub(crate) sources: BTreeMap<ParsedRelationLeaf, u8>,
    pub(crate) input_uses: BTreeMap<usize, usize>,
    pub(crate) depth: usize,
    pub(crate) recursive_depth: usize,
    pub(crate) dynamic: bool,
    parameters: BTreeMap<String, Expression>,
}

impl NativeSqlDeclaration {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(crate) fn suggest_projection(
        &self,
        hint: super::ProjectionHint,
        mut source: impl FnMut(ParsedRelationLeaf, super::ProjectionHint),
        input: impl FnMut(usize, super::ProjectionHint),
    ) -> bool {
        let SqlDeclarationBody::Canonical { plan, bindings, .. } = &self.query else {
            return false;
        };
        plan.suggest_projection(
            hint,
            bindings,
            |leaf, hint| {
                let held = self
                    .source_names
                    .as_ref()
                    .and_then(|names| names.get(&leaf));
                source(held.cloned().unwrap_or(leaf), hint);
            },
            input,
        )
    }

    pub(crate) fn has_unnamed_aggregate(&self) -> bool {
        match &self.query {
            SqlDeclarationBody::Canonical { plan, .. } => {
                super::canonical::has_unnamed_aggregate(plan)
            }
            SqlDeclarationBody::Legacy(ParsedRelationQuery::Select(select)) => select
                .aggregates
                .iter()
                .any(|measure| measure.alias.is_none()),
            SqlDeclarationBody::Legacy(_) => false,
        }
    }

    pub(crate) fn parameter_names(raw: &str) -> NativeResult<Vec<String>> {
        relation_sources::validate_query_structure(raw)?;
        Ok(super::parameters::names(raw)?.into_iter().collect())
    }

    #[cfg(test)]
    pub(crate) fn new(
        raw: &str,
        relations: &[(String, Arc<crate::native::NativeRelationDeclaration>)],
        parameters: BTreeMap<String, Expression>,
    ) -> NativeResult<Self> {
        Self::bind(raw, relations, parameters, None)
    }

    pub(crate) fn bind(
        raw: &str,
        relations: &[(String, Arc<crate::native::NativeRelationDeclaration>)],
        parameters: BTreeMap<String, Expression>,
        route: Option<&mut shardloom_plan::sql_binder::SqlRoutingSyntax>,
    ) -> NativeResult<Self> {
        let syntax = super::bind_syntax(raw, Some(&parameters), route)?;
        let mut bindings = SourceBindings::new(relations.iter().map(|(name, _)| name.as_str()))?;
        let mut legacy = match syntax {
            super::NativeSyntax::Legacy(query) => query,
            super::NativeSyntax::Canonical(plan) => {
                let summary = super::canonical::inspect_canonical_plan(&plan, &mut bindings)?;
                // A captured outer column is an execution parameter. As for
                // explicit outer.* syntax, bind it to the enclosing row in
                // the native deferred operator before any input is opened.
                if summary
                    .input_uses
                    .keys()
                    .any(|index| relations[*index].1.outer)
                {
                    parsed_native_query(raw)?
                } else {
                    return Ok(Self {
                        query: SqlDeclarationBody::Canonical {
                            plan,
                            requirements: summary.requirements,
                            bindings,
                        },
                        source_names: None,
                        metadata_bytes: summary.metadata_bytes,
                        sources: summary.sources,
                        input_uses: summary.input_uses,
                        depth: summary.depth,
                        recursive_depth: 0,
                        dynamic: false,
                        parameters,
                    });
                }
            }
        };
        relation_sources::scopes::bind_inputs(&mut legacy, bindings.names)?;
        let admission = visit::Admission::inspect(&legacy, &CancellationToken::default())?;
        let metadata_bytes = admission.bytes;
        let sources = admission
            .source_uses
            .into_iter()
            .map(|(leaf, count)| (leaf.clone(), count))
            .collect();
        let input_uses = admission.input_uses;
        let depth = admission.query_depth;
        let recursive_depth = admission.recursive_depth;
        let dynamic = dynamic::required(&legacy);
        Ok(Self {
            query: SqlDeclarationBody::Legacy(legacy),
            source_names: None,
            metadata_bytes,
            sources,
            input_uses,
            depth,
            recursive_depth,
            dynamic,
            parameters,
        })
    }

    /// Canonical and legacy syntax both leave ordinary, unbound names in the
    /// same source set. Resolve them before composing child declarations so
    /// catalog snapshots, CTEs and quoted paths keep their original meaning.
    pub(crate) fn bind_sources<'a>(
        &mut self,
        resolve: impl Fn(&str) -> NativeResult<&'a str>,
    ) -> NativeResult<()> {
        if !self.sources.keys().any(|leaf| leaf.declared_identifier) {
            return Ok(());
        }
        self.bind_files(|leaf| {
            leaf.declared_identifier
                .then(|| resolve(&leaf.reference))
                .transpose()
        })
    }

    /// Keep quoting in the key. An ordinary name and an exact path may have
    /// identical spelling and still identify different admitted files.
    pub(crate) fn bind_files<'a>(
        &mut self,
        resolve: impl Fn(&ParsedRelationLeaf) -> NativeResult<Option<&'a str>>,
    ) -> NativeResult<()> {
        let mut names = dynamic::SourceNames::new();
        for (leaf, uses) in std::mem::take(&mut self.sources) {
            let physical = if leaf.memory_input.is_none()
                && let Some(uri) = resolve(&leaf)?
            {
                self.metadata_bytes = uri
                    .len()
                    .checked_mul(8)
                    .and_then(|n| n.checked_add(512))
                    .and_then(|n| self.metadata_bytes.checked_add(n))
                    .ok_or_else(|| unsupported_sql_error("bound source metadata overflow"))?;
                let file = ParsedRelationLeaf {
                    reference: uri.into(),
                    declared_identifier: false,
                    memory_input: None,
                };
                names.insert(leaf, file.clone());
                file
            } else {
                leaf
            };
            let count = self.sources.entry(physical).or_default();
            *count = (*count + uses).min(2);
        }
        self.source_names = Some(Arc::new(names));
        Ok(())
    }

    pub(crate) fn validate_inputs(&self, inputs: &BoundRelations) -> NativeResult<()> {
        match &self.query {
            SqlDeclarationBody::Legacy(query) => {
                super::retained::validate_query(query, inputs)?;
                scalar::validate_bound_query(query, inputs)
            }
            SqlDeclarationBody::Canonical { requirements, .. } => requirements.validate(inputs),
        }
    }

    pub(crate) fn references_outer(&self, inputs: &BoundRelations) -> NativeResult<bool> {
        match &self.query {
            SqlDeclarationBody::Legacy(query) => predicate::query_outer(query, inputs),
            SqlDeclarationBody::Canonical { .. } => Ok(false),
        }
    }

    pub(crate) fn lower(
        &self,
        schemas: &mut VortexRelationalPreparation<'_>,
        cancellation: &CancellationToken,
        state: NativeSqlLowering,
        memo: &mut super::LoweringMemo,
    ) -> NativeResult<Lowered> {
        let mut lowerer = Lowerer {
            schemas,
            memo,
            frontier: None,
            serial: 0,
            declaration: Some(dynamic::Declaration {
                sources: state.sources.clone(),
                source_names: self.source_names.clone(),
                bytes: state.declaration_bytes,
            }),
            outer: state.outer,
            bound_inputs: state.inputs,
            lowered_input: state.lowered_input,
            cancellation: cancellation.clone(),
            parameters: self.parameters.clone(),
        };
        // Names belong to the bound output. Assign them before ORDER BY,
        // HAVING or a consumer can resolve them, without reparsing SQL.
        if !state.aliases.is_empty()
            && let SqlDeclarationBody::Legacy(ParsedRelationQuery::Select(select)) = &self.query
        {
            let mut select = select.clone();
            for (index, alias) in state.aliases {
                let Some(super::ParsedProjectionOutput::Aggregate(name)) =
                    select.projection_order.get_mut(index)
                else {
                    return Err(unsupported_sql_error(
                        "bound aggregate projection has no matching measure",
                    ));
                };
                *name = alias;
            }
            let query = ParsedRelationQuery::Select(select);
            return lowerer.query(&query);
        }
        match &self.query {
            SqlDeclarationBody::Legacy(query) => lowerer.query(query),
            SqlDeclarationBody::Canonical { plan, bindings, .. } => {
                super::canonical::lower_bound_sql_plan(plan, bindings, state.aliases, &mut lowerer)
            }
        }
    }
}

impl Drop for NativeSqlDeclaration {
    fn drop(&mut self) {
        if let SqlDeclarationBody::Legacy(query) = std::mem::replace(
            &mut self.query,
            SqlDeclarationBody::Legacy(ParsedRelationQuery::Input(usize::MAX)),
        ) {
            relation_sources::scopes::drain_query(query);
        }
    }
}

pub(crate) fn prune_bound_plan(
    plan: &mut Plan,
    schemas: &mut VortexRelationalPreparation<'_>,
    cancellation: &CancellationToken,
) -> NativeResult<()> {
    let mut memo = super::LoweringMemo::new(schemas)?;
    let mut lowerer = Lowerer {
        schemas,
        memo: &mut memo,
        frontier: None,
        serial: 0,
        declaration: None,
        outer: None,
        bound_inputs: BoundRelations::new(),
        lowered_input: None,
        cancellation: cancellation.clone(),
        parameters: BTreeMap::new(),
    };
    lowerer.prune(plan, None, &mut BTreeSet::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::NativeRelationDeclaration;

    fn binding(name: &str) -> (String, Arc<NativeRelationDeclaration>) {
        (
            name.to_owned(),
            Arc::new(NativeRelationDeclaration::scan("missing.vortex").unwrap()),
        )
    }

    #[test]
    fn ordinary_statements_keep_the_authoritative_plan_through_native_declaration() {
        for raw in [
            "SELECT id FROM orders WHERE id > 3 LIMIT 10",
            "SELECT id,COUNT(*) AS n,SUM(amount+1) AS total FROM orders GROUP BY id ORDER BY total DESC",
            "SELECT a.id,b.id FROM orders AS a JOIN orders AS b ON a.id=b.id",
            "SELECT COUNT(*) FROM 'absent.vortex'",
            "SELECT * EXCLUDE (private) FROM orders",
        ] {
            let declared =
                NativeSqlDeclaration::new(raw, &[binding("orders")], BTreeMap::new()).unwrap();
            let SqlDeclarationBody::Canonical { plan, .. } = &declared.query else {
                panic!("admitted SQL must not be reparsed with another grammar: {raw}");
            };
            assert_eq!(plan.sql_bytes, raw.len());
        }
    }

    #[test]
    fn generated_sources_keep_bound_syntax_identity_and_alias_scope() {
        for raw in [
            "SELECT value FROM range(-1,5,2) WHERE value > 1 LIMIT 2",
            "SELECT r.value FROM generate_series(5,-1,-2) AS r",
            "SELECT value FROM range(0,0) UNION ALL SELECT value FROM range(0,0)",
            "WITH q AS (SELECT * FROM range(0,9)) SELECT value, ROW_NUMBER() OVER (ORDER BY value) AS n FROM q",
        ] {
            let declaration =
                NativeSqlDeclaration::new(raw, &[binding("range")], BTreeMap::new()).unwrap();
            assert!(
                matches!(declaration.query, SqlDeclarationBody::Canonical { .. }),
                "{raw}"
            );
            assert!(declaration.input_uses.is_empty());
            assert_eq!(declaration.sources.len(), 1);
            let (leaf, count) = declaration.sources.first_key_value().unwrap();
            assert_eq!(*count, if raw.contains("UNION") { 2 } else { 1 });
            assert!(leaf.memory_input.is_some());
            assert!(!leaf.declared_identifier);
        }
    }

    #[test]
    fn both_grammars_reject_colliding_or_invalid_input_names() {
        for statement in ["SELECT id FROM orders", "SELECT 1 AS n"] {
            for (names, expected) in [
                (
                    vec![binding("orders"), binding("ORDERS")],
                    "distinct ignoring case",
                ),
                (vec![binding("a-b")], "ASCII letters"),
            ] {
                let error = NativeSqlDeclaration::new(statement, &names, BTreeMap::new())
                    .err()
                    .unwrap();
                assert!(error.to_string().contains(expected), "{statement}: {error}");
            }
        }
    }

    #[test]
    fn named_sources_keep_one_syntax_decision_and_lexical_scope() {
        let names = [binding("Orders"), binding("recent")];
        let statement = "WITH recent AS MATERIALIZED (SELECT id FROM orders)
                         SELECT id FROM recent UNION ALL SELECT id FROM 'orders'";
        let declared = NativeSqlDeclaration::new(statement, &names, BTreeMap::new()).unwrap();
        assert!(matches!(
            declared.query,
            SqlDeclarationBody::Canonical { .. }
        ));
        assert_eq!(declared.input_uses, BTreeMap::from([(0, 1)]));
        assert_eq!(declared.sources.len(), 1);
        let path = declared.sources.keys().next().unwrap();
        assert!(!path.declared_identifier);
        assert_eq!(path.reference, "orders");
        assert_eq!(super::super::source_count(statement).unwrap(), 1);

        let statement = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS pos FROM 'orders'";
        let paths = super::super::source_leaves(statement).unwrap();
        for bindings in [names.as_slice(), &[]] {
            let declared = NativeSqlDeclaration::new(statement, bindings, BTreeMap::new()).unwrap();
            assert!(matches!(
                declared.query,
                SqlDeclarationBody::Canonical { .. }
            ));
            assert_eq!(
                declared.sources.keys().cloned().collect::<BTreeSet<_>>(),
                paths
            );
            assert!(declared.input_uses.is_empty());
        }
    }

    #[test]
    fn transitive_cte_uses_preserve_replay_and_schema_admission() {
        let inputs = [binding("events")];
        let sql = "WITH a AS (SELECT id FROM events), b AS
                   (SELECT id FROM a UNION ALL SELECT id FROM a)
                   SELECT id FROM b UNION ALL SELECT id FROM b";
        let declared = NativeSqlDeclaration::new(sql, &inputs, BTreeMap::new()).unwrap();
        assert_eq!(declared.input_uses, BTreeMap::from([(0, 4)]));
        let files = NativeSqlDeclaration::new(sql, &[], BTreeMap::new()).unwrap();
        assert_eq!(files.sources.values().copied().collect::<Vec<_>>(), [2]);

        let pivot = NativeRelationDeclaration::sql(
            r#"SELECT * FROM PIVOT((SELECT 1 AS id,'a' AS category,4 AS amount),
               '{"index":"id","columns":"category","values":"amount","aggregate":"sum"}') AS p"#,
            vec![],
        )
        .unwrap();
        let dynamic = vec![("events".to_string(), Arc::new(pivot))];
        for (consumer, reason) in [
            (
                "b AS MATERIALIZED (SELECT * FROM a) SELECT * FROM b",
                "static parameter-independent",
            ),
            (
                "b AS (SELECT * FROM a) SELECT (SELECT id FROM b) AS x FROM 'missing.vortex'",
                "statically bound",
            ),
        ] {
            let sql = format!("WITH a AS (SELECT * FROM events), {consumer}");
            let error = NativeRelationDeclaration::sql(&sql, dynamic.clone())
                .err()
                .unwrap();
            assert!(error.to_string().contains(reason), "{error}");
        }
    }

    #[test]
    fn discovery_and_declaration_preserve_the_authoritative_denial() {
        let sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS pos FROM orders QUALIFY pos = 1";
        let error = super::super::source_leaves(sql).unwrap_err();
        assert!(error.to_string().contains("QUALIFY"));
        assert_eq!(super::super::source_count(sql).unwrap_err(), error);
        for names in [vec![], vec![binding("orders")]] {
            assert_eq!(
                NativeSqlDeclaration::new(sql, &names, BTreeMap::new())
                    .err()
                    .unwrap(),
                error
            );
        }
    }
}
