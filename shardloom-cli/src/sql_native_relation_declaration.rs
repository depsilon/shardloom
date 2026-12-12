//! Parsed SQL templates use the same immutable inputs as typed declarations.
//! Source names bind into syntax slots; no SQL string or data is substituted.

use super::{
    BTreeMap, BTreeSet, BoundRelations, DatasetUri, Expression, Lowered, Lowerer, NativeResult,
    ParsedRelationLeaf, ParsedRelationQuery, Plan, VortexRelationalPreparation, dynamic,
    observation, parsed_native_query, predicate, relation_sources, scalar, unsupported_sql_error,
    validate_sql_identifier, visit,
};
use shardloom_exec::compute_pool::CancellationToken;
use std::sync::Arc;

pub(crate) struct ResolvedSources {
    pub(crate) uris: BTreeMap<ParsedRelationLeaf, Vec<DatasetUri>>,
    pub(crate) native_files: Vec<DatasetUri>,
}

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
        plan: Box<shardloom_plan::sql_binder::BoundSqlPlan>,
        requirements: super::canonical::Requirements,
        bound_names: Vec<String>,
        raw_sql: String,
    },
}

pub(crate) struct NativeSqlDeclaration {
    query: SqlDeclarationBody,
    pub(crate) metadata_bytes: usize,
    pub(crate) sources: BTreeMap<ParsedRelationLeaf, u8>,
    pub(crate) input_uses: BTreeMap<usize, usize>,
    pub(crate) depth: usize,
    pub(crate) recursive_depth: usize,
    pub(crate) dynamic: bool,
    parameters: BTreeMap<String, Expression>,
    observation: Option<String>,
}

impl NativeSqlDeclaration {
    pub(crate) fn has_unnamed_aggregate(&self) -> bool {
        matches!(&self.query, SqlDeclarationBody::Legacy(ParsedRelationQuery::Select(select))
            if select.aggregates.iter().any(|measure| measure.alias.is_none()))
    }

    pub(crate) fn parameter_names(raw: &str) -> NativeResult<Vec<String>> {
        relation_sources::validate_query_structure(raw)?;
        Ok(super::parameters::names(raw)?.into_iter().collect())
    }

    pub(crate) fn new(
        raw: &str,
        relations: &[(String, Arc<crate::native::NativeRelationDeclaration>)],
        parameters: BTreeMap<String, Expression>,
    ) -> NativeResult<Self> {
        super::parameters::validate(raw, &parameters)?;
        let names = relations
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        let mut legacy = match super::native_syntax(raw)? {
            super::NativeSyntax::Legacy(query) => query,
            super::NativeSyntax::Canonical(plan) => {
                let summary = super::canonical::inspect_canonical_plan(&plan, &names)?;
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
                            bound_names: names,
                            raw_sql: raw.to_owned(),
                        },
                        metadata_bytes: summary.metadata_bytes,
                        sources: summary.sources,
                        input_uses: summary.input_uses,
                        depth: summary.depth,
                        recursive_depth: 0,
                        dynamic: false,
                        parameters,
                        observation: None,
                    });
                }
            }
        };
        relation_sources::scopes::bind_inputs(&mut legacy, &names)?;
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
            metadata_bytes,
            sources,
            input_uses,
            depth,
            recursive_depth,
            dynamic,
            parameters,
            observation: None,
        })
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

    pub(crate) fn observe(&mut self, name: &str) -> NativeResult<()> {
        validate_sql_identifier(name)?;
        match &self.query {
            SqlDeclarationBody::Legacy(query) => {
                observation::validate(query)?;
                self.observation = Some(name.to_ascii_lowercase());
                Ok(())
            }
            SqlDeclarationBody::Canonical {
                bound_names,
                raw_sql,
                ..
            } => {
                let Ok(mut legacy) = parsed_native_query(raw_sql) else {
                    return Err(unsupported_sql_error(
                        "OBSERVE is not admitted on canonical multi-join plans",
                    ));
                };
                relation_sources::scopes::bind_inputs(&mut legacy, bound_names)?;
                observation::validate(&legacy)?;
                self.query = SqlDeclarationBody::Legacy(legacy);
                self.observation = Some(name.to_ascii_lowercase());
                Ok(())
            }
        }
    }

    pub(crate) fn lower(
        &self,
        schemas: &mut VortexRelationalPreparation<'_>,
        cancellation: &CancellationToken,
        state: NativeSqlLowering,
        memo: &mut super::LoweringMemo,
    ) -> NativeResult<Lowered> {
        let mut resolver =
            |leaf: &ParsedRelationLeaf, _: Option<&shardloom_exec::live_memory::LiveMemoryPool>| {
                state
                    .sources
                    .uris
                    .get(leaf)
                    .cloned()
                    .ok_or_else(|| unsupported_sql_error("bound SQL source was not declared"))
            };
        let mut lowerer = Lowerer {
            schemas,
            memo,
            frontier: None,
            serial: 0,
            resolve_source: &mut resolver,
            declaration: Some(dynamic::Declaration {
                sources: state.sources.clone(),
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
            return match &self.observation {
                Some(name) => lowerer.observation(&query, name),
                None => lowerer.query(&query),
            };
        }
        match (&self.query, &self.observation) {
            (SqlDeclarationBody::Legacy(query), Some(name)) => lowerer.observation(query, name),
            (SqlDeclarationBody::Legacy(query), None) => lowerer.query(query),
            (
                SqlDeclarationBody::Canonical {
                    plan, bound_names, ..
                },
                None,
            ) => super::canonical::lower_bound_sql_plan(plan, bound_names, &mut lowerer),
            (SqlDeclarationBody::Canonical { .. }, Some(_)) => Err(unsupported_sql_error(
                "OBSERVE is not admitted on canonical multi-join plans",
            )),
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
    let mut resolver =
        |_: &ParsedRelationLeaf, _: Option<&shardloom_exec::live_memory::LiveMemoryPool>| {
            Err(unsupported_sql_error(
                "source resolution is not part of bound-plan pruning",
            ))
        };
    let mut memo = super::LoweringMemo::new(schemas)?;
    let mut lowerer = Lowerer {
        schemas,
        memo: &mut memo,
        frontier: None,
        serial: 0,
        resolve_source: &mut resolver,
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
        assert_eq!(path.path, std::path::Path::new("orders"));
        assert!(super::super::is_relational(statement).unwrap());
        assert!(!super::super::is_plain_select(statement).unwrap());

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
        assert_eq!(super::super::is_plain_select(sql).unwrap_err(), error);
        assert_eq!(super::super::is_relational(sql).unwrap_err(), error);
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
