//! SQL syntax and compatibility names. Native plans own provider admission.

use super::{
    PublicVortexPrimitive, PublicWorkflowRoutePlan, PublicWorkflowRouteRequest, ShardLoomError,
    effective_public_workflow_request, normalized_vortex_primitive, resident_relational,
    sql_local_source_runtime,
};
use shardloom_vortex::local_primitives::prepared_relational;

/// Compatibility names travel with the output declaration. An unaliased
/// measure used to expose its projection position on primitive file types.
/// Determine that once from the original projection, then use the actual
/// admitted fields to decide which names apply. Never construct a second SQL
/// statement or prepare a second file provider for naming.
pub(super) struct FileAggregateNames {
    aliases: Vec<(usize, String)>,
    aggregate: String,
    predicate: Option<String>,
    signed_offset: bool,
}

impl FileAggregateNames {
    pub(super) fn from_sql(statement: &str) -> Option<Self> {
        if !statement.contains('(') {
            return None;
        }
        let shape = super::parse_native_vortex_sql_single_source_shape(statement)?;
        let mut aliases = Vec::new();
        let mut signed_offset = false;
        for (index, item) in super::split_sql_projection_list(&shape.projection)
            .into_iter()
            .enumerate()
        {
            if let Some(measure) = super::scalar_aggregate_measure_from_sql(index, item) {
                signed_offset |= measure.payload.get("argument_offset").is_some();
                if super::sql_explicit_alias(item).is_none() {
                    aliases.push((index, measure.alias));
                }
            } else if let Some(expression) = super::parse_sql_group_expression(item) {
                signed_offset |= expression.payload["function"] == "add_offset";
            }
        }
        if aliases.is_empty() {
            return None;
        }
        let mut request = PublicWorkflowRouteRequest::new(String::new());
        request.input_uri = Some(shape.source_ref.clone());
        request.input_format = Some("vortex".into());
        let payload = super::infer_native_vortex_sql_primitive_payload(shape, &request)?;
        Some(Self {
            aliases,
            signed_offset,
            aggregate: payload.aggregate?,
            predicate: payload.predicate,
        })
    }

    pub(super) fn bind(
        &self,
        uri: &shardloom_core::DatasetUri,
        schemas: &mut prepared_relational::VortexRelationalPreparation<'_>,
    ) -> Result<Vec<(usize, String)>, ShardLoomError> {
        let mut request = PublicWorkflowRouteRequest::new(String::new());
        request.vortex_aggregate = Some(self.aggregate.clone());
        request.vortex_predicate.clone_from(&self.predicate);
        let (primitive, _) = super::native_vortex_request_and_arg(
            &request,
            PublicVortexPrimitive::Aggregate,
            uri.clone(),
        )?;
        if schemas.file_requires_relational(&primitive)? && !self.signed_offset {
            return Ok(Vec::new());
        }
        Ok(self.aliases.clone())
    }
}

pub(super) fn route(request: &PublicWorkflowRouteRequest) -> Option<PublicWorkflowRoutePlan> {
    let statement = request.sql_statement.as_deref()?;
    if request.requested_output == "prepare" {
        return None;
    }
    if request.input_format.as_deref() != Some("vortex")
        && request.execution_policy == "native_vortex"
    {
        return None;
    }
    if matches!(
        sql_local_source_runtime::native_relational::is_plain_select(statement),
        Ok(false)
    ) {
        return None;
    }
    // Specialized native primitives admit additional SELECT forms. Check them
    // before letting relational admission preserve a shared-parser diagnostic.
    let effective = effective_public_workflow_request(request);
    let request = &effective;
    if !request.fanout_outputs.is_empty() {
        return resident_relational::route_admitted_statement(request);
    }
    let optimized = matches!(
        normalized_vortex_primitive(request),
        Some(
            PublicVortexPrimitive::Count
                | PublicVortexPrimitive::CountWhere
                | PublicVortexPrimitive::Project
                | PublicVortexPrimitive::Filter
                | PublicVortexPrimitive::FilterProject
                | PublicVortexPrimitive::Aggregate
                | PublicVortexPrimitive::SortRows
        )
    );
    if !optimized {
        return resident_relational::route_admitted_statement(request);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::super::{
        CommandStatus, DiagnosticCode, PublicWorkflowRouteRequest, plan_public_workflow_route,
        route_fields,
    };

    #[test]
    fn public_sql_invalid_distinct_aggregates_keep_parser_diagnostics_before_io() {
        for expression in [
            "VAR_POP(DISTINCT id)",
            "COVAR_POP(DISTINCT id,id)",
            "COUNT(DISTINCT *)",
        ] {
            for input_format in ["vortex", "csv"] {
                for output in [
                    "collect",
                    "write_vortex",
                    "write_parquet",
                    "write_arrow_ipc",
                    "write_avro",
                    "write_orc",
                    "write_json",
                    "write_jsonl",
                    "write_csv",
                ] {
                    let statement = format!(
                        "SELECT {expression} FROM 'target/syntax-must-not-open.{input_format}'"
                    );
                    let mut args = vec![
                        "sql",
                        "--sql",
                        &statement,
                        "--request",
                        output,
                        "--bounded",
                        "true",
                    ];
                    if output != "collect" {
                        args.extend(["--output", "target/syntax-must-not-write"]);
                    }
                    let request =
                        PublicWorkflowRouteRequest::parse(args.into_iter().map(str::to_owned))
                            .unwrap();
                    let plan = plan_public_workflow_route(&request);
                    assert_eq!(plan.status, CommandStatus::Unsupported);
                    assert_eq!(plan.diagnostics.len(), 1);
                    let diagnostic = &plan.diagnostics[0];
                    assert_eq!(diagnostic.code, DiagnosticCode::UnsupportedSql);
                    assert!(
                        diagnostic.message.contains("DISTINCT"),
                        "{expression} {input_format} {output}: {diagnostic:?}"
                    );
                    assert!(!diagnostic.fallback.attempted);
                    assert!(!plan.preparation_included);
                    let fields = route_fields(&request, &plan);
                    for key in [
                        "runtime_execution",
                        "source_io_performed",
                        "fallback_attempted",
                        "external_engine_invoked",
                    ] {
                        assert_eq!(
                            fields
                                .iter()
                                .find(|(name, _)| name == key)
                                .map(|(_, value)| value.as_str()),
                            Some("false"),
                            "{expression} {input_format} {output} {key}",
                        );
                    }
                    assert!(
                        fields
                            .iter()
                            .any(|(key, value)| { key == "side_effect_free" && value == "true" })
                    );
                }
            }
        }
    }
}
