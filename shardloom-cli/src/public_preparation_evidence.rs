//! Attach preparation facts independently from completed scan observations.
//! Preparation can make metadata available but cannot certify its later use.

use super::{PublicWorkflowRoutePlan, PublicWorkflowRouteRequest, sql_local_source_runtime};
#[cfg(all(feature = "vortex-local-primitives", unix))]
use shardloom_vortex::local_primitives::prepared_relational::ExecutedVortexRelational;

type Fields = Vec<(String, String)>;
const CONSUMED: &str = "public_workflow_prepared_olap_embedded_layout_metadata_consumed";

#[derive(Default)]
pub(super) struct DeliveryFields {
    pub(super) values: Fields,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    generation: Option<String>,
}

impl DeliveryFields {
    pub(super) fn prepared(
        values: Fields,
        preparation: &sql_local_source_runtime::PublicWorkflowVortexPreparation,
    ) -> Self {
        #[cfg(all(
            feature = "vortex-local-primitives",
            unix,
            feature = "vortex-write",
            feature = "universal-format-io"
        ))]
        let generation = preparation
            .identity
            .as_ref()
            .map(|id| id.artifact_generation_fingerprint());
        #[cfg(not(all(
            feature = "vortex-local-primitives",
            unix,
            feature = "vortex-write",
            feature = "universal-format-io"
        )))]
        let _ = preparation;
        Self {
            values,
            #[cfg(all(
                feature = "vortex-local-primitives",
                unix,
                feature = "vortex-write",
                feature = "universal-format-io"
            ))]
            generation,
            #[cfg(all(
                feature = "vortex-local-primitives",
                unix,
                not(all(feature = "vortex-write", feature = "universal-format-io"))
            ))]
            generation: None,
        }
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl From<Fields> for DeliveryFields {
    fn from(values: Fields) -> Self {
        Self {
            values,
            generation: None,
        }
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl DeliveryFields {
    pub(super) fn with_prefix(mut self, mut fields: Fields) -> Self {
        fields.append(&mut self.values);
        self.values = fields;
        self
    }

    pub(super) fn completed(self, execution: &ExecutedVortexRelational) -> Fields {
        let metadata_answer = execution
            .primitive_execution
            .as_ref()
            .and_then(|report| report.scan_columns.as_ref())
            .is_some_and(|columns| columns.metadata_completed);
        self.scanned(&execution.native_io_certificate.file_scans, metadata_answer)
    }

    pub(super) fn scanned(
        mut self,
        scans: &shardloom_core::native_file_scan::NativeFileScanEvidence,
        metadata_answer: bool,
    ) -> Fields {
        use shardloom_core::native_file_scan::NativeFileScanRoute;
        let Some(generation) = self.generation else {
            return self.values;
        };
        // The inner native plan does not describe its outer prepare_once stage.
        if let Some((_, value)) = self
            .values
            .iter_mut()
            .find(|(key, _)| key == "public_workflow_preparation_included")
        {
            *value = "true".into();
        }
        // A join can consult the other input. Credit only the generation
        // named by this attachment. A bare projection or a zero-row output
        // is not by itself evidence of pruning or a metadata-only answer.
        let consumed = scans.contracts.iter().any(|scan| {
            scan.invocations != 0
                && scans
                    .sources
                    .get(scan.source)
                    .is_some_and(|source| source.generation_fingerprint == generation)
                && (scan.whole_file_pruning_checks != 0
                    || (scan.provider_scan_invocations == Some(0)
                        && (scan.route == NativeFileScanRoute::MetadataCount
                            || (scan.route == NativeFileScanRoute::Aggregate && metadata_answer))))
        });
        if consumed
            && let Some((_, value)) = self.values.iter_mut().find(|(key, _)| key == CONSUMED)
        {
            *value = "true".into();
        }
        self.values
    }
}

fn ingest_performed(
    preparation: &sql_local_source_runtime::PublicWorkflowVortexPreparation,
) -> String {
    preparation
        .fields
        .iter()
        .find(|(key, _)| key == "public_workflow_preparation_vortex_ingest_performed")
        .map_or_else(|| "not_reported".into(), |(_, value)| value.clone())
}

pub(super) fn local_prepared_vortex_execution_attachment_fields(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    preparation: &mut sql_local_source_runtime::PublicWorkflowVortexPreparation,
    has_right_input: bool,
) -> Vec<(String, String)> {
    let mut fields = vec![
        (
            "public_workflow_local_source_route_id".to_string(),
            plan.route_id().to_string(),
        ),
        (
            "public_workflow_local_source_resolved_internal_command".to_string(),
            plan.resolved_internal_command().to_string(),
        ),
        (
            "public_workflow_local_source_format".to_string(),
            request
                .input_format
                .as_deref()
                .unwrap_or("not_declared")
                .to_string(),
        ),
        (
            "public_workflow_local_source_vortex_normalization_point".to_string(),
            "VortexPreparedState".to_string(),
        ),
        (
            "public_workflow_local_source_execution_mode".to_string(),
            "prepared_vortex_then_native_vortex".to_string(),
        ),
        (
            "public_workflow_local_source_preparation_included".to_string(),
            "true".to_string(),
        ),
        (
            "public_workflow_local_source_query_timing_starts_after_preparation".to_string(),
            "true".to_string(),
        ),
        (
            "public_workflow_local_source_vortex_ingest_performed".to_string(),
            ingest_performed(preparation),
        ),
        (
            "public_workflow_local_source_prepared_vortex_path".to_string(),
            preparation.target_path.display().to_string(),
        ),
        (
            "public_workflow_local_source_right_input_prepared".to_string(),
            has_right_input.to_string(),
        ),
    ];
    let olap_fields = local_prepared_olap_query_attachment_fields(&preparation.fields);
    fields.append(&mut preparation.fields);
    fields.extend(olap_fields);
    fields
}

pub(super) fn local_prepared_olap_query_attachment_fields(
    preparation_fields: &[(String, String)],
) -> Fields {
    // Fixed report order with borrowed values. Prefer the Vortex namespace
    // for each individual field, preserving the first value within a prefix.
    let mut state = [
        ("query_time_contract", None),
        ("artifact_model", None),
        ("metadata_pruning_contract", None),
        ("embedded_layout_statistics_contract", None),
        ("query_answer_sidecar_status", None),
        ("evidence_persistence", None),
        ("external_manifest_written", None),
        ("layout_inventory_status", None),
        ("layout_inventory_digest", None),
        ("layout_footer_row_count", None),
        ("layout_footer_segment_count", None),
        ("layout_footer_statistics_status", None),
        ("layout_footer_encoding_layout_status", None),
        ("layout_footer_approx_bytes", None),
        ("layout_footer_dtype_summary", None),
        ("layout_per_column_metadata_contract", None),
        ("layout_operator_selection_metadata_status", None),
        ("layout_metadata_persisted_in_artifact", None),
        ("exact_sidecar_family_count", None),
        ("status", None),
    ];
    for prefix in [
        "public_workflow_preparation_vortex_prepared_olap_state_",
        "public_workflow_preparation_prepared_olap_state_",
    ] {
        for (key, value) in preparation_fields {
            if let Some(name) = key.strip_prefix(prefix)
                && let Some((_, slot)) = state.iter_mut().find(|(field, _)| *field == name)
            {
                slot.get_or_insert(value.as_str());
            }
        }
    }
    let get = |name| {
        state
            .iter()
            .find(|(field, _)| *field == name)
            .and_then(|(_, value)| *value)
            .unwrap_or("not_reported")
    };
    let status = get("status");
    let query_time_contract = get("query_time_contract");
    let admitted = matches!(
        status,
        "prepared_olap_state_ready" | "prepared_olap_state_read_through_hit"
    ) && query_time_contract
        == "single_vortex_artifact_native_runtime_no_query_answer_sidecar";
    let mut fields = vec![
        (
            "public_workflow_prepared_olap_state_attached".to_string(),
            admitted.to_string(),
        ),
        (
            "public_workflow_prepared_olap_state_consumed".to_string(),
            "false".to_string(),
        ),
        (
            "public_workflow_prepared_olap_state_consumption_status".to_string(),
            if admitted {
                "attached_to_prepared_native_vortex_route_embedded_layout_metadata_available"
            } else {
                "not_admitted_for_query_time_attachment"
            }
            .to_string(),
        ),
        (CONSUMED.to_string(), "false".to_string()),
        (
            "public_workflow_prepared_olap_state_read_through_status".to_string(),
            if admitted {
                "attached_to_prepared_native_vortex_route_embedded_layout_metadata_available"
            } else {
                "not_admitted_for_query_time_read_through"
            }
            .to_string(),
        ),
    ];
    fields.extend(state.into_iter().map(|(name, value)| {
        let default = if name == "exact_sidecar_family_count" {
            "0"
        } else {
            "not_reported"
        };
        (
            format!("public_workflow_prepared_olap_state_{name}"),
            value.unwrap_or(default).to_owned(),
        )
    }));
    fields
}

pub(super) fn local_prepared_vortex_right_execution_attachment_fields(
    preparation: &mut sql_local_source_runtime::PublicWorkflowVortexPreparation,
) -> Vec<(String, String)> {
    let mut fields = vec![
        (
            "public_workflow_right_source_vortex_ingest_performed".to_string(),
            ingest_performed(preparation),
        ),
        (
            "public_workflow_right_source_prepared_vortex_path".to_string(),
            preparation.target_path.display().to_string(),
        ),
    ];
    fields.extend(preparation.fields.drain(..).map(|(key, value)| {
        (
            key.replacen(
                "public_workflow_preparation_",
                "public_workflow_right_preparation_",
                1,
            ),
            value,
        )
    }));
    fields
}
