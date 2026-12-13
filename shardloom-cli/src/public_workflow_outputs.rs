//! Write declarations are inert and shared by all frontends. The filesystem is
//! checked by the native writer before any input is consumed and again when
//! staging the publication. A plan never certifies a particular destination.
use super::{
    Diagnostic, DiagnosticCategory, DiagnosticCode, DiagnosticSeverity, FallbackStatus,
    PublicWorkflowRoutePlan, PublicWorkflowRoutePlanResult, PublicWorkflowRouteRequest,
    blocked_route, native_vortex_sink_format_blocked_route, output_required_route,
};
use shardloom_vortex::VortexLocalPrimitiveRowExportFormat as Format;
use std::{collections::BTreeSet, path::PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NativeVortexPrimitiveRowExportTarget {
    pub(super) role: &'static str,
    pub(super) format: Format,
    pub(super) path: PathBuf,
}

pub(super) fn declared_targets(
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlanResult<Vec<NativeVortexPrimitiveRowExportTarget>> {
    use shardloom_vortex::local_primitives::MAX_OUTPUT_TARGETS;
    let Some(output_ref) = request
        .output_ref
        .as_deref()
        .filter(|path| !path.trim().is_empty())
    else {
        return Err(Box::new(output_required_route("route", "native write")));
    };
    if request.fanout_outputs.len() >= MAX_OUTPUT_TARGETS {
        return Err(native_vortex_row_export_fanout_blocked_route(
            "cg21.route.fanout_limit",
            "too many output targets",
            format!("at most {MAX_OUTPUT_TARGETS} targets including the primary are admitted"),
            "reduce the number of fanout targets",
        ));
    }
    let primary_format = requested_writer(&request.requested_output).ok_or_else(|| {
        Box::new(native_vortex_sink_format_blocked_route(
            &request.requested_output,
        ))
    })?;
    let mut targets = vec![NativeVortexPrimitiveRowExportTarget {
        role: "primary",
        format: primary_format,
        path: PathBuf::from(output_ref),
    }];
    for fanout_output in &request.fanout_outputs {
        targets.push(native_vortex_parse_row_export_fanout_target(fanout_output)?);
    }
    validate_declared_targets(&targets)?;
    Ok(targets)
}

pub(super) fn writer_format(name: &str) -> Option<Format> {
    match name {
        "json" => Some(Format::Json),
        "jsonl" => Some(Format::Jsonl),
        "csv" => Some(Format::Csv),
        "vortex" => Some(Format::Vortex),
        "parquet" => Some(Format::Parquet),
        "arrow_ipc" | "arrow-ipc" => Some(Format::ArrowIpc),
        "avro" => Some(Format::Avro),
        "orc" => Some(Format::Orc),
        _ => None,
    }
}

pub(super) fn requested_writer(output: &str) -> Option<Format> {
    writer_format(output.strip_prefix("write_")?)
}

fn native_vortex_parse_row_export_fanout_target(
    value: &str,
) -> PublicWorkflowRoutePlanResult<NativeVortexPrimitiveRowExportTarget> {
    let Some((format_raw, path_raw)) = value.split_once('=') else {
        return Err(native_vortex_row_export_fanout_blocked_route(
            "py-vortex-route-unify-1.native_vortex_fanout_payload_invalid",
            "native Vortex primitive row-export fanout requires format=local-path",
            format!("fanout_payload={value}"),
            "pass --fanout-output jsonl=path or --fanout-output csv=path",
        ));
    };
    if path_raw.trim().is_empty() {
        return Err(native_vortex_row_export_fanout_blocked_route(
            "py-vortex-route-unify-1.native_vortex_fanout_payload_invalid",
            "native Vortex primitive row-export fanout path is empty",
            format!("fanout_payload={value}"),
            "pass --fanout-output jsonl=path or --fanout-output csv=path",
        ));
    }
    let Some(format) = writer_format(&format_raw.trim().to_ascii_lowercase()) else {
        return Err(native_vortex_row_export_fanout_blocked_route(
            "py-vortex-route-unify-1.native_vortex_fanout_sink_format_missing",
            "native output fanout requires an admitted output format",
            format!(
                "fanout_format={format_raw} admitted_fanout_formats=vortex,json,jsonl,csv,parquet,arrow_ipc,avro,orc"
            ),
            "use an admitted format=path fanout target",
        ));
    };
    Ok(NativeVortexPrimitiveRowExportTarget {
        role: "fanout",
        format,
        path: PathBuf::from(path_raw),
    })
}

fn validate_declared_targets(
    targets: &[NativeVortexPrimitiveRowExportTarget],
) -> PublicWorkflowRoutePlanResult<()> {
    let mut seen = BTreeSet::new();
    for target in targets {
        let key = target
            .path
            .components()
            .collect::<PathBuf>()
            .to_string_lossy()
            .replace('\\', "/")
            .to_ascii_lowercase();
        if !seen.insert(key) {
            return Err(native_vortex_row_export_fanout_blocked_route(
                "py-vortex-route-unify-1.native_vortex_fanout_duplicate_output",
                "native Vortex primitive row-export fanout output path is duplicated",
                format!(
                    "duplicate_output_path={} role={} format={}",
                    target.path.display(),
                    target.role,
                    target.format.as_str()
                ),
                "choose distinct primary and fanout output paths",
            ));
        }
    }
    Ok(())
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(super) fn writer_targets(
    targets: &[NativeVortexPrimitiveRowExportTarget],
) -> Vec<(PathBuf, Format)> {
    targets.iter().map(|t| (t.path.clone(), t.format)).collect()
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(super) fn preflight(
    plan: &PublicWorkflowRoutePlan,
    request: &PublicWorkflowRouteRequest,
) -> Result<(), super::ShardLoomError> {
    if let Some(targets) = plan.action.targets() {
        let mut conflict = false;
        super::resident_relational::visit_declared_files(request, |source| {
            conflict |= targets.iter().any(|target| target.path == source);
        })?;
        if conflict {
            return Err(super::ShardLoomError::InvalidOperation(
                "source and output must be different files. Choose a new output path. No fallback execution was attempted.".into(),
            ));
        }
        shardloom_vortex::local_primitives::output_fanout::preflight_targets(
            &writer_targets(targets),
            request.allow_overwrite,
        )?;
    }
    Ok(())
}

fn native_vortex_row_export_fanout_blocked_route(
    blocker_id: &'static str,
    message: &'static str,
    reason: String,
    next_action: &'static str,
) -> Box<PublicWorkflowRoutePlan> {
    Box::new(blocked_route(
        blocker_id,
        message,
        Diagnostic::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::InvalidInput,
            message.to_string(),
            Some("public_workflow_route.fanout_outputs".to_string()),
            Some(reason),
            Some(next_action.to_string()),
            FallbackStatus::disabled_by_policy(),
        ),
    ))
}
