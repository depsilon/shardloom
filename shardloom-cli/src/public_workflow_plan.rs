//! One admitted action drives execution and reporting. Public route IDs and
//! command names are stable labels derived at the boundary.
use super::{
    CommandStatus, Diagnostic, NativeVortexPrimitiveRowExportTarget as Target,
    PreparedLocalWorkflowRun, PublicVortexPrimitive, PublicWorkflowRoutePlanResult,
    PublicWorkflowRouteRequest, is_write_request, workflow_outputs,
};

/// A compiled capability is shared by admission and the public explanation.
/// Text sinks on primitive streams need no binary writer, but fanout and
/// relational delivery do. A native Vortex copy needs no compatibility reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RequiredFeatures {
    Default,
    VortexPreparation,
    LocalPreparation,
    Primitive,
    Writer,
    Compatibility,
}

impl RequiredFeatures {
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::VortexPreparation => "vortex-write",
            Self::LocalPreparation => "vortex-write,universal-format-io",
            Self::Primitive => "vortex-local-primitives",
            Self::Writer => "vortex-local-primitives,vortex-write",
            Self::Compatibility => "vortex-local-primitives,vortex-write,universal-format-io",
        }
    }

    pub(super) const fn enabled(self) -> bool {
        match self {
            Self::Default => true,
            Self::VortexPreparation => cfg!(feature = "vortex-write"),
            Self::LocalPreparation => {
                super::sql_local_source_runtime::compatibility_preparation_enabled()
            }
            Self::Primitive => cfg!(all(feature = "vortex-local-primitives", unix)),
            Self::Writer => Self::Primitive.enabled() && Self::VortexPreparation.enabled(),
            Self::Compatibility => Self::Primitive.enabled() && Self::LocalPreparation.enabled(),
        }
    }

    fn for_targets(targets: &[Target], relational: bool) -> Self {
        if targets.iter().any(|t| t.format.is_compatibility_binary()) {
            Self::Compatibility
        } else if relational
            || targets.len() > 1
            || targets
                .iter()
                .any(|t| t.format.is_structured_projection_export())
        {
            Self::Writer
        } else {
            Self::Primitive
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WorkflowAction {
    Blocked(Option<RequiredFeatures>),
    PrepareVortex,
    PrepareLocal,
    PrepareAndRun(Box<PreparedLocalWorkflowRun>),
    Profile,
    Primitive(PublicVortexPrimitive),
    Export(PublicVortexPrimitive, Vec<Target>),
    RelationalCollect,
    RelationalWrite(Vec<Target>),
}

impl WorkflowAction {
    // A primitive is a specialized, already admitted declaration. A complete
    // relational plan supplies its own projection and does not need a hint.
    pub(super) fn query(
        request: &PublicWorkflowRouteRequest,
        primitive: Option<PublicVortexPrimitive>,
    ) -> PublicWorkflowRoutePlanResult<Self> {
        if is_write_request(request) {
            let targets = workflow_outputs::declared_targets(request)?;
            Ok(match primitive {
                Some(kind) => Self::Export(kind, targets),
                None => Self::RelationalWrite(targets),
            })
        } else {
            Ok(match primitive {
                Some(kind) => Self::Primitive(kind),
                None => Self::RelationalCollect,
            })
        }
    }

    pub(super) fn required_features(&self, preparation: bool) -> Option<RequiredFeatures> {
        Some(match self {
            Self::Blocked(gate) => return *gate,
            Self::Profile => RequiredFeatures::Default,
            Self::PrepareLocal => RequiredFeatures::LocalPreparation,
            Self::PrepareVortex => RequiredFeatures::VortexPreparation,
            Self::PrepareAndRun(_) => RequiredFeatures::Compatibility,
            Self::RelationalCollect | Self::RelationalWrite(_) if preparation => {
                RequiredFeatures::Compatibility
            }
            Self::RelationalWrite(targets) => RequiredFeatures::for_targets(targets, true),
            Self::Export(_, targets) => RequiredFeatures::for_targets(targets, false),
            Self::Primitive(_) | Self::RelationalCollect => RequiredFeatures::Primitive,
        })
    }

    pub(super) fn native(&self) -> &Self {
        match self {
            Self::PrepareAndRun(prepared) => &prepared.plan.action,
            _ => self,
        }
    }

    pub(super) fn targets(&self) -> Option<&[Target]> {
        match self.native() {
            Self::RelationalWrite(targets) | Self::Export(_, targets) => Some(targets),
            _ => None,
        }
    }

    pub(super) const fn is_relational(&self) -> bool {
        matches!(self, Self::RelationalCollect | Self::RelationalWrite(_))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PublicWorkflowRoutePlan {
    pub(super) status: CommandStatus,
    pub(super) route_status: &'static str,
    pub(super) action: WorkflowAction,
    pub(super) start_state: &'static str,
    pub(super) vortex_normalization_point: &'static str,
    pub(super) execution_mode: &'static str,
    pub(super) preparation_included: bool,
    pub(super) query_timing_starts_after_preparation: bool,
    pub(super) blocker_id: &'static str,
    pub(super) blocker_reason: &'static str,
    pub(super) diagnostics: Vec<Diagnostic>,
}

impl PublicWorkflowRoutePlan {
    pub(super) fn requiring(mut self, features: RequiredFeatures) -> Self {
        debug_assert!(matches!(self.action, WorkflowAction::Blocked(_)));
        self.action = WorkflowAction::Blocked(Some(features));
        self
    }

    pub(super) const fn route_id(&self) -> &'static str {
        match self.action {
            WorkflowAction::Blocked(_) => "blocked",
            WorkflowAction::PrepareVortex => "native_vortex_artifact_prepare",
            WorkflowAction::PrepareLocal => "local_file_prepare_once",
            WorkflowAction::PrepareAndRun(_) => "local_file_prepare_once_first_query",
            WorkflowAction::Profile => "native_vortex_user_profile",
            WorkflowAction::Primitive(primitive) => primitive.route_id(),
            WorkflowAction::Export(..) => "native_vortex_primitive_row_export",
            WorkflowAction::RelationalCollect => "native_vortex_relational_collect",
            WorkflowAction::RelationalWrite(_) => "native_vortex_relational_write",
        }
    }

    pub(super) const fn resolved_internal_command(&self) -> &'static str {
        match self.action {
            WorkflowAction::Blocked(_) => "not_resolved",
            WorkflowAction::PrepareVortex | WorkflowAction::PrepareLocal => "vortex-prepare",
            WorkflowAction::PrepareAndRun(_) => "vortex-prepare->native-vortex",
            WorkflowAction::Profile => "vortex-metadata-summary",
            WorkflowAction::Primitive(primitive) => primitive.resolved_internal_command(),
            WorkflowAction::Export(..) => "vortex-local-primitive-row-export",
            WorkflowAction::RelationalCollect | WorkflowAction::RelationalWrite(_) => {
                "native-vortex-relational"
            }
        }
    }
}

pub(super) fn admitted_route(
    action: WorkflowAction,
    start_state: &'static str,
    vortex_normalization_point: &'static str,
    execution_mode: &'static str,
    preparation_included: bool,
    query_timing_starts_after_preparation: bool,
) -> PublicWorkflowRoutePlan {
    if let Some(gate) = action.required_features(preparation_included)
        && !gate.enabled()
    {
        return blocked_route(
            "cg21.route.output_feature_gated",
            "the requested writer is unavailable in this build",
            Diagnostic::unsupported(
                super::DiagnosticCode::NotImplemented,
                "public_workflow_route.required_feature_gate",
                format!("the complete output declaration requires {}", gate.label()),
                Some("use a release-user-surfaces build".to_string()),
            ),
        )
        .requiring(gate);
    }
    PublicWorkflowRoutePlan {
        status: CommandStatus::Success,
        route_status: "admitted",
        action,
        start_state,
        vortex_normalization_point,
        execution_mode,
        preparation_included,
        query_timing_starts_after_preparation,
        blocker_id: "none",
        blocker_reason: "none",
        diagnostics: Vec::new(),
    }
}

pub(super) fn blocked_route(
    blocker_id: &'static str,
    blocker_reason: &'static str,
    diagnostic: Diagnostic,
) -> PublicWorkflowRoutePlan {
    PublicWorkflowRoutePlan {
        status: CommandStatus::Unsupported,
        route_status: "blocked",
        action: WorkflowAction::Blocked(None),
        start_state: "blocked",
        vortex_normalization_point: "not_applicable",
        execution_mode: "blocked",
        preparation_included: false,
        query_timing_starts_after_preparation: false,
        blocker_id,
        blocker_reason,
        diagnostics: vec![diagnostic],
    }
}
