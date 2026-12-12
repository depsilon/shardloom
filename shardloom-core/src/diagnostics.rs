/// Severity level for structured diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticSeverity {
    Info,
    Warning,
    Error,
    Fatal,
}

impl DiagnosticSeverity {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Fatal => "fatal",
        }
    }
}

/// Domain category for diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticCategory {
    UnsupportedFeature,
    InvalidInput,
    Configuration,
    Planning,
    Execution,
    VortexIo,
    Statistics,
    Pruning,
    Materialization,
    Translation,
    MetadataLoss,
    ObjectStore,
    ResourceBudget,
    ExternalEffect,
    ModelCall,
    ApiCall,
    Embedding,
    VectorSearch,
    NoFallbackPolicy,
}

impl DiagnosticCategory {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::UnsupportedFeature => "unsupported_feature",
            Self::InvalidInput => "invalid_input",
            Self::Configuration => "configuration",
            Self::Planning => "planning",
            Self::Execution => "execution",
            Self::VortexIo => "vortex_io",
            Self::Statistics => "statistics",
            Self::Pruning => "pruning",
            Self::Materialization => "materialization",
            Self::Translation => "translation",
            Self::MetadataLoss => "metadata_loss",
            Self::ObjectStore => "object_store",
            Self::ResourceBudget => "resource_budget",
            Self::ExternalEffect => "external_effect",
            Self::ModelCall => "model_call",
            Self::ApiCall => "api_call",
            Self::Embedding => "embedding",
            Self::VectorSearch => "vector_search",
            Self::NoFallbackPolicy => "no_fallback_policy",
        }
    }
}

/// Stable diagnostic code for machine-readable behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticCode {
    InvalidInput,
    ConfigurationError,
    NotImplemented,
    UnsupportedEncoding,
    UnsupportedDType,
    UnsupportedSql,
    UnsupportedUdf,
    UnsupportedEffect,
    UnsupportedOutputFormat,
    MissingStatistics,
    PruningInconclusive,
    MetadataLoss,
    MaterializationRequired,
    ExternalEffectDisabled,
    LlmCallDisabled,
    ApiCallDisabled,
    EmbeddingModelUnconfigured,
    VectorIndexUnavailable,
    ObjectStoreUnsupported,
    CommitNotAtomic,
    ResourceBudgetExceeded,
    Timeout,
    Cancelled,
    NoFallbackExecution,
}

impl DiagnosticCode {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::InvalidInput => "SL_INVALID_INPUT",
            Self::ConfigurationError => "SL_CONFIGURATION_ERROR",
            Self::NotImplemented => "SL_NOT_IMPLEMENTED",
            Self::UnsupportedEncoding => "SL_UNSUPPORTED_ENCODING",
            Self::UnsupportedDType => "SL_UNSUPPORTED_DTYPE",
            Self::UnsupportedSql => "SL_UNSUPPORTED_SQL",
            Self::UnsupportedUdf => "SL_UNSUPPORTED_UDF",
            Self::UnsupportedEffect => "SL_UNSUPPORTED_EFFECT",
            Self::UnsupportedOutputFormat => "SL_UNSUPPORTED_OUTPUT_FORMAT",
            Self::MissingStatistics => "SL_MISSING_STATISTICS",
            Self::PruningInconclusive => "SL_PRUNING_INCONCLUSIVE",
            Self::MetadataLoss => "SL_METADATA_LOSS",
            Self::MaterializationRequired => "SL_MATERIALIZATION_REQUIRED",
            Self::ExternalEffectDisabled => "SL_EXTERNAL_EFFECT_DISABLED",
            Self::LlmCallDisabled => "SL_LLM_CALL_DISABLED",
            Self::ApiCallDisabled => "SL_API_CALL_DISABLED",
            Self::EmbeddingModelUnconfigured => "SL_EMBEDDING_MODEL_UNCONFIGURED",
            Self::VectorIndexUnavailable => "SL_VECTOR_INDEX_UNAVAILABLE",
            Self::ObjectStoreUnsupported => "SL_OBJECT_STORE_UNSUPPORTED",
            Self::CommitNotAtomic => "SL_COMMIT_NOT_ATOMIC",
            Self::ResourceBudgetExceeded => "SL_RESOURCE_BUDGET_EXCEEDED",
            Self::Timeout => "SL_TIMEOUT",
            Self::Cancelled => "SL_CANCELLED",
            Self::NoFallbackExecution => "SL_NO_FALLBACK_EXECUTION",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FallbackStatus {
    pub attempted: bool,
    pub allowed: bool,
    pub engine: Option<String>,
    pub reason: String,
}

impl FallbackStatus {
    #[must_use]
    pub fn disabled_by_policy() -> Self {
        Self {
            attempted: false,
            allowed: false,
            engine: None,
            reason: "ShardLoom prohibits Spark, DataFusion, DuckDB, Polars, Velox, and other fallback execution engines.".to_string(),
        }
    }

    #[must_use]
    pub fn to_json(&self) -> String {
        format!(
            "{{\"attempted\":{},\"allowed\":{},\"engine\":{},\"reason\":{}}}",
            crate::output::json_bool(self.attempted),
            crate::output::json_bool(self.allowed),
            self.engine
                .as_ref()
                .map_or_else(|| "null".to_string(), |e| crate::output::json_string(e)),
            crate::output::json_string(&self.reason)
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: DiagnosticCode,
    pub severity: DiagnosticSeverity,
    pub category: DiagnosticCategory,
    pub message: String,
    pub feature: Option<String>,
    pub reason: Option<String>,
    pub suggested_next_step: Option<String>,
    pub fallback: FallbackStatus,
}

impl Diagnostic {
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        code: DiagnosticCode,
        severity: DiagnosticSeverity,
        category: DiagnosticCategory,
        message: impl Into<String>,
        feature: Option<String>,
        reason: Option<String>,
        suggested_next_step: Option<String>,
        fallback: FallbackStatus,
    ) -> Self {
        Self {
            code,
            severity,
            category,
            message: message.into(),
            feature,
            reason,
            suggested_next_step,
            fallback,
        }
    }

    #[must_use]
    pub fn unsupported(
        code: DiagnosticCode,
        feature: impl Into<String>,
        message: impl Into<String>,
        suggested_next_step: Option<String>,
    ) -> Self {
        Self::new(
            code,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            message,
            Some(feature.into()),
            Some("Feature is not yet implemented for native ShardLoom execution.".to_string()),
            suggested_next_step,
            FallbackStatus::disabled_by_policy(),
        )
    }

    /// Creates a stable materialization diagnostic for blocked decode/collection boundaries.
    #[must_use]
    pub fn materialization_required(
        feature: impl Into<String>,
        reason: impl Into<String>,
        suggested_next_step: impl Into<String>,
    ) -> Self {
        Self::new(
            DiagnosticCode::MaterializationRequired,
            DiagnosticSeverity::Error,
            DiagnosticCategory::Materialization,
            "Materialization is required but is not certified for this operation.",
            Some(feature.into()),
            Some(reason.into()),
            Some(suggested_next_step.into()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    /// Creates a stable object-store diagnostic for blocked remote/object-store behavior.
    #[must_use]
    pub fn object_store_blocked(
        feature: impl Into<String>,
        reason: impl Into<String>,
        suggested_next_step: impl Into<String>,
    ) -> Self {
        Self::new(
            DiagnosticCode::ObjectStoreUnsupported,
            DiagnosticSeverity::Error,
            DiagnosticCategory::ObjectStore,
            "Object-store runtime behavior is blocked until certified.",
            Some(feature.into()),
            Some(reason.into()),
            Some(suggested_next_step.into()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    #[must_use]
    pub fn no_fallback_execution(message: impl Into<String>) -> Self {
        Self::new(
            DiagnosticCode::NoFallbackExecution,
            DiagnosticSeverity::Error,
            DiagnosticCategory::NoFallbackPolicy,
            message,
            None,
            Some("Fallback execution is disabled by project policy.".to_string()),
            Some("Adjust the query or wait for native support in ShardLoom.".to_string()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    /// Creates a stable invalid-input diagnostic for user-provided values.
    #[must_use]
    pub fn invalid_input(
        feature: impl Into<String>,
        reason: impl Into<String>,
        suggested_next_step: impl Into<String>,
    ) -> Self {
        Self::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::InvalidInput,
            "Invalid input provided.",
            Some(feature.into()),
            Some(reason.into()),
            Some(suggested_next_step.into()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    /// Creates a stable configuration diagnostic for invalid or missing config values.
    #[must_use]
    pub fn configuration_error(
        feature: impl Into<String>,
        reason: impl Into<String>,
        suggested_next_step: impl Into<String>,
    ) -> Self {
        Self::new(
            DiagnosticCode::ConfigurationError,
            DiagnosticSeverity::Error,
            DiagnosticCategory::Configuration,
            "Configuration error.",
            Some(feature.into()),
            Some(reason.into()),
            Some(suggested_next_step.into()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    /// Creates a stable not-implemented diagnostic for native execution gaps.
    #[must_use]
    pub fn not_implemented(
        feature: impl Into<String>,
        reason: impl Into<String>,
        suggested_next_step: impl Into<String>,
    ) -> Self {
        Self::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "Feature not implemented for native ShardLoom execution.",
            Some(feature.into()),
            Some(reason.into()),
            Some(suggested_next_step.into()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    /// Creates a metadata-loss warning diagnostic for compatibility outputs.
    #[must_use]
    pub fn metadata_loss_warning(
        feature: impl Into<String>,
        reason: impl Into<String>,
        suggested_next_step: impl Into<String>,
    ) -> Self {
        Self::new(
            DiagnosticCode::MetadataLoss,
            DiagnosticSeverity::Warning,
            DiagnosticCategory::MetadataLoss,
            "Metadata loss may occur for this operation.",
            Some(feature.into()),
            Some(reason.into()),
            Some(suggested_next_step.into()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    /// Creates a no-fallback policy diagnostic with explicit policy visibility.
    #[must_use]
    pub fn no_fallback_policy(
        feature: impl Into<String>,
        reason: impl Into<String>,
        suggested_next_step: impl Into<String>,
    ) -> Self {
        Self::new(
            DiagnosticCode::NoFallbackExecution,
            DiagnosticSeverity::Error,
            DiagnosticCategory::NoFallbackPolicy,
            "Fallback execution is disabled by policy.",
            Some(feature.into()),
            Some(reason.into()),
            Some(suggested_next_step.into()),
            FallbackStatus::disabled_by_policy(),
        )
    }

    #[must_use]
    pub fn to_human_text(&self) -> String {
        // These constructor summaries classify a problem; their reason holds
        // the actual input/configuration error. Keep the structured fields intact.
        let message = if matches!(
            self.message.as_str(),
            "Invalid input provided." | "Configuration error."
        ) {
            self.reason
                .as_deref()
                .filter(|reason| !reason.trim().is_empty())
                .unwrap_or(&self.message)
        } else {
            &self.message
        };
        self.human_text_with_message(message)
    }

    pub(crate) fn human_text_with_message(&self, message: &str) -> String {
        let mut lines = vec![message.to_string()];
        if let Some(reason) = self.reason.as_deref()
            && !reason.trim().is_empty()
            && reason != message
        {
            lines.push(reason.to_string());
        }
        if let Some(next_step) = self.suggested_next_step.as_deref()
            && !next_step.trim().is_empty()
        {
            lines.push(format!("Next step: {next_step}"));
        }
        lines.push(format!(
            "Diagnostic: {} ({}; {})",
            self.code.as_str(),
            self.severity.as_str(),
            self.category.as_str(),
        ));
        lines.join("\n")
    }

    #[must_use]
    pub fn to_json(&self) -> String {
        format!(
            "{{\"code\":{},\"severity\":{},\"category\":{},\"message\":{},\"feature\":{},\"reason\":{},\"suggested_next_step\":{},\"fallback\":{}}}",
            crate::output::json_string(self.code.as_str()),
            crate::output::json_string(self.severity.as_str()),
            crate::output::json_string(self.category.as_str()),
            crate::output::json_string(&self.message),
            self.feature
                .as_ref()
                .map_or_else(|| "null".to_string(), |v| crate::output::json_string(v)),
            self.reason
                .as_ref()
                .map_or_else(|| "null".to_string(), |v| crate::output::json_string(v)),
            self.suggested_next_step
                .as_ref()
                .map_or_else(|| "null".to_string(), |v| crate::output::json_string(v)),
            self.fallback.to_json(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_disabled_by_policy() {
        let fallback = FallbackStatus::disabled_by_policy();
        assert!(!fallback.attempted);
        assert!(!fallback.allowed);
        assert!(fallback.engine.is_none());
    }

    #[test]
    fn diagnostic_code_string_stability() {
        assert_eq!(
            DiagnosticCode::NoFallbackExecution.as_str(),
            "SL_NO_FALLBACK_EXECUTION"
        );
    }

    #[test]
    fn unsupported_has_fallback_attempted_false() {
        let diagnostic = Diagnostic::unsupported(
            DiagnosticCode::UnsupportedSql,
            "window_function",
            "Window functions are not supported yet.",
            None,
        );
        assert!(!diagnostic.fallback.attempted);
    }

    #[test]
    fn no_fallback_execution_sets_expected_category_and_code() {
        let diagnostic = Diagnostic::no_fallback_execution("No fallback will be attempted.");
        assert_eq!(diagnostic.category, DiagnosticCategory::NoFallbackPolicy);
        assert_eq!(diagnostic.code, DiagnosticCode::NoFallbackExecution);
    }

    #[test]
    fn human_text_contains_code_and_message() {
        let diagnostic = Diagnostic::no_fallback_execution("No fallback will be attempted.");
        let text = diagnostic.to_human_text();
        assert!(text.contains("SL_NO_FALLBACK_EXECUTION"));
        assert!(text.contains("No fallback will be attempted."));
    }

    #[test]
    fn human_text_leads_with_specific_problem_and_recovery_without_mutating_fields() {
        let diagnostic = Diagnostic::invalid_input(
            "source_generation",
            "The input file changed after it was opened.",
            "Reopen the source before running another query.",
        );
        let original_json = diagnostic.to_json();
        assert_eq!(
            diagnostic.to_human_text(),
            "The input file changed after it was opened.\nNext step: Reopen the source before running another query.\nDiagnostic: SL_INVALID_INPUT (error; invalid_input)"
        );
        assert_eq!(diagnostic.message, "Invalid input provided.");
        assert_eq!(diagnostic.to_json(), original_json);
        assert!(!diagnostic.fallback.attempted);
    }

    #[test]
    fn human_text_keeps_specific_messages_and_does_not_invent_recovery() {
        let diagnostic = Diagnostic::unsupported(
            DiagnosticCode::UnsupportedSql,
            "example_expression",
            "This expression is not supported for the requested types.",
            None,
        );
        let text = diagnostic.to_human_text();
        assert!(text.starts_with("This expression is not supported for the requested types."));
        assert!(text.contains(diagnostic.reason.as_deref().unwrap()));
        assert!(text.ends_with("Diagnostic: SL_UNSUPPORTED_SQL (error; unsupported_feature)"));
        assert!(!text.contains("Next step:"));
    }

    #[test]
    fn diagnostic_to_json_includes_code() {
        let diagnostic = Diagnostic::no_fallback_execution("No fallback will be attempted.");
        let json = diagnostic.to_json();
        assert!(json.contains("SL_NO_FALLBACK_EXECUTION"));
    }

    #[test]
    fn diagnostic_to_json_unsupported_has_fallback_attempted_false() {
        let diagnostic = Diagnostic::unsupported(
            DiagnosticCode::UnsupportedSql,
            "window_function",
            "Window functions are not supported yet.",
            None,
        );
        let json = diagnostic.to_json();
        assert!(json.contains("\"attempted\":false"));
    }

    #[test]
    fn invalid_input_sets_category_and_fallback() {
        let diagnostic = Diagnostic::invalid_input("dataset_uri", "invalid", "fix uri");
        assert_eq!(diagnostic.category, DiagnosticCategory::InvalidInput);
        assert!(!diagnostic.fallback.attempted);
    }

    #[test]
    fn materialization_required_sets_category_and_fallback() {
        let diagnostic =
            Diagnostic::materialization_required("collect", "needs rows", "request artifact");
        assert_eq!(diagnostic.code, DiagnosticCode::MaterializationRequired);
        assert_eq!(diagnostic.category, DiagnosticCategory::Materialization);
        assert!(!diagnostic.fallback.attempted);
        assert!(!diagnostic.fallback.allowed);
    }

    #[test]
    fn object_store_blocked_sets_category_and_fallback() {
        let diagnostic =
            Diagnostic::object_store_blocked("s3_read", "remote reads blocked", "use local");
        assert_eq!(diagnostic.code, DiagnosticCode::ObjectStoreUnsupported);
        assert_eq!(diagnostic.category, DiagnosticCategory::ObjectStore);
        assert!(!diagnostic.fallback.attempted);
        assert!(!diagnostic.fallback.allowed);
    }

    #[test]
    fn configuration_error_sets_category_and_fallback() {
        let diagnostic = Diagnostic::configuration_error("memory_gb", "bad", "set positive");
        assert_eq!(diagnostic.category, DiagnosticCategory::Configuration);
        assert!(!diagnostic.fallback.attempted);
    }

    #[test]
    fn not_implemented_sets_fallback_false() {
        let diagnostic = Diagnostic::not_implemented("sql", "not supported", "wait");
        assert!(!diagnostic.fallback.attempted);
    }

    #[test]
    fn metadata_loss_warning_has_warning_severity() {
        let diagnostic = Diagnostic::metadata_loss_warning("translation", "loss", "use vortex");
        assert_eq!(diagnostic.severity, DiagnosticSeverity::Warning);
    }
}
