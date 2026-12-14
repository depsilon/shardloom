//! Bind a complete public declaration before route selection or source access.
//! Preserve which options were supplied and which can be inferred from SQL.

use super::{
    DatasetUri, NativeOperatorOptions, NativeVortexOperationFamily, PublicVortexPrimitive,
    PublicWorkflowRouteRequest, ResourceArguments, ShardLoomError, SourceBindings,
    cli_unknown_arg_error, infer_native_vortex_sql_payload, is_local_file_format,
    normalized_vortex_primitive, parse_public_source_bindings, positive_usize_arg,
    requested_writer, spill, sql_local_source_runtime, vortex_primitive_execution,
};

impl PublicWorkflowRouteRequest {
    pub(super) fn parse(args: impl Iterator<Item = String>) -> Result<Self, ShardLoomError> {
        Self::parse_with_resource_requirement(args, false, None)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn parse_execution(
        args: impl Iterator<Item = String>,
    ) -> Result<Self, ShardLoomError> {
        Self::parse_with_resource_requirement(args, true, None)
    }

    pub(super) fn parse_execution_in_context(
        args: impl Iterator<Item = String>,
        context: &crate::command_context::CommandContext<'_>,
    ) -> Result<Self, ShardLoomError> {
        Self::parse_with_resource_requirement(args, true, Some(context))
    }

    fn parse_with_resource_requirement(
        args: impl Iterator<Item = String>,
        required: bool,
        context: Option<&crate::command_context::CommandContext<'_>>,
    ) -> Result<Self, ShardLoomError> {
        let mut args = args.peekable();
        let Some(surface) = args.next() else {
            return Err(ShardLoomError::InvalidOperation(
                "usage: shardloom route <sql|python|dataframe|cli> [--input <uri>] [--input-format <format>] [--source-schema <name:dtype,...>] [--source-bindings <json-uri-to-format-and-schema>] [--sql <statement>] [--plan <summary>] [--request <collect|prepare|write_vortex|write_parquet|write_arrow_ipc|write_avro|write_orc|write_csv|write_json|write_jsonl|explain|route|evidence>] [--output <ref>] [--fanout-output <format=local-path>]... [--execution-policy <vortex_middle|native_vortex|prepare_once>] [--materialization-policy <bounded|materialized|zero_decode|explicit>] [--evidence-level <report_only|runtime_smoke|production_admitted_local_workflow|claim_grade>] [--bounded true|false] [--allow-overwrite] [--source-fingerprint-policy <metadata_only|content_digest>] [--native-vortex-operation-family <family>] [--vortex-primitive <count|count_where|filter|project|filter_project|distinct|tail|sample|expression_project|melt|explode|pivot|rolling_window|aggregate|sort_rows>] [--vortex-predicate <tiny-predicate>] [--vortex-columns <columns>] [--vortex-source-order-limit <rows>] [--vortex-sample-fraction <fraction>] [--vortex-sample-seed <seed>] [--vortex-sample-replacement] [--vortex-expression-projection <json>] [--vortex-melt-projection <json>] [--vortex-explode-projection <json>] [--vortex-pivot-projection <json>] [--vortex-rolling-window <json>] [--vortex-aggregate <json>] [--vortex-sort-rows <json>] [--spill <workspace-quota-buffer-json>] [--memory-gb <n>] [--max-parallelism <n>]"
                    .to_string(),
            ));
        };
        let surface = normalize_surface(&surface)?;
        let mut request = Self::new(surface);
        let mut primitive_options = 0_usize;

        while let Some(flag) = args.next() {
            primitive_options += usize::from(flag.starts_with("--vortex-"));
            request.parse_flag(&flag, &mut args)?;
        }
        let native_operator_options = primitive_options != 0
            || request.native_vortex_operation_family.is_some()
            || request.native_vortex_right_input.is_some();
        request.native_operator_options = if native_operator_options {
            NativeOperatorOptions::Explicit
        } else {
            NativeOperatorOptions::Automatic
        };

        // Resolve before decoding caller-owned input cells or preparing a source.
        if required {
            if let Some(context) = context {
                request.resources = crate::execution_resources::ResourceArguments::from_resources(
                    context.resolve(&request.resources)?,
                );
            } else {
                request.resources.resolve()?;
            }
        } else {
            request.resources.optional()?;
        }
        if let Some(raw) = request.raw_source_bindings.take() {
            request.source_bindings = parse_public_source_bindings(&raw)?;
        }

        if native_operator_options
            && request
                .source_bindings
                .values()
                .any(|binding| binding.input_format == "memory")
        {
            return Err(ShardLoomError::InvalidOperation(
                "declared memory inputs require a complete SQL declaration; separate native operator options are not consumed; no fallback execution was attempted".into(),
            ));
        }

        request.infer_defaults();
        if !request.source_bindings.is_empty() {
            if request.requested_output == "prepare" {
                return Err(ShardLoomError::InvalidOperation(
                    "source bindings require an admitted SQL statement, not a preparation-only request; no fallback execution was attempted".into(),
                ));
            }
            if request
                .sql_statement
                .as_ref()
                .is_none_or(|sql| !sql.syntax().relational)
            {
                request.bind_flat_source()?;
            }
        }
        if request.source_schema.is_some() && request.input_format.as_deref() == Some("vortex") {
            return Err(ShardLoomError::InvalidOperation(
                "--source-schema is supported only for compatibility input; native Vortex does not accept source schema hints; no fallback execution was attempted".into(),
            ));
        }
        // Preserve source shorthand and explicit binding validation above.
        // Once the source is bound, only the declared operation can authorize
        // bounded collection, select providers or grant replay spill.
        if primitive_options != 0 {
            if request.sql_statement.is_some() && normalized_vortex_primitive(&request).is_none() {
                request.bind_sql_operation_payload(primitive_options)?;
            } else {
                request.bind_primitive_limit()?;
            }
            request.advisory_sql = request.sql_statement.take();
        }
        request.infer_bounded();
        Ok(request.with_inferred_payload())
    }

    /// The primitive and its payload refer to one result bound. Never replace
    /// an explicit limit with a different one or the raw sort parser default.
    fn bind_primitive_limit(&mut self) -> Result<(), ShardLoomError> {
        let payload = match normalized_vortex_primitive(self) {
            Some(PublicVortexPrimitive::SortRows) => self.vortex_sort_rows.as_deref(),
            Some(PublicVortexPrimitive::Aggregate) => self.vortex_aggregate.as_deref(),
            _ => None,
        };
        let Some(payload) = payload else {
            return Ok(());
        };
        let Some(bound) = declared_row_limit(payload)? else {
            return Ok(());
        };
        if let Some(existing) = &self.vortex_source_order_limit {
            if positive_usize_arg("source-order limit", existing)? != bound {
                return Err(conflicting_limits());
            }
        } else {
            self.vortex_source_order_limit = Some(bound.to_string());
        }
        Ok(())
    }

    /// Older clients attach a sort or aggregate payload with spill permission
    /// to the same SQL operation. Admit that spelling only when the typed
    /// operations agree. Never merge arbitrary flags into an inferred query.
    fn bind_sql_operation_payload(&mut self, option_count: usize) -> Result<(), ShardLoomError> {
        use vortex_primitive_execution::PrimitiveInput;
        let invalid = || {
            ShardLoomError::InvalidOperation(
                "explicit Vortex options conflict with --sql. Supply a matching complete primitive declaration \
                 with --vortex-primitive or express the operation in SQL alone. No fallback execution was attempted."
                    .into(),
            )
        };
        if option_count != 1 || self.vortex_primitive.is_some() {
            return Err(invalid());
        }
        let inferred = infer_native_vortex_sql_payload(self).ok_or_else(invalid)?;
        let uri = DatasetUri::new(self.input_uri.as_deref().ok_or_else(invalid)?)?;
        let (expected, supplied, mut actual) = match (
            inferred
                .aggregate
                .as_deref()
                .zip(self.vortex_aggregate.as_deref()),
            inferred
                .sort_rows
                .as_deref()
                .zip(self.vortex_sort_rows.as_deref()),
        ) {
            (Some((expected, supplied)), None) => {
                let parse = |payload: &str| {
                    PrimitiveInput::Aggregate {
                        predicate: None,
                        payload,
                    }
                    .bind(uri.clone())
                    .map_err(|_| invalid())
                };
                (parse(expected)?, supplied, parse(supplied)?)
            }
            (None, Some((expected, supplied))) => {
                let parse = |payload: &str| {
                    PrimitiveInput::SortRows {
                        predicate: None,
                        columns: None,
                        payload,
                    }
                    .bind(uri.clone())
                    .map_err(|_| invalid())
                };
                (parse(expected)?, supplied, parse(supplied)?)
            }
            _ => return Err(invalid()),
        };
        // SQL supplies the bound. The standalone sort parser defaults an
        // omitted limit to one. Never let it mask a conflicting explicit limit.
        if let Some(bound) = declared_row_limit(supplied).map_err(|_| invalid())?
            && inferred
                .source_order_limit
                .as_deref()
                .and_then(|n| n.parse().ok())
                != Some(bound)
        {
            return Err(invalid());
        }
        if let Some(sort) = &mut actual.sort_rows {
            actual.source_order_limit = expected.source_order_limit;
            sort.spill = None;
        }
        if let Some(aggregate) = &mut actual.simple_aggregate {
            aggregate.spill = None;
        }
        if actual != expected {
            return Err(invalid());
        }
        self.bounded |= inferred.source_order_limit.is_some();
        inferred.apply(self);
        Ok(())
    }

    /// Reuse a single flat SQL declaration as the existing normalization input.
    /// All checks are syntactic: inspection must not open the source or target.
    fn bind_flat_source(&mut self) -> Result<(), ShardLoomError> {
        let invalid = || {
            ShardLoomError::InvalidOperation(
            "flat SQL source bindings require exactly one used source with matching input, format and schema declarations; no declaration is silently ignored and no fallback execution was attempted".into(),
        )
        };
        let shape = self
            .sql_statement
            .as_ref()
            .and_then(|sql| sql.syntax().single_source.as_ref())
            .ok_or_else(invalid)?;
        let Some((uri, binding)) = self.source_bindings.first_key_value() else {
            return Err(invalid());
        };
        if self.source_bindings.len() != 1
            || self.input_uri.as_ref().is_some_and(|input| input != uri)
            || !super::declared_sql_source_matches(
                &shape.source_ref,
                shape.source_is_identifier,
                uri,
            )
        {
            return Err(invalid());
        }
        if self
            .input_format
            .as_ref()
            .is_some_and(|format| format != &binding.input_format)
            || self
                .source_schema
                .as_ref()
                .is_some_and(|schema| Some(schema) != binding.source_schema.as_ref())
        {
            return Err(invalid());
        }
        self.input_uri = Some(uri.clone());
        self.input_format = Some(binding.input_format.clone());
        self.source_schema.clone_from(&binding.source_schema);
        Ok(())
    }

    pub(super) fn new(surface: String) -> Self {
        Self {
            surface,
            input_uri: None,
            input_format: None,
            source_schema: None,
            source_bindings: SourceBindings::default(),
            raw_source_bindings: None,
            sql_statement: None,
            advisory_sql: None,
            plan_summary: None,
            requested_output: "collect".to_string(),
            output_ref: None,
            execution_policy: "vortex_middle".to_string(),
            materialization_policy: "bounded".to_string(),
            evidence_level: "runtime_smoke".to_string(),
            bounded: false,
            allow_overwrite: false,
            fanout_outputs: Vec::new(),
            source_fingerprint_policy: None,
            native_operator_options: NativeOperatorOptions::Automatic,
            native_vortex_operation_family: None,
            native_vortex_right_input: None,
            vortex_primitive: None,
            vortex_predicate: None,
            vortex_columns: None,
            vortex_source_order_limit: None,
            vortex_sample_seed: None,
            vortex_sample_fraction: None,
            vortex_sample_replacement: false,
            vortex_sample_weight_column: None,
            vortex_duplicate_keep: None,
            vortex_deduplicate_key_columns: None,
            vortex_expression_projection: None,
            vortex_melt_projection: None,
            vortex_explode_projection: None,
            vortex_pivot_projection: None,
            vortex_rolling_window: None,
            vortex_aggregate: None,
            vortex_sort_rows: None,
            resources: ResourceArguments::default(),
            spill: None,
        }
    }

    fn parse_flag(
        &mut self,
        flag: &str,
        args: &mut std::iter::Peekable<impl Iterator<Item = String>>,
    ) -> Result<(), ShardLoomError> {
        if self.resources.parse_flag(flag, args)? {
            return Ok(());
        }
        match flag {
            "--spill" => {
                if self.spill.is_some() {
                    return Err(ShardLoomError::InvalidOperation(
                        "--spill may be declared only once; no fallback execution was attempted"
                            .into(),
                    ));
                }
                self.spill = Some(spill::Options::parse(&required_value(args, flag)?)?);
            }
            "--input" => self.input_uri = Some(required_value(args, "--input")?),
            "--input-format" => {
                self.input_format = Some(normalize_input_format(&required_value(
                    args,
                    "--input-format",
                )?)?);
            }
            "--source-schema" => {
                let value = required_value(args, "--source-schema")?;
                sql_local_source_runtime::parse_vortex_ingest_schema_hints(&value)?;
                self.source_schema = Some(value);
            }
            "--source-bindings" => {
                if self.raw_source_bindings.is_some() {
                    return Err(ShardLoomError::InvalidOperation(
                        "--source-bindings may be declared only once".into(),
                    ));
                }
                self.raw_source_bindings = Some(required_value(args, flag)?);
            }
            "--sql" => {
                if self.sql_statement.is_some() {
                    return Err(ShardLoomError::InvalidOperation(
                        "--sql may be declared only once; no fallback execution was attempted"
                            .into(),
                    ));
                }
                self.sql_statement = Some(required_value(args, "--sql")?.into());
            }
            "--plan" => self.plan_summary = Some(required_value(args, "--plan")?),
            "--request" | "--requested-output" => {
                self.requested_output = normalize_requested_output(&required_value(args, flag)?)?;
            }
            "--output" => self.output_ref = Some(required_value(args, "--output")?),
            "--execution-policy" => {
                self.execution_policy =
                    normalize_execution_policy(&required_value(args, "--execution-policy")?)?;
            }
            "--materialization-policy" | "--decode-policy" => {
                self.materialization_policy =
                    normalize_materialization_policy(&required_value(args, flag)?)?;
            }
            "--evidence-level" => {
                self.evidence_level =
                    normalize_evidence_level(&required_value(args, "--evidence-level")?)?;
            }
            "--bounded" => {
                self.bounded = parse_bool_flag("--bounded", &required_value(args, "--bounded")?)?;
            }
            "--allow-overwrite" => self.allow_overwrite = true,
            "--source-fingerprint-policy" => {
                self.source_fingerprint_policy = Some(normalize_source_fingerprint_policy(
                    &required_value(args, "--source-fingerprint-policy")?,
                )?);
            }
            "--source-content-fingerprint" => {
                self.source_fingerprint_policy = Some("content_digest".to_string());
            }
            "--fanout-output" => self
                .fanout_outputs
                .push(required_value(args, "--fanout-output")?),
            _ => self.parse_operation_option(flag, args)?,
        }
        Ok(())
    }

    fn parse_operation_option(
        &mut self,
        flag: &str,
        args: &mut std::iter::Peekable<impl Iterator<Item = String>>,
    ) -> Result<(), ShardLoomError> {
        let slot = match flag {
            "--native-vortex-operation-family" | "--operation-family" => {
                let value =
                    NativeVortexOperationFamily::parse(&required_value(args, flag)?).ok_or(());
                return declare(&mut self.native_vortex_operation_family, flag, value);
            }
            "--vortex-primitive" => {
                let value = PublicVortexPrimitive::parse(&required_value(args, flag)?).ok_or(());
                return declare(&mut self.vortex_primitive, flag, value);
            }
            "--vortex-sample-replacement" => {
                self.vortex_sample_replacement = true;
                return Ok(());
            }
            "--vortex-duplicate-keep" => {
                let value = normalize_duplicate_keep(&required_value(args, flag)?)?;
                return declare(&mut self.vortex_duplicate_keep, flag, value);
            }
            "--native-vortex-right-input" | "--right-input" => &mut self.native_vortex_right_input,
            "--vortex-predicate" => &mut self.vortex_predicate,
            "--vortex-columns" => &mut self.vortex_columns,
            "--vortex-source-order-limit" => &mut self.vortex_source_order_limit,
            "--vortex-sample-seed" => &mut self.vortex_sample_seed,
            "--vortex-sample-fraction" => &mut self.vortex_sample_fraction,
            "--vortex-sample-weight-column" => &mut self.vortex_sample_weight_column,
            "--vortex-deduplicate-key-columns" | "--vortex-drop-duplicate-key-columns" => {
                &mut self.vortex_deduplicate_key_columns
            }
            "--vortex-expression-projection" => &mut self.vortex_expression_projection,
            "--vortex-melt-projection" => &mut self.vortex_melt_projection,
            "--vortex-explode-projection" => &mut self.vortex_explode_projection,
            "--vortex-pivot-projection" => &mut self.vortex_pivot_projection,
            "--vortex-rolling-window" => &mut self.vortex_rolling_window,
            "--vortex-aggregate" => &mut self.vortex_aggregate,
            "--vortex-sort-rows" => &mut self.vortex_sort_rows,
            extra => return Err(cli_unknown_arg_error("route", extra)),
        };
        declare(slot, flag, required_value(args, flag)?)
    }

    pub(super) fn infer_defaults(&mut self) {
        // The explicit input scope is complete now. Bind it before any
        // operation hints inspect the statement. No text substitution.
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        if let Some(statement) = &self.sql_statement
            && (self.input_uri.is_some() || !self.source_bindings.is_empty())
        {
            statement.bind_request(self);
        }
        if self.sql_statement.is_none() && self.plan_summary.is_none() {
            self.plan_summary = Some(format!("{} workflow", self.surface));
        }
        if self.input_uri.is_none()
            && let Some(statement) = &self.sql_statement
        {
            let sources = &statement.syntax().sources;
            let primary = sources.first();
            self.input_uri = primary
                .filter(|source| self.source_bindings.contains_key(&source.value))
                .or_else(|| {
                    sources
                        .iter()
                        .find(|source| infer_input_format_from_ref(&source.value).is_some())
                })
                .or_else(|| {
                    primary.filter(|_| {
                        self.input_format.as_deref().is_some_and(|format| {
                            is_local_file_format(format) || format == "vortex"
                        })
                    })
                })
                .map(|source| source.value.clone());
        }
        if self.input_format.is_none() {
            self.input_format = self.input_uri.as_deref().and_then(|uri| {
                self.source_bindings
                    .get(uri)
                    .map(|binding| binding.input_format.clone())
                    .or_else(|| infer_input_format_from_ref(uri).map(str::to_string))
            });
        }
    }

    pub(super) fn infer_bounded(&mut self) {
        if !self.bounded {
            // A descriptive summary cannot bound an executable SQL statement.
            self.bounded = self.requested_output != "collect"
                || self.sql_statement.as_ref().map_or_else(
                    || {
                        self.plan_summary
                            .as_deref()
                            .is_some_and(plan_summary_has_limit)
                    },
                    |sql| sql.syntax().has_top_level_limit,
                );
        }
    }

    /// Only a single explicit --input may stand for an arbitrary ordinary
    /// table name. An explicit registry always requires a real name match.
    pub(super) fn single_input_shorthand(&self) -> Option<&str> {
        let uri = self.input_uri.as_deref()?;
        let format = self
            .input_format
            .as_deref()
            .or_else(|| infer_input_format_from_ref(uri))?;
        (self.source_bindings.is_empty()
            && self.native_vortex_right_input.is_none()
            && (format == "vortex" || is_local_file_format(format)))
        .then_some(uri)
    }

    pub(super) fn matches_sql_source(&self, name: &str, identifier: bool, uri: &str) -> bool {
        super::declared_sql_source_matches(name, identifier, uri)
            || identifier
                && self.single_input_shorthand() == Some(uri)
                && self
                    .sql_statement
                    .as_ref()
                    .is_some_and(|sql| super::single_sql_identifier(sql.syntax(), name))
    }
}

fn conflicting_limits() -> ShardLoomError {
    ShardLoomError::InvalidOperation(
        "conflicting row limits; supply one positive row count in the payload or --vortex-source-order-limit; no fallback execution was attempted".into(),
    )
}

fn declared_row_limit(payload: &str) -> Result<Option<usize>, ShardLoomError> {
    // Read two scalar fields without constructing a second JSON tree for
    // every group, measure or order expression. A present null is invalid.
    #[derive(serde::Deserialize)]
    struct Bounds {
        #[serde(default, deserialize_with = "positive")]
        limit: Option<usize>,
        #[serde(default, deserialize_with = "positive")]
        source_order_limit: Option<usize>,
    }
    fn positive<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<usize>, D::Error> {
        <std::num::NonZeroUsize as serde::Deserialize>::deserialize(de).map(|n| Some(n.get()))
    }
    let bounds: Bounds = serde_json::from_str(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "invalid sort or aggregate declaration: {error}; row limits require a positive integer; no fallback execution was attempted"
        ))
    })?;
    match (bounds.limit, bounds.source_order_limit) {
        (Some(a), Some(b)) if a != b => Err(conflicting_limits()),
        (a, b) => Ok(a.or(b)),
    }
}

fn normalize_duplicate_keep(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('_', "-");
    match normalized.as_str() {
        "first" => Ok("first".to_string()),
        "last" => Ok("last".to_string()),
        "false" | "all" | "none" => Ok("false".to_string()),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "duplicate keep must be first, last, or false: {value}"
        ))),
    }
}

fn declare<T: Eq>(slot: &mut Option<T>, flag: &str, value: T) -> Result<(), ShardLoomError> {
    if slot.as_ref().is_some_and(|previous| *previous != value) {
        return Err(ShardLoomError::InvalidOperation(format!(
            "conflicting declarations for {flag}; use one value; no fallback execution was attempted"
        )));
    }
    *slot = Some(value);
    Ok(())
}

fn required_value(
    args: &mut std::iter::Peekable<impl Iterator<Item = String>>,
    flag: &str,
) -> Result<String, ShardLoomError> {
    let Some(value) = args.next() else {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{flag} requires a value"
        )));
    };
    if value.starts_with("--") {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{flag} requires a value"
        )));
    }
    Ok(value)
}

fn normalize_surface(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('_', "-");
    match normalized.as_str() {
        "sql" | "python" | "dataframe" | "cli" => Ok(normalized),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "unsupported public workflow surface: {value}"
        ))),
    }
}

pub(super) fn normalize_input_format(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('_', "-");
    match normalized.as_str() {
        "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "parquet" | "arrow-ipc" | "avro" | "orc"
        | "vortex" | "memory" | "iceberg" | "delta" | "hudi" => Ok(normalized),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "unsupported route input format: {value}"
        ))),
    }
}

pub(super) fn normalize_requested_output(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    if requested_writer(&normalized).is_some()
        || matches!(
            normalized.as_str(),
            "collect" | "prepare" | "explain" | "route" | "evidence" | "profile"
        )
    {
        Ok(normalized)
    } else {
        Err(ShardLoomError::InvalidOperation(format!(
            "unsupported route requested output: {value}"
        )))
    }
}

pub(super) fn normalize_execution_policy(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "auto" | "vortex_middle" | "vortex_prepared" | "prepare_or_native" => {
            Ok("vortex_middle".to_string())
        }
        "direct" | "native_vortex" | "prepare_once" => Ok(normalized),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "unsupported route execution policy: {value}"
        ))),
    }
}

pub(super) fn normalize_materialization_policy(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "bounded" | "materialized" | "zero_decode" | "explicit" => Ok(normalized),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "unsupported route materialization/decode policy: {value}"
        ))),
    }
}

pub(super) fn normalize_evidence_level(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "report_only" | "runtime_smoke" | "production_admitted_local_workflow" | "claim_grade" => {
            Ok(normalized)
        }
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "unsupported route evidence level: {value}"
        ))),
    }
}

fn normalize_source_fingerprint_policy(value: &str) -> Result<String, ShardLoomError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "metadata" | "metadata_only" | "metadata_first" => Ok("metadata_only".to_string()),
        "content" | "content_digest" | "full_content_digest" => Ok("content_digest".to_string()),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "unsupported route source fingerprint policy: {value}; expected metadata_only or content_digest"
        ))),
    }
}

fn parse_bool_flag(flag: &str, value: &str) -> Result<bool, ShardLoomError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "{flag} expects true or false"
        ))),
    }
}

pub(super) fn infer_input_format_from_ref(value: &str) -> Option<&'static str> {
    let trimmed = value.trim();
    let source_ref = if trimmed.contains("://") {
        trimmed.split(['?', '#']).next().unwrap_or(trimmed)
    } else {
        trimmed
    };
    let source_path = std::path::Path::new(source_ref);
    let unwrapped;
    let compressed = source_path
        .extension()
        .and_then(|value| value.to_str())
        .is_some_and(|value| matches!(value.to_ascii_lowercase().as_str(), "gz" | "zst" | "zstd"));
    let source_path = if compressed {
        unwrapped = source_path.with_extension("");
        unwrapped.as_path()
    } else {
        source_path
    };
    let extension = source_path
        .extension()
        .and_then(|extension| extension.to_str())?;
    if compressed
        && !matches!(
            extension.to_ascii_lowercase().as_str(),
            "csv" | "tsv" | "json" | "jsonl" | "ndjson"
        )
    {
        return None;
    }
    match extension.to_ascii_lowercase().as_str() {
        "csv" => Some("csv"),
        "tsv" => Some("tsv"),
        "jsonl" | "ndjson" => Some("jsonl"),
        "json" => Some("json"),
        "parquet" => Some("parquet"),
        "arrow" | "arrow-ipc" | "ipc" | "feather" => Some("arrow-ipc"),
        "avro" => Some("avro"),
        "orc" => Some("orc"),
        "vortex" | "vtx" | "vortex-manifest" => Some("vortex"),
        _ => None,
    }
}

fn plan_summary_has_limit(summary: &str) -> bool {
    summary.to_ascii_lowercase().contains("limit(")
}
