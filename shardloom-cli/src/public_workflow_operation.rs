//! Operation hints adapt the public shorthand and inspection fields.
//! A bound SQL declaration owns execution. Hints do not select an executor.
#[cfg(all(feature = "vortex-local-primitives", unix))]
use super::{NativeOperatorOptions, normalized_vortex_primitive};
use super::{
    NativeVortexOperationFamily, PublicVortexPrimitive, PublicWorkflowRouteRequest,
    is_local_file_format, prepared_local_workflow_plan_summary,
};
use std::path::Path;

#[path = "public_workflow_predicate.rs"]
pub(super) mod predicate;
#[path = "public_workflow_sql_projection.rs"]
pub(super) mod projection;
#[path = "public_workflow_summary.rs"]
pub(super) mod summary;

use projection::infer_native_vortex_sql_payload;
use summary::infer_native_vortex_primitive_payload;

pub(super) struct OperationHint {
    primitive: PublicVortexPrimitive,
    predicate: Option<String>,
    columns: Option<String>,
    pub(super) source_order_limit: Option<String>,
    sample_seed: Option<String>,
    sample_fraction: Option<String>,
    sample_weight_column: Option<String>,
    duplicate_keep: Option<String>,
    deduplicate_key_columns: Option<String>,
    expression_projection: Option<String>,
    explode_projection: Option<String>,
    rolling_window: Option<String>,
    pub(super) aggregate: Option<String>,
    pub(super) sort_rows: Option<String>,
    sample_replacement: bool,
}

impl OperationHint {
    fn new(primitive: PublicVortexPrimitive) -> Self {
        Self {
            primitive,
            predicate: None,
            columns: None,
            source_order_limit: None,
            sample_seed: None,
            sample_fraction: None,
            sample_weight_column: None,
            duplicate_keep: None,
            deduplicate_key_columns: None,
            expression_projection: None,
            explode_projection: None,
            rolling_window: None,
            aggregate: None,
            sort_rows: None,
            sample_replacement: false,
        }
    }

    pub(super) fn apply(self, request: &mut PublicWorkflowRouteRequest) {
        request
            .native_vortex_operation_family
            .get_or_insert_with(|| Ok(NativeVortexOperationFamily::from_primitive(self.primitive)));
        request.vortex_primitive.get_or_insert(Ok(self.primitive));
        if request.vortex_predicate.is_none() {
            request.vortex_predicate = self.predicate;
        }
        if request.vortex_columns.is_none() {
            request.vortex_columns = self.columns;
        }
        if request.vortex_source_order_limit.is_none() {
            request.vortex_source_order_limit = self.source_order_limit;
        }
        if request.vortex_sample_seed.is_none() {
            request.vortex_sample_seed = self.sample_seed;
        }
        if request.vortex_sample_fraction.is_none() {
            request.vortex_sample_fraction = self.sample_fraction;
        }
        if request.vortex_sample_weight_column.is_none() {
            request.vortex_sample_weight_column = self.sample_weight_column;
        }
        if request.vortex_duplicate_keep.is_none() {
            request.vortex_duplicate_keep = self.duplicate_keep;
        }
        if request.vortex_deduplicate_key_columns.is_none() {
            request.vortex_deduplicate_key_columns = self.deduplicate_key_columns;
        }
        if request.vortex_expression_projection.is_none() {
            request.vortex_expression_projection = self.expression_projection;
        }
        if request.vortex_explode_projection.is_none() {
            request.vortex_explode_projection = self.explode_projection;
        }
        if request.vortex_rolling_window.is_none() {
            request.vortex_rolling_window = self.rolling_window;
        }
        if request.vortex_aggregate.is_none() {
            request.vortex_aggregate = self.aggregate;
        }
        if request.vortex_sort_rows.is_none() {
            request.vortex_sort_rows = self.sort_rows;
        }
        request.vortex_sample_replacement |= self.sample_replacement;
    }
}

fn infer_native_vortex_route_payload(
    request: &PublicWorkflowRouteRequest,
) -> Option<OperationHint> {
    if request.vortex_primitive.is_some() {
        return None;
    }
    if request.surface == "sql" || request.sql_statement.is_some() {
        return infer_native_vortex_sql_payload(request);
    }
    let adapted;
    let summary = match request.input_format.as_deref()? {
        "vortex" => request.plan_summary.as_deref()?,
        format if is_local_file_format(format) => {
            // Adapt only the inert source label. Memory, bindings and operator
            // payloads are unrelated to the format label and stay borrowed.
            adapted = prepared_local_workflow_plan_summary(
                request,
                Path::new(request.input_uri.as_deref()?),
                None,
            )?;
            &adapted
        }
        _ => return None,
    };
    infer_native_vortex_primitive_payload(request, summary)
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(super) fn uses_primitive_source_demand(request: &PublicWorkflowRouteRequest) -> bool {
    normalized_vortex_primitive(request).is_some()
        && (request.native_operator_options == NativeOperatorOptions::Explicit
            || request.sql_statement.is_none())
}

impl PublicWorkflowRouteRequest {
    /// Resolve operation hints once, after options and source aliases are bound.
    /// Route evidence only borrows the result. Rebinding to a prepared source
    /// reuses explicit options and can supply previously unavailable hints.
    pub(super) fn with_inferred_payload(mut self) -> Self {
        if let Some(payload) = infer_native_vortex_route_payload(&self) {
            payload.apply(&mut self);
        }
        self
    }
}
