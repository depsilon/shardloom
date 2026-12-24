#!/usr/bin/env python
# SPDX-License-Identifier: Apache-2.0
"""Validate SQL/Python/DataFrame front-door parity posture.

This gate does not claim broad parity. It fails when the repo cannot clearly
say which front-door workflows share a Vortex-normalized ShardLoom-native
runtime path and which ones still block the user's "build anything, same
behavior/performance" goal.
"""

from __future__ import annotations

import argparse
import ast
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from check_user_surface_graduation_matrix import deferred_methods

SCHEMA_VERSION = "shardloom.sql_python_dataframe_parity_gate.v1"
GATE_ID = "gar-runtime-impl-6c.sql_python_dataframe_parity"

REQUIRED_ROWS = {
    "local_file_filter_project_limit",
    "local_file_join_aggregate_sort_window",
    "generated_source_output",
    "schema_quality_preview",
    "local_vortex_primitive_runtime",
    "typed_nested_compatibility_sink",
    "native_vortex_general_runtime",
    "decoded_materialization_interop",
    "object_store_lakehouse_catalog",
    "arbitrary_sql_python_dataframe_breadth",
    "performance_equivalence",
}

REQUIRED_ADMITTED_ROWS = {
    "local_file_filter_project_limit",
    "local_file_join_aggregate_sort_window",
    "generated_source_output",
    "schema_quality_preview",
    "local_vortex_primitive_runtime",
    "typed_nested_compatibility_sink",
    "native_vortex_general_runtime",
    "decoded_materialization_interop",
    "arbitrary_sql_python_dataframe_breadth",
    "performance_equivalence",
}

REQUIRED_EXPORT_PENDING_ROWS: set[str] = set()

REQUIRED_GAP_ROWS = REQUIRED_ROWS - REQUIRED_ADMITTED_ROWS - REQUIRED_EXPORT_PENDING_ROWS
ADMITTED_RUNTIME_GAP_STATUS = "admitted_scope"
PRECISE_RUNTIME_GAP_STATUSES = {
    "front_door_connection_pending",
    "output_route_pending",
    "claim_evidence_pending",
    "benchmark_publication_pending",
    "runtime_expansion_pending",
    "external_environment_gate_pending",
}
GENERIC_GAP_TERMS = {"unsupported", "blocked", "not complete", "not_complete"}

REQUIRED_SOURCE_MARKERS = {
 'python/src/shardloom/_context_services.py': ['FRONT_DOOR_PARITY_ROWS',
                                     'FRONT_DOOR_SEMANTIC_SURFACE_ROWS',
                                     'def front_door_parity_matrix(',
                                     'def front_door_semantic_surface_matrix('],
 'python/src/shardloom/_context_routes.py': ['class FrontDoorParityMatrix',
                                             'class FrontDoorSemanticSurfaceMatrix',
                                             'pandas_compatible_claim_allowed',
                                             'ansi_sql_compliant_claim_allowed'],
 'python/src/shardloom/_workflow_catalog.py': ['FRONT_DOOR_PARITY_ROWS:',
                                               'FRONT_DOOR_SEMANTIC_SURFACE_ROWS:',
                                               'typed_nested_compatibility_sink',
                                               'arbitrary_sql_python_dataframe_breadth',
                                               'performance_equivalence'],
 'python/src/shardloom/_subquery_predicates.py': ['def _sql_local_subquery_source(',
                                                 'def _quantified_source_predicate(',
                                                 'def any_source(', 'def all_source(', 'def outer(',
                                                 'group_by: object | None = None',
                                                 'having: object | None = None',
                                                 'source_alias: object | None = None'],
 'python/src/shardloom/_scalar_expressions.py': ['def cast(', 'def try_cast(', 'decimal128(p,s)'],
 'python/src/shardloom/_text_expressions.py': ['def unhex(', 'def from_base64('],
 'python/src/shardloom/_frame_joins.py': ['def join(', 'def join_asof(', 'def _joined_frame('],
 'python/src/shardloom/_frame_sets.py': ['def union(', 'def union_all(', 'def intersect(',
                                          'def except_(', 'def except_rows(', 'def subtract('],
 'python/src/shardloom/_frame_outputs.py': ['def write_vortex(', 'def to_pandas('],
 'python/src/shardloom/_frame_transforms.py': ['def dropna(', 'def astype(', 'def nlargest(', 'def nsmallest('],
 'python/src/shardloom/_column_expression.py': ['def is_distinct_from(', 'def is_not_distinct_from('],
 'python/src/shardloom/query.py': ['class LazyFrame', 'def from_sql(',
                                   'def collect(',
                                   'def to_pandas(',
                                   'def sql(',
                                   'def query(',
                                   'def _normalize_sort_nulls(',
                                   'class Result',
                                   'def result_schema(',
                                   'def python_objects('],
 'python/tests/test_query_builder.py': ['test_workflow_route_uses_shared_cli_contract_for_sql_and_dataframe',
                                        'test_local_source_query_builder_keeps_typed_subquery_predicates_scoped',
                                        'test_source_free_sql_collect_returns_the_native_payload',
                                        'test_schema_free_explicit_column_rewrites_stay_on_lazy_vortex_route',
                                        'test_column_expression_builder_formats_admitted_predicate_families',
                                        'test_schema_declared_dataframe_projection_rewrites_fail_closed',
                                        'test_local_csv_query_builder_top_n_after_limit_preserves_input_bound',
                                        'test_materialized_input_boundaries_create_generated_rows',
                                        'test_local_csv_query_builder_write_structured_binary_uses_public_run_facade',
                                        'test_local_csv_query_builder_write_parquet_exposes_typed_nested_sink_boundary',
                                        'test_ordered_grouped_aggregate_forwards_resources_through_dataframe_facades',
                                        'test_ordered_grouped_aggregate_forwards_resources_through_sql_facades'],
 'shardloom-cli/src/workflow_planning.rs': ['cg21.workflow.sample.rng_object_contract_missing',
                                            'cg21.workflow.explode.nested_expansion_unsupported',
                                            'cg21.workflow.pivot.broad_reshape_contract_missing',
                                            'cg21.workflow.pivot_table.broad_aggregate_reshape_contract_missing',
                                            'cg21.workflow.melt.nested_or_broad_index_contract_missing',
                                            'cg21.workflow.rolling.broad_window_semantics_unsupported',
                                            'cg21.workflow.mask.alignment_callable_or_nested_contract_missing',
                                            'cg21.workflow.replace.method_nested_or_mixed_dtype_contract_missing',
                                            'cg21.workflow.set_index.hidden_index_materialization_contract_missing',
                                            'cg21.workflow.sort_index.hidden_index_order_contract_missing',
                                            'cg21.workflow.apply.python_callable_unsupported',
                                            'cg21.workflow.pipe.python_callable_unsupported',
                                            'cg21.workflow.transform.python_callable_unsupported',
                                            'cg21.workflow.applymap.python_callable_unsupported',
                                            'cg21.workflow.map.python_callable_unsupported',
                                            'cg21.workflow.map_rows.python_callable_or_row_udf_unsupported',
                                            'cg21.workflow.eval.expression_engine_unsupported',
                                            'cg21.workflow.fanout.multi_sink_atomicity_contract_missing'],
 'shardloom-cli/src/status_capabilities.rs': ['cg21.workflow.sample.rng_object_contract_missing',
                                              'cg21.workflow.explode.nested_expansion_unsupported',
                                              'cg21.workflow.pivot.broad_reshape_contract_missing',
                                              'cg21.workflow.pivot_table.broad_aggregate_reshape_contract_missing',
                                              'cg21.workflow.melt.nested_or_broad_index_contract_missing',
                                              'cg21.workflow.rolling.broad_window_semantics_unsupported',
                                              'cg21.workflow.mask.alignment_callable_or_nested_contract_missing',
                                              'cg21.workflow.replace.method_nested_or_mixed_dtype_contract_missing',
                                              'cg21.workflow.set_index.hidden_index_materialization_contract_missing',
                                              'cg21.workflow.sort_index.hidden_index_order_contract_missing',
                                              'cg21.workflow.apply.python_callable_unsupported',
                                              'cg21.workflow.pipe.python_callable_unsupported',
                                              'cg21.workflow.transform.python_callable_unsupported',
                                              'cg21.workflow.applymap.python_callable_unsupported',
                                              'cg21.workflow.map.python_callable_unsupported',
                                              'cg21.workflow.map_rows.python_callable_or_row_udf_unsupported',
                                              'cg21.workflow.eval.expression_engine_unsupported',
                                              'cg21.workflow.fanout.multi_sink_atomicity_contract_missing'],
 'python/src/shardloom/_result_schema.py': ['def schema_fields('],
 'python/src/shardloom/_result_values.py': ['def python_rows(', 'def arrow_table('],
 'python/tests/test_native_relational_collection.py': ['test_sql_submits_the_whole_statement_once_for_all_relational_families',
                                                       'test_native_and_mixed_dataframe_relations_reach_the_same_route',
                                                       'test_flat_scalar_sql_preserves_source_bindings_and_reaches_native_admission',
                                                       'test_dataframe_source_declarations_survive_join_set_limit_and_writes',
                                                       'test_sql_having_never_moves_across_order_limit_or_set_stages',
                                                       'test_typed_compatibility_join_without_limit_uses_every_native_writer',
                                                       'test_subquery_helpers_never_discard_transformed_source_operations',
                                                       'test_set_results_compose_and_retain_all_input_declarations_without_io',
                                                       'test_unary_families_compose_after_renamed_ordered_limited_inputs',
                                                       'test_dynamic_pivot_composes_after_renaming_and_submits_the_complete_statement',
                                                       'test_repeated_explode_keeps_nested_stage_order_and_source_declarations'],
 'python/tests/test_native_result_schema.py': ['test_empty_report_retains_exact_field_names_order_types_and_nullability',
                                               'test_scalar_widths_and_nulls_are_preserved_without_float_coercion',
                                               'test_nested_binary_decimal_and_temporal_values_restore_their_logical_types',
                                               'test_value_schema_mismatch_never_silently_coerces',
                                               'test_arrow_keeps_native_widths_nested_fields_empty_schema_and_values'],
 'python/tests/test_native_unary_collection.py': ['test_success_without_native_row_payload_is_a_protocol_error_without_retry',
                                                  'test_pandas_boundary_preserves_nulls_and_full_width_integers',
                                                  'test_numpy_boundary_keeps_scalar_types_and_nested_values_in_two_dimensions'],
 'shardloom-cli/src/sql_syntax.rs': ['fn parse_null_safe_comparison_predicate(',
                                     'fn parse_sort_null_ordering(',
                                     'NULLS FIRST',
                                     'fn parse_scalar_null_or_boolean_predicate('],
 'shardloom-cli/src/sql_native_workload_tests.rs': ['native_workload_sql_ctes_lower_to_shared_sources_joins_and_sets',
                                                    'native_workload_sql_remainder_group_aliases_and_input_precedence',
                                                    'native_workload_sql_text_kernels_preserve_null_and_format_semantics'],
 'shardloom-cli/src/sql_native_relational_aggregate_expression_tests.rs': ['native_typed_reductions_sql_untyped_null_projection_admits_direct_composed_and_empty',
                                                                           'native_typed_reductions_sql_computed_arguments_nulls_constants_and_lazy_branches']}

REQUIRED_DATAFRAME_SEMANTIC_ROW_IDS = {
    "dataframe_construction_read_apis",
    "dataframe_selection_projection",
    "dataframe_filtering",
    "dataframe_type_system",
    "dataframe_casts_coercion",
    "dataframe_missing_data",
    "dataframe_aggregation",
    "dataframe_joins",
    "dataframe_ordering_window",
    "dataframe_reshaping",
    "dataframe_materialization",
    "dataframe_index_semantics",
    "dataframe_expression_callable_apis",
    "dataframe_determinism",
    "dataframe_errors_blockers",
    "dataframe_fallback_boundary",
}

REQUIRED_SQL_SEMANTIC_ROW_IDS = {
    "sql_parser_grammar_scope",
    "sql_binder_name_resolution",
    "sql_type_system",
    "sql_casts_coercion",
    "sql_null_semantics",
    "sql_relational_semantics",
    "sql_operator_semantics",
    "sql_aggregates",
    "sql_joins",
    "sql_subqueries",
    "sql_windows",
    "sql_ordering_collation",
    "sql_errors_edge_cases",
    "sql_fallback_boundary",
}

REQUIRED_SHARED_SEMANTIC_ROW_IDS = {"shared_claim_vocabulary"}

REQUIRED_DATAFRAME_METHOD_STATUSES = {
    "sample": {"production_admitted_local_workflow"},
    "set_index": {"global_runtime_supported"},
    "reset_index": {"global_runtime_supported"},
    "sort_index": {"production_admitted_local_workflow"},
    "pivot": {"production_admitted_local_workflow"},
    "pivot_table": {"production_admitted_local_workflow"},
    "melt": {"production_admitted_local_workflow"},
    "explode": {"production_admitted_local_workflow"},
    "rolling": {"production_admitted_local_workflow"},
    "mask": {"production_admitted_local_workflow"},
    "replace": {"production_admitted_local_workflow"},
    "dropna": {"production_admitted_local_workflow"},
    "fillna": {"production_admitted_local_workflow"},
    "fill_null": {"production_admitted_local_workflow"},
    "isna": {"production_admitted_local_workflow"},
    "isnull": {"production_admitted_local_workflow"},
    "notna": {"production_admitted_local_workflow"},
    "notnull": {"production_admitted_local_workflow"},
    "eval": {"production_admitted_local_workflow"},
    "transform": {"production_admitted_local_workflow"},
    "applymap": {"production_admitted_local_workflow"},
    "map": {"production_admitted_local_workflow"},
    "map_rows": {"production_admitted_local_workflow"},
    "apply": {"lazy_plan_supported"},
    "pipe": {"lazy_plan_supported"},
    "write": {"production_admitted_local_workflow"},
    "write_json": {"production_admitted_local_workflow"},
    "write_jsonl": {"production_admitted_local_workflow"},
    "write_csv": {"production_admitted_local_workflow"},
    "fanout": {"production_admitted_local_workflow"},
    "distinct": {"production_admitted_local_workflow"},
    "drop_duplicates": {"production_admitted_local_workflow"},
    "unique": {"production_admitted_local_workflow"},
}

PLAN_TRANSFORM_ONLY_METHODS = {"apply", "pipe"}

REQUIRED_DATAFRAME_METHOD_FUTURE_CONTRACT_BLOCKERS = {
    "sample": {"cg21.workflow.sample.rng_object_contract_missing"},
    "explode": {"cg21.workflow.explode.nested_expansion_unsupported"},
    "pivot": {"cg21.workflow.pivot.broad_reshape_contract_missing"},
    "pivot_table": {"cg21.workflow.pivot_table.broad_aggregate_reshape_contract_missing"},
    "melt": {"cg21.workflow.melt.nested_or_broad_index_contract_missing"},
    "rolling": {"cg21.workflow.rolling.broad_window_semantics_unsupported"},
    "dropna": {"cg21.workflow.dropna.null_cleanup_semantics_contract_missing"},
    "fillna": {"cg21.workflow.fillna.null_fill_semantics_unsupported"},
    "fill_null": {"cg21.workflow.fillna.null_fill_semantics_unsupported"},
    "isna": {"cg21.workflow.isna.null_mask_semantics_unsupported"},
    "isnull": {"cg21.workflow.isna.null_mask_semantics_unsupported"},
    "notna": {"cg21.workflow.notna.null_mask_semantics_unsupported"},
    "notnull": {"cg21.workflow.notna.null_mask_semantics_unsupported"},
    "mask": {"cg21.workflow.mask.alignment_callable_or_nested_contract_missing"},
    "replace": {
        "cg21.workflow.replace.method_nested_or_mixed_dtype_contract_missing"
    },
    "set_index": {
        "cg21.workflow.set_index.hidden_index_materialization_contract_missing"
    },
    "sort_index": {"cg21.workflow.sort_index.hidden_index_order_contract_missing"},
    "apply": {"cg21.workflow.apply.python_callable_unsupported"},
    "pipe": {"cg21.workflow.pipe.python_callable_unsupported"},
    "transform": {"cg21.workflow.transform.python_callable_unsupported"},
    "applymap": {"cg21.workflow.applymap.python_callable_unsupported"},
    "map": {"cg21.workflow.map.python_callable_unsupported"},
    "map_rows": {"cg21.workflow.map_rows.python_callable_or_row_udf_unsupported"},
    "eval": {"cg21.workflow.eval.expression_engine_unsupported"},
    "fanout": {"cg21.workflow.fanout.multi_sink_atomicity_contract_missing"},
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=ROOT)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("target/sql-python-dataframe-parity-gate.json"),
    )
    return parser.parse_args()


def resolve(repo_root: Path, path: Path) -> Path:
    return path if path.is_absolute() else repo_root / path


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8") if path.exists() else ""


DEFERRED_METHODS = {
    ("_FrameMethods", "_frame_outputs", "FrameOutputs"): ("write_vortex",),
    ("_FrameMethods", "_frame_transforms", "FrameTransforms"): ("dropna",),
    ("_FrameMethods", "_frame_joins", "FrameJoins"): ("join", "join_asof"),
    ("_FrameMethods", "_frame_sets", "FrameSets"): ("intersect", "except_rows"),
    ("_ColumnMethods", "_scalar_expressions", "ScalarExpressions"): ("cast",),
    ("_ColumnMethods", "_subquery_predicates", "RelationPredicates"): ("any_source",),
    ("_ColumnMethods", "_text_expressions", "TextExpressions"): ("unhex",),
}


def deferred_method_blockers(source: str, columns: str) -> list[str]:
    try:
        trees = {"_FrameMethods": ast.parse(source), "_ColumnMethods": ast.parse(columns)}
        blockers = []
        for (mixin, module, owner), required in DEFERRED_METHODS.items():
            names = deferred_methods(trees[mixin], mixin, module, owner)
            for name in required:
                if names.count(name) != 1:
                    blockers.append(f"{mixin}.{name} must bind once to {module}.{owner}")
        return blockers
    except (SyntaxError, ValueError) as error:
        return [f"invalid deferred query declarations: {error}"]


def missing_marker_blockers(repo_root: Path) -> list[str]:
    blockers: list[str] = []
    for rel_path, markers in REQUIRED_SOURCE_MARKERS.items():
        text = read_text(repo_root / rel_path)
        if not text:
            blockers.append(f"missing required file: {rel_path}")
            continue
        if rel_path == "python/src/shardloom/query.py":
            columns = read_text(repo_root / "python/src/shardloom/_column_expression.py")
            blockers.extend(deferred_method_blockers(text, columns))
        for marker in markers:
            if marker not in text:
                blockers.append(f"{rel_path} missing marker: {marker}")
    return blockers


def load_matrix(repo_root: Path) -> Any:
    src = repo_root / "python" / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))
    from shardloom import ShardLoomContext

    return ShardLoomContext(client=None).front_door_parity_matrix()


def load_dataframe_method_matrix(repo_root: Path) -> Any:
    src = repo_root / "python" / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))
    from shardloom.context import DATAFRAME_METHOD_CAPABILITY_ROWS

    # This source contract checks static rows, not installed backend availability.
    # The runtime matrix uses these same rows with an execution capability envelope.
    return SimpleNamespace(rows=DATAFRAME_METHOD_CAPABILITY_ROWS)


def load_dataframe_future_contract_matrix(repo_root: Path) -> Any:
    src = repo_root / "python" / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))
    from shardloom.context import DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX

    return DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX


def load_semantic_surface_matrix(repo_root: Path) -> Any:
    src = repo_root / "python" / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))
    from shardloom import ShardLoomContext

    return ShardLoomContext(client=None).front_door_semantic_surface_matrix()


def row_payload(row: Any) -> dict[str, Any]:
    return {
        "row_id": row.row_id,
        "workflow": row.workflow,
        "support_status": row.support_status,
        "runtime_gap_status": row.runtime_gap_status,
        "sql_surface": row.sql_surface,
        "python_surface": row.python_surface,
        "dataframe_surface": row.dataframe_surface,
        "shared_runtime_path": row.shared_runtime_path,
        "parity_status": row.parity_status,
        "performance_equivalence_status": row.performance_equivalence_status,
        "runtime_execution": row.runtime_execution,
        "data_read": row.data_read,
        "write_io": row.write_io,
        "materialization_required": row.materialization_required,
        "fallback_attempted": row.fallback_attempted,
        "external_engine_invoked": row.external_engine_invoked,
        "blocker_id": row.blocker_id,
        "required_evidence": list(row.required_evidence),
        "claim_boundary": row.claim_boundary,
    }


def dataframe_method_payload(row: Any) -> dict[str, Any]:
    return {
        "method": row.method,
        "family": row.family,
        "support_status": row.support_status,
        "runtime_execution": row.runtime_execution,
        "data_read": row.data_read,
        "write_io": row.write_io,
        "materialization_required": row.materialization_required,
        "diagnostic_operation": row.diagnostic_operation,
        "blocker_id": row.blocker_id,
        "future_contract_blocker_ids": list(row.future_contract_blocker_ids),
        "required_evidence": list(row.required_evidence),
        "claim_boundary": row.claim_boundary,
    }


def dataframe_future_contract_payload(row: Any) -> dict[str, Any]:
    return {
        "blocker_id": row.blocker_id,
        "affected_methods": list(row.affected_methods),
        "classification": row.classification,
        "current_runtime_status": row.current_runtime_status,
        "v1_resolution": row.v1_resolution,
        "next_action": row.next_action,
        "fallback_attempted": row.fallback_attempted,
        "external_engine_invoked": row.external_engine_invoked,
    }


def semantic_surface_payload(row: Any) -> dict[str, Any]:
    return {
        "row_id": row.row_id,
        "surface": row.surface,
        "semantic_family": row.semantic_family,
        "admitted_scope": row.admitted_scope,
        "unsupported_scope": row.unsupported_scope,
        "deterministic_blockers": row.deterministic_blockers,
        "fallback_attempted": row.fallback_attempted,
        "external_engine_invoked": row.external_engine_invoked,
        "required_evidence": list(row.required_evidence),
        "claim_boundary": row.claim_boundary,
    }


def validate_dataframe_method_surface(
    matrix: Any,
) -> tuple[list[dict[str, Any]], dict[str, int], list[str]]:
    rows = [dataframe_method_payload(row) for row in matrix.rows]
    by_method = {str(row["method"]): row for row in rows}
    blockers: list[str] = []
    status_counts: dict[str, int] = {}
    for row in rows:
        status = str(row["support_status"])
        status_counts[status] = status_counts.get(status, 0) + 1
        if row["blocker_id"]:
            blockers.append(f"{row['method']}: method matrix must not carry active blocker_id")

    for method, expected_blockers in REQUIRED_DATAFRAME_METHOD_FUTURE_CONTRACT_BLOCKERS.items():
        row = by_method.get(method)
        if row is None:
            blockers.append(f"dataframe method matrix missing required method {method}")
            continue
        observed = set(row.get("future_contract_blocker_ids") or [])
        missing = expected_blockers - observed
        if missing:
            blockers.append(
                f"{method}: missing future_contract_blocker_ids {sorted(missing)!r}"
            )

    for method, allowed_statuses in REQUIRED_DATAFRAME_METHOD_STATUSES.items():
        row = by_method.get(method)
        if row is None:
            blockers.append(f"dataframe method matrix missing required method {method}")
            continue
        status = str(row["support_status"])
        if status not in allowed_statuses:
            blockers.append(
                f"{method}: support_status {status!r} not in {sorted(allowed_statuses)!r}"
            )
        if method not in PLAN_TRANSFORM_ONLY_METHODS and row["runtime_execution"] is not True:
            blockers.append(f"{method}: feasible method shape must have runtime_execution=true")
        if method in PLAN_TRANSFORM_ONLY_METHODS and row["runtime_execution"] is not False:
            blockers.append(f"{method}: plan-transform method must remain plan-only")
        if not row["required_evidence"]:
            blockers.append(f"{method}: required_evidence is required")
        if not str(row["claim_boundary"]).strip():
            blockers.append(f"{method}: claim_boundary is required")

    return rows, status_counts, blockers


def validate_dataframe_future_contract_surface(
    matrix: Any,
    method_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int], list[str]]:
    rows = [dataframe_future_contract_payload(row) for row in matrix.rows]
    blockers: list[str] = []
    classification_counts: dict[str, int] = {}
    method_names = {str(row["method"]) for row in method_rows}
    emitted_ids = {
        blocker_id
        for row in method_rows
        for blocker_id in row.get("future_contract_blocker_ids", [])
    }
    classified_ids = {str(row["blocker_id"]) for row in rows}

    for row in rows:
        classification = str(row["classification"])
        classification_counts[classification] = (
            classification_counts.get(classification, 0) + 1
        )
        if not row["affected_methods"]:
            blockers.append(f"{row['blocker_id']}: affected_methods is required")
        for method in row["affected_methods"]:
            if method not in method_names:
                blockers.append(
                    f"{row['blocker_id']}: affected method {method!r} is not in the method matrix"
                )
        if not str(row["classification"]).strip():
            blockers.append(f"{row['blocker_id']}: classification is required")
        if not str(row["current_runtime_status"]).strip():
            blockers.append(f"{row['blocker_id']}: current_runtime_status is required")
        if not str(row["v1_resolution"]).strip():
            blockers.append(f"{row['blocker_id']}: v1_resolution is required")
        if not str(row["next_action"]).strip():
            blockers.append(f"{row['blocker_id']}: next_action is required")
        if row["fallback_attempted"] or row["external_engine_invoked"]:
            blockers.append(
                f"{row['blocker_id']}: future-contract boundary must preserve no fallback and no external engine"
            )

    missing = sorted(emitted_ids - classified_ids)
    extra = sorted(classified_ids - emitted_ids)
    if missing:
        blockers.append(f"missing future-contract classifications: {missing!r}")
    if extra:
        blockers.append(f"classified future-contract ids not emitted by method matrix: {extra!r}")

    return rows, classification_counts, blockers


def validate_semantic_surface(matrix: Any) -> tuple[list[dict[str, Any]], list[str]]:
    rows = [semantic_surface_payload(row) for row in matrix.rows]
    blockers: list[str] = []
    by_id = {str(row["row_id"]): row for row in rows}
    required_ids = (
        REQUIRED_DATAFRAME_SEMANTIC_ROW_IDS
        | REQUIRED_SQL_SEMANTIC_ROW_IDS
        | REQUIRED_SHARED_SEMANTIC_ROW_IDS
    )

    missing = sorted(required_ids - by_id.keys())
    if missing:
        blockers.append("semantic surface matrix missing rows: " + ",".join(missing))

    extra = sorted(by_id.keys() - required_ids)
    if extra:
        blockers.append(
            "semantic surface matrix has unclassified extra rows: " + ",".join(extra)
        )

    for row in rows:
        row_id = str(row["row_id"])
        if row["fallback_attempted"] is not False:
            blockers.append(f"{row_id}: fallback_attempted must be false")
        if row["external_engine_invoked"] is not False:
            blockers.append(f"{row_id}: external_engine_invoked must be false")
        if row["deterministic_blockers"] is not True:
            blockers.append(f"{row_id}: deterministic_blockers must be true")
        if not str(row["admitted_scope"]).strip():
            blockers.append(f"{row_id}: admitted_scope is required")
        if not str(row["unsupported_scope"]).strip():
            blockers.append(f"{row_id}: unsupported_scope is required")
        if not str(row["claim_boundary"]).strip():
            blockers.append(f"{row_id}: claim_boundary is required")
        if not row["required_evidence"]:
            blockers.append(f"{row_id}: required_evidence is required")
        surface = str(row["surface"])
        if surface not in {"dataframe", "sql", "shared"}:
            blockers.append(f"{row_id}: unknown semantic surface {surface!r}")
        if row_id.startswith("dataframe_") and surface != "dataframe":
            blockers.append(f"{row_id}: dataframe row must use surface=dataframe")
        if row_id.startswith("sql_") and surface != "sql":
            blockers.append(f"{row_id}: sql row must use surface=sql")

    if matrix.pandas_compatible_claim_allowed is not False:
        blockers.append("pandas_compatible_claim_allowed must remain false")
    if matrix.polars_compatible_claim_allowed is not False:
        blockers.append("polars_compatible_claim_allowed must remain false")
    if matrix.broad_dataframe_compatible_claim_allowed is not False:
        blockers.append("broad_dataframe_compatible_claim_allowed must remain false")
    if matrix.ansi_sql_compliant_claim_allowed is not False:
        blockers.append("ansi_sql_compliant_claim_allowed must remain false")
    if matrix.all_no_fallback_no_external_engine is not True:
        blockers.append("semantic all_no_fallback_no_external_engine must be true")
    if matrix.all_deterministic_blockers is not True:
        blockers.append("semantic all_deterministic_blockers must be true")
    if set(matrix.dataframe_row_ids) != REQUIRED_DATAFRAME_SEMANTIC_ROW_IDS:
        blockers.append("dataframe semantic row ids do not match required surface")
    if set(matrix.sql_row_ids) != REQUIRED_SQL_SEMANTIC_ROW_IDS:
        blockers.append("sql semantic row ids do not match required surface")
    if set(matrix.shared_row_ids) != REQUIRED_SHARED_SEMANTIC_ROW_IDS:
        blockers.append("shared semantic row ids do not match required surface")

    return rows, blockers


def validate_matrix(matrix: Any) -> tuple[list[dict[str, Any]], list[str]]:
    rows = [row_payload(row) for row in matrix.rows]
    blockers: list[str] = []
    by_id = {str(row["row_id"]): row for row in rows}

    missing = sorted(REQUIRED_ROWS - by_id.keys())
    if missing:
        blockers.append("front-door parity matrix missing rows: " + ",".join(missing))

    extra = sorted(by_id.keys() - REQUIRED_ROWS)
    if extra:
        blockers.append("front-door parity matrix has unclassified extra rows: " + ",".join(extra))

    for row in rows:
        row_id = str(row["row_id"])
        if row["fallback_attempted"] is not False:
            blockers.append(f"{row_id}: fallback_attempted must be false")
        if row["external_engine_invoked"] is not False:
            blockers.append(f"{row_id}: external_engine_invoked must be false")
        if not str(row["claim_boundary"]).strip():
            blockers.append(f"{row_id}: claim_boundary is required")
        if not row["required_evidence"]:
            blockers.append(f"{row_id}: required_evidence is required")
        if row_id in REQUIRED_ADMITTED_ROWS:
            if row["parity_status"] != "equivalent_admitted_scope":
                blockers.append(f"{row_id}: admitted row must be equivalent_admitted_scope")
            if row["runtime_gap_status"] != ADMITTED_RUNTIME_GAP_STATUS:
                blockers.append(f"{row_id}: admitted row must use runtime_gap_status=admitted_scope")
            if row["runtime_execution"] is not True:
                blockers.append(f"{row_id}: admitted row must have runtime_execution=true")
            if "no_benchmark_claim" not in str(row["performance_equivalence_status"]):
                blockers.append(f"{row_id}: admitted row must avoid benchmarked performance claim")
            if row["blocker_id"] is not None:
                blockers.append(f"{row_id}: admitted scoped row must not carry blocker_id")
        if row_id in REQUIRED_EXPORT_PENDING_ROWS:
            if row["parity_status"] != "deterministic_blocker_until_native_export_contract":
                blockers.append(
                    f"{row_id}: export-pending row must use native export blocker parity"
                )
            if row["runtime_gap_status"] != "native_compatibility_export_contract_missing":
                blockers.append(
                    f"{row_id}: export-pending row must use native compatibility export gap"
                )
            if row["runtime_execution"] is not False:
                blockers.append(f"{row_id}: export-pending row must have runtime_execution=false")
            if row["write_io"] is not False:
                blockers.append(f"{row_id}: export-pending row must have write_io=false")
            if not row["blocker_id"]:
                blockers.append(f"{row_id}: export-pending row must name blocker_id")
        if row_id in REQUIRED_GAP_ROWS:
            if row["parity_status"] != "front_door_gap":
                blockers.append(f"{row_id}: gap row must be front_door_gap")
            runtime_gap_status = str(row["runtime_gap_status"])
            if runtime_gap_status not in PRECISE_RUNTIME_GAP_STATUSES:
                blockers.append(
                    f"{row_id}: gap row must use a precise runtime_gap_status, got "
                    f"{runtime_gap_status!r}"
                )
            if runtime_gap_status.lower() in GENERIC_GAP_TERMS:
                blockers.append(f"{row_id}: gap row must not use generic runtime_gap_status")
            support_status = str(row["support_status"]).lower()
            if support_status in GENERIC_GAP_TERMS:
                blockers.append(f"{row_id}: gap support_status must be a concrete pending label")
            shared_runtime_path = str(row["shared_runtime_path"]).lower()
            if shared_runtime_path.strip() in GENERIC_GAP_TERMS:
                blockers.append(f"{row_id}: shared_runtime_path must not be generic unsupported prose")
            if not row["blocker_id"]:
                blockers.append(f"{row_id}: gap row must name blocker_id")

    if matrix.flexible_anything_claim_allowed is not False:
        blockers.append("flexible_anything_claim_allowed must remain false")
    if matrix.performance_equivalence_claim_allowed is not False:
        blockers.append("performance_equivalence_claim_allowed must remain false")
    if matrix.scoped_local_front_door_parity_supported is not True:
        blockers.append("scoped_local_front_door_parity_supported must be true")
    if matrix.all_no_fallback_no_external_engine is not True:
        blockers.append("all_no_fallback_no_external_engine must be true")
    if matrix.all_broad_gaps_have_precise_runtime_status is not True:
        blockers.append("all_broad_gaps_have_precise_runtime_status must be true")

    return rows, blockers


def build_report(repo_root: Path) -> dict[str, Any]:
    matrix = load_matrix(repo_root)
    rows, matrix_blockers = validate_matrix(matrix)
    dataframe_methods, dataframe_status_counts, dataframe_blockers = (
        validate_dataframe_method_surface(load_dataframe_method_matrix(repo_root))
    )
    (
        dataframe_future_contract_rows,
        dataframe_future_contract_classification_counts,
        dataframe_future_contract_blockers,
    ) = validate_dataframe_future_contract_surface(
        load_dataframe_future_contract_matrix(repo_root),
        dataframe_methods,
    )
    semantic_matrix = load_semantic_surface_matrix(repo_root)
    semantic_rows, semantic_blockers = validate_semantic_surface(semantic_matrix)
    marker_blockers = missing_marker_blockers(repo_root)
    blockers = [
        *matrix_blockers,
        *dataframe_blockers,
        *dataframe_future_contract_blockers,
        *semantic_blockers,
        *marker_blockers,
    ]
    remaining_gaps = [
        row
        for row in rows
        if row["parity_status"] == "front_door_gap" or row["blocker_id"]
    ]
    dataframe_named_surface_rows = [
        row
        for row in dataframe_methods
        if row["method"] in REQUIRED_DATAFRAME_METHOD_STATUSES
    ]
    dataframe_pending_or_unsupported_rows = [
        row
        for row in dataframe_methods
        if "pending" in str(row["support_status"]).lower()
        or "unsupported" in str(row["support_status"]).lower()
    ]
    dataframe_future_contract_blocker_ids = sorted(
        {
            blocker_id
            for row in dataframe_methods
            for blocker_id in row.get("future_contract_blocker_ids", [])
        }
    )
    return {
        "schema_version": SCHEMA_VERSION,
        "gate_id": GATE_ID,
        "status": "passed" if not blockers else "blocked",
        "claim_gate_status": "not_claim_grade",
        "covered_phase_items": ["GAR-RUNTIME-IMPL-6C", "CG-20", "CG-21", "CG-22"],
        "scoped_local_front_door_parity_supported": matrix.scoped_local_front_door_parity_supported,
        "v1_scope_document": matrix.v1_scope_document,
        "v1_scope_ready": matrix.v1_scope_ready,
        "v1_supported_row_ids": list(matrix.v1_supported_row_ids),
        "v1_pending_row_ids": list(matrix.v1_pending_row_ids),
        "v1_example_scenario_ids": list(matrix.v1_example_scenario_ids),
        "v1_expected_error_scenario_ids": list(matrix.v1_expected_error_scenario_ids),
        "flexible_anything_claim_allowed": matrix.flexible_anything_claim_allowed,
        "performance_equivalence_claim_allowed": matrix.performance_equivalence_claim_allowed,
        "all_no_fallback_no_external_engine": matrix.all_no_fallback_no_external_engine,
        "row_count": len(rows),
        "dataframe_method_row_count": len(dataframe_methods),
        "dataframe_method_support_status_counts": dataframe_status_counts,
        "dataframe_method_blocker_count": len(
            [row for row in dataframe_methods if row["blocker_id"]]
        ),
        "dataframe_future_contract_blocker_count": len(
            dataframe_future_contract_blocker_ids
        ),
        "dataframe_future_contract_blocker_ids": dataframe_future_contract_blocker_ids,
        "dataframe_future_contract_classification_count": len(
            dataframe_future_contract_rows
        ),
        "dataframe_future_contract_classification_counts": (
            dataframe_future_contract_classification_counts
        ),
        "dataframe_future_contract_classification_rows": dataframe_future_contract_rows,
        "dataframe_future_contract_repo_feasible_count": len(
            [
                row
                for row in dataframe_future_contract_rows
                if row["classification"] == "repo_feasible_contract_needed"
            ]
        ),
        "dataframe_future_contract_unsafe_callable_count": len(
            [
                row
                for row in dataframe_future_contract_rows
                if row["classification"] == "unsafe_callable_boundary"
            ]
        ),
        "dataframe_method_pending_or_unsupported_count": len(
            dataframe_pending_or_unsupported_rows
        ),
        "dataframe_named_runtime_surface_status": (
            "passed" if not dataframe_blockers else "blocked"
        ),
        "dataframe_named_runtime_surface_ids": [
            str(row["method"]) for row in dataframe_named_surface_rows
        ],
        "dataframe_named_runtime_surface_rows": dataframe_named_surface_rows,
        "dataframe_plan_transform_only_method_ids": sorted(PLAN_TRANSFORM_ONLY_METHODS),
        "semantic_surface_status": "passed" if not semantic_blockers else "blocked",
        "front_door_semantic_surface_schema_version": semantic_matrix.schema_version,
        "semantic_surface_row_count": len(semantic_rows),
        "dataframe_semantic_surface_row_ids": list(semantic_matrix.dataframe_row_ids),
        "sql_semantic_surface_row_ids": list(semantic_matrix.sql_row_ids),
        "shared_semantic_surface_row_ids": list(semantic_matrix.shared_row_ids),
        "dataframe_claim_statement": semantic_matrix.dataframe_claim_statement,
        "dataframe_subset_claim_statement": (
            semantic_matrix.dataframe_subset_claim_statement
        ),
        "sql_claim_statement": semantic_matrix.sql_claim_statement,
        "pandas_compatible_claim_allowed": (
            semantic_matrix.pandas_compatible_claim_allowed
        ),
        "polars_compatible_claim_allowed": (
            semantic_matrix.polars_compatible_claim_allowed
        ),
        "broad_dataframe_compatible_claim_allowed": (
            semantic_matrix.broad_dataframe_compatible_claim_allowed
        ),
        "ansi_sql_compliant_claim_allowed": (
            semantic_matrix.ansi_sql_compliant_claim_allowed
        ),
        "semantic_surface_all_no_fallback_no_external_engine": (
            semantic_matrix.all_no_fallback_no_external_engine
        ),
        "semantic_surface_all_deterministic_blockers": (
            semantic_matrix.all_deterministic_blockers
        ),
        "semantic_surface_rows": semantic_rows,
        "runtime_gap_status_vocabulary": [
            ADMITTED_RUNTIME_GAP_STATUS,
            *sorted(PRECISE_RUNTIME_GAP_STATUSES),
        ],
        "runtime_gap_status_counts": dict(matrix.runtime_gap_status_counts),
        "admitted_row_count": len(
            [row for row in rows if row["parity_status"] == "equivalent_admitted_scope"]
        ),
        "remaining_gap_count": len(remaining_gaps),
        "remaining_gap_row_ids": [str(row["row_id"]) for row in remaining_gaps],
        "rows": rows,
        "all_broad_gaps_have_precise_runtime_status": matrix.all_broad_gaps_have_precise_runtime_status,
        "vortex_normalization_contract": (
            "User inputs are front doors into ShardLoom's Vortex-backed runtime path: native "
            ".vortex sources start at the Vortex boundary, while compatibility files, generated "
            "rows, and materialized Python/Arrow snapshots must expose their adapter-to-Vortex "
            "normalization or preparation boundary before broad runtime-ready claims."
        ),
        "claim_boundary": (
            "ShardLoom has scoped local SQL/Python/DataFrame-style parity where rows declare "
            "equivalent_admitted_scope and a shared ShardLoom runtime path. It exposes a "
            "documented subset of pandas/Polars-style DataFrame operations and a documented "
            "SQL-standard-inspired SELECT-query subset for admitted routes. Broad arbitrary "
            "DataFrame compatibility, broad pandas/Polars compatibility, broad SQL-standard/ANSI-style "
            "compliance, and performance equivalence remain disallowed until the matching "
            "runtime-expansion checklist rows are closed with explicit Vortex-normalization, "
            "correctness, execution-certificate, native-I/O, and benchmark evidence."
        ),
        "blockers": blockers,
    }


def main() -> int:
    args = parse_args()
    repo_root = args.repo_root.resolve()
    output = resolve(repo_root, args.output)
    report = build_report(repo_root)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if report["blockers"]:
        for blocker in report["blockers"]:
            print(f"front-door parity blocker: {blocker}")
        return 1
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
