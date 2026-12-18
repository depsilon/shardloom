# SPDX-License-Identifier: Apache-2.0
"""Static DataFrame method and contract declarations loaded on capability lookup."""

from __future__ import annotations

from typing import Sequence

from ._context_capabilities import (
    DataFrameFutureContractClassification,
    DataFrameFutureContractClassificationMatrix,
    DataFrameMethodCapability,
)


def _df_method(
    method: str,
    family: str,
    support_status: str,
    *,
    diagnostic_operation: str | None = None,
    blocker_id: str | None = None,
    future_contract_blocker_ids: Sequence[str] = (),
    required_evidence: Sequence[str] = (),
    runtime_execution: bool = False,
    data_read: bool = False,
    materialization_required: bool = False,
    write_io: bool = False,
    claim_boundary: str,
) -> DataFrameMethodCapability:
    return DataFrameMethodCapability(
        method=method,
        family=family,
        support_status=support_status,
        claim_gate_status="not_claim_grade",
        diagnostic_operation=diagnostic_operation,
        blocker_id=blocker_id,
        future_contract_blocker_ids=tuple(future_contract_blocker_ids),
        required_evidence=tuple(required_evidence),
        runtime_execution=runtime_execution,
        data_read=data_read,
        write_io=write_io,
        materialization_required=materialization_required,
        fallback_attempted=False,
        external_engine_invoked=False,
        claim_boundary=claim_boundary,
    )
_LAZY_DECLARATION_BOUNDARY = (
    "Side-effect-free lazy declaration only; no data read, runtime execution, "
    "write I/O, DataFrame runtime, or performance claim."
)
_MATERIALIZATION_BOUNDARY = (
    "Scoped bounded decoded materialization only for admitted local-source ShardLoom rows and "
    "explicit materialized input snapshots. Optional pandas/Arrow/NumPy packages are containers "
    "or compatibility encoders, not execution engines; no object-store/table source, external "
    "engine, fallback, broad notebook runtime, or production performance claim."
)
_GENERATED_OUTPUT_BOUNDARY = (
    "Scoped local generated-output runtime only; user rows, engine-native range/sequence, and "
    "source-free SQL VALUES/literal SELECT/generate_series/range, including scoped value-column "
    "range projections, write local JSONL/CSV with "
    "generated-source and output evidence, but no broad DataFrame runtime, broad SQL runtime, "
    "object-store/lakehouse, Foundry, performance, or production claim."
)


_SAMPLE_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.sample.rng_object_contract_missing",
)
_EXPLODE_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.explode.nested_expansion_unsupported",
)
_PIVOT_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.pivot.broad_reshape_contract_missing",
)
_PIVOT_TABLE_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.pivot_table.broad_aggregate_reshape_contract_missing",
)
_MELT_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.melt.nested_or_broad_index_contract_missing",
)
_ROLLING_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.rolling.broad_window_semantics_unsupported",
)
_DROPNA_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.dropna.null_cleanup_semantics_contract_missing",
)
_FILLNA_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.fillna.null_fill_semantics_unsupported",
)
_ISNA_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.isna.null_mask_semantics_unsupported",
)
_NOTNA_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.notna.null_mask_semantics_unsupported",
)
_MASK_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.mask.alignment_callable_or_nested_contract_missing",
)
_REPLACE_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.replace.method_nested_or_mixed_dtype_contract_missing",
)
_SET_INDEX_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.set_index.hidden_index_materialization_contract_missing",
)
_SORT_INDEX_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.sort_index.hidden_index_order_contract_missing",
)
_APPLY_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.apply.python_callable_unsupported",
)
_PIPE_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.pipe.python_callable_unsupported",
)
_TRANSFORM_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.transform.python_callable_unsupported",
)
_APPLYMAP_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.applymap.python_callable_unsupported",
)
_MAP_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.map.python_callable_unsupported",
)
_MAP_ROWS_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.map_rows.python_callable_or_row_udf_unsupported",
)
_EVAL_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.eval.expression_engine_unsupported",
)
_FANOUT_FUTURE_CONTRACT_BLOCKERS = (
    "cg21.workflow.fanout.multi_sink_atomicity_contract_missing",
)


def _df_future_contract(
    blocker_id: str,
    affected_methods: Sequence[str],
    classification: str,
    *,
    current_runtime_status: str,
    v1_resolution: str,
    next_action: str,
) -> DataFrameFutureContractClassification:
    return DataFrameFutureContractClassification(
        blocker_id=blocker_id,
        affected_methods=tuple(affected_methods),
        classification=classification,
        current_runtime_status=current_runtime_status,
        v1_resolution=v1_resolution,
        next_action=next_action,
        fallback_attempted=False,
        external_engine_invoked=False,
    )


DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_ROWS: tuple[
    DataFrameFutureContractClassification, ...
] = (
    _df_future_contract(
        _SAMPLE_FUTURE_CONTRACT_BLOCKERS[0],
        ("sample",),
        "scoped_product_boundary",
        current_runtime_status="scoped_seeded_and_weighted_sample_admitted",
        v1_resolution="opaque pandas/NumPy RNG-object parity is outside the v1 product contract",
        next_action="Keep integer seed/random_state and typed weight-column routes admitted; keep opaque RNG objects blocked with deterministic diagnostics unless ShardLoom adopts an explicit RNG-state import contract.",
    ),
    _df_future_contract(
        _EXPLODE_FUTURE_CONTRACT_BLOCKERS[0],
        ("explode",),
        "repo_feasible_contract_needed",
        current_runtime_status="single_multi_nullable_nested_element_and_single_level_dotted_struct_field_explode_admitted",
        v1_resolution="multi-level nested-field and broad accessor expansion need explicit nested accessor projection contracts",
        next_action="Keep declared list/fixed-size-list columns and single-level list-of-struct dotted accessors admitted; promote deeper accessor expansion only through explicit typed nested-field projection contracts.",
    ),
    _df_future_contract(
        _PIVOT_FUTURE_CONTRACT_BLOCKERS[0],
        ("pivot",),
        "repo_feasible_contract_needed",
        current_runtime_status="single_index_domain_value_pivot_static_nested_roles_first_unique_sparse_state_admitted",
        v1_resolution="multi-index, multi-value, and hidden-index parity variants need broader reshape contracts",
        next_action="Keep scalar and static List/FixedSizeList/Struct roles admitted with first_unique duplicate handling, dynamic schema and compact native state evidence; add multi-axis reshape only with explicit output-shape contracts.",
    ),
    _df_future_contract(
        _PIVOT_TABLE_FUTURE_CONTRACT_BLOCKERS[0],
        ("pivot_table",),
        "repo_feasible_contract_needed",
        current_runtime_status="single_value_scalar_reductions_and_nested_first_unique_count_min_max_pivot_table_admitted",
        v1_resolution="multi-index, multi-value, custom aggregate/callable, and hidden-index parity variants need broader reshape contracts",
        next_action="Keep admitted scalar reductions and static nested first_unique/count/min/max cells; nested fill is absent/NULL and nested extrema margins require UTF8 index. Add multi-axis/custom aggregation only through explicit output-shape and UDF contracts.",
    ),
    _df_future_contract(
        _MELT_FUTURE_CONTRACT_BLOCKERS[0],
        ("melt",),
        "repo_feasible_contract_needed",
        current_runtime_status="explicit_flat_scalar_melt_with_optional_row_number_admitted",
        v1_resolution="nested, multi-index, and broad pandas melt variants need explicit unpivot output-shape contracts",
        next_action="Keep scoped flat scalar melt admitted; add nested/multi-index melt only with explicit cardinality, dtype-widening, and row-number evidence.",
    ),
    _df_future_contract(
        _ROLLING_FUTURE_CONTRACT_BLOCKERS[0],
        ("rolling",),
        "repo_feasible_contract_needed",
        current_runtime_status="source_order_fixed_row_window_sum_mean_count_min_max_valid_observation_nulls_centered_admitted",
        v1_resolution="time/calendar and custom rolling windows need broader ordered-frame contracts",
        next_action="Keep fixed-row valid-observation and centered rolling admitted; add time-aware/custom windows only with explicit frame, spill, and ordering evidence.",
    ),
    _df_future_contract(
        _DROPNA_FUTURE_CONTRACT_BLOCKERS[0],
        ("dropna",),
        "repo_feasible_contract_needed",
        current_runtime_status="explicit_subset_how_any_all_thresh_dropna_admitted",
        v1_resolution="column-axis, inplace, and broad result-shape variants need explicit null-cleanup profiles",
        next_action="Add null-cleanup profiles for axis=1/columns and pandas result-shape behavior with decoded-reference fixtures.",
    ),
    _df_future_contract(
        _FILLNA_FUTURE_CONTRACT_BLOCKERS[0],
        ("fillna", "fill_null"),
        "repo_feasible_contract_needed",
        current_runtime_status="scalar_per_column_literal_and_forward_fill_limit_profiles_admitted",
        v1_resolution="backfill, aggregate, join, and broad dtype-coercion variants need fill profiles",
        next_action="Keep scalar/per-column literal fill and source-order forward-fill admitted; add backfill and broad plan-result fill profiles only with explicit bounded lookahead or output-shape evidence.",
    ),
    _df_future_contract(
        _ISNA_FUTURE_CONTRACT_BLOCKERS[0],
        ("isna", "isnull"),
        "repo_feasible_contract_needed",
        current_runtime_status="explicit_or_declared_column_null_mask_admitted",
        v1_resolution="broad pandas mask shape and non-local plan variants need result-shape contracts",
        next_action="Add mask result-shape fixtures for aggregate, join, window, and expression routes.",
    ),
    _df_future_contract(
        _NOTNA_FUTURE_CONTRACT_BLOCKERS[0],
        ("notna", "notnull"),
        "repo_feasible_contract_needed",
        current_runtime_status="explicit_or_declared_column_not_null_mask_admitted",
        v1_resolution="broad pandas mask shape and non-local plan variants need result-shape contracts",
        next_action="Mirror IS NULL mask shape profiles for IS NOT NULL across aggregate, join, window, and expression routes.",
    ),
    _df_future_contract(
        _MASK_FUTURE_CONTRACT_BLOCKERS[0],
        ("mask",),
        "repo_feasible_contract_needed",
        current_runtime_status="scalar_and_null_conditional_rewrite_axis_index_inplace_false_level_none_admitted",
        v1_resolution="alignment, callable, and nested mask variants need typed rewrite contracts",
        next_action="Keep scoped scalar/null conditional rewrites admitted through native expression-project; add alignment and nested-value profiles separately, and keep callables behind typed UDF policy.",
    ),
    _df_future_contract(
        _REPLACE_FUTURE_CONTRACT_BLOCKERS[0],
        ("replace",),
        "repo_feasible_contract_needed",
        current_runtime_status="full_cell_scalar_null_column_nested_mapping_and_scoped_utf8_regex_replace_admitted",
        v1_resolution="method/limit, nested-value, and mixed-dtype replacement need rewrite profiles",
        next_action="Keep scoped scalar/null and UTF-8 regex replacement admitted through native expression-project; add method/limit, nested-value, and mixed-dtype profiles separately with explicit dtype-coercion evidence.",
    ),
    _df_future_contract(
        _SET_INDEX_FUTURE_CONTRACT_BLOCKERS[0],
        ("set_index",),
        "scoped_product_boundary",
        current_runtime_status="explicit_index_metadata_drop_false_admitted",
        v1_resolution="hidden pandas-style index materialization is not part of the ShardLoom runtime contract",
        next_action="Keep index state explicit unless a future product decision adds hidden index materialization with evidence.",
    ),
    _df_future_contract(
        _SORT_INDEX_FUTURE_CONTRACT_BLOCKERS[0],
        ("sort_index",),
        "scoped_product_boundary",
        current_runtime_status="source_order_or_explicit_index_metadata_sort_admitted",
        v1_resolution="hidden pandas-style index ordering is not part of the ShardLoom runtime contract",
        next_action="Keep ordering explicit through columns/index metadata unless hidden index semantics become a product requirement.",
    ),
    _df_future_contract(
        _APPLY_FUTURE_CONTRACT_BLOCKERS[0],
        ("apply",),
        "unsafe_callable_boundary",
        current_runtime_status="explicit_plan_transform_wrapper_admitted",
        v1_resolution="arbitrary Python callable execution requires typed UDF, sandbox, determinism, and effect policy",
        next_action="Define typed UDF/sandbox policy before admitting any unwrapped Python callable execution.",
    ),
    _df_future_contract(
        _PIPE_FUTURE_CONTRACT_BLOCKERS[0],
        ("pipe",),
        "unsafe_callable_boundary",
        current_runtime_status="explicit_plan_transform_wrapper_admitted",
        v1_resolution="arbitrary Python callable execution requires typed UDF, sandbox, determinism, and effect policy",
        next_action="Keep pipe as lazy plan transform until typed effect and return-shape policy exists.",
    ),
    _df_future_contract(
        _TRANSFORM_FUTURE_CONTRACT_BLOCKERS[0],
        ("transform",),
        "unsafe_callable_boundary",
        current_runtime_status="declarative_numeric_scalar_assignment_admitted",
        v1_resolution="Python callable transform execution requires typed expression/UDF policy",
        next_action="Expand declarative expression profiles first; keep Python callables behind typed UDF policy.",
    ),
    _df_future_contract(
        _APPLYMAP_FUTURE_CONTRACT_BLOCKERS[0],
        ("applymap",),
        "unsafe_callable_boundary",
        current_runtime_status="explicit_column_transform_wrapper_admitted",
        v1_resolution="Python cell callable execution requires typed UDF, sandbox, determinism, and effect policy",
        next_action="Admit only declarative column transforms until typed cell-UDF policy exists.",
    ),
    _df_future_contract(
        _MAP_FUTURE_CONTRACT_BLOCKERS[0],
        ("map",),
        "unsafe_callable_boundary",
        current_runtime_status="explicit_column_transform_wrapper_admitted",
        v1_resolution="Python element callable execution requires typed UDF, sandbox, determinism, and effect policy",
        next_action="Admit only declarative column transforms until typed element-UDF policy exists.",
    ),
    _df_future_contract(
        _MAP_ROWS_FUTURE_CONTRACT_BLOCKERS[0],
        ("map_rows",),
        "unsafe_callable_boundary",
        current_runtime_status="explicit_row_transform_wrapper_admitted",
        v1_resolution="Python row callable execution requires typed UDF, sandbox, determinism, and effect policy",
        next_action="Admit only declarative row transforms until typed row-UDF policy exists.",
    ),
    _df_future_contract(
        _EVAL_FUTURE_CONTRACT_BLOCKERS[0],
        ("eval",),
        "repo_feasible_contract_needed",
        current_runtime_status="scoped_numeric_single_and_multi_assignment_eval_admitted",
        v1_resolution="broad expression engines, new-column assignment, and non-assignment eval need typed expression contracts",
        next_action="Extend ShardLoom's native expression parser by operator family; do not use pandas/numexpr as execution engines.",
    ),
    _df_future_contract(
        _FANOUT_FUTURE_CONTRACT_BLOCKERS[0],
        ("fanout",),
        "repo_feasible_contract_needed",
        current_runtime_status="jsonl_csv_fanout_staged_atomic_commit_evidence_admitted",
        v1_resolution="non-local, effectful, and broad compatibility fanout destinations need output/effect-policy contracts",
        next_action="Keep scoped local JSONL/CSV staged fanout admitted; add external or broader sink fanout only through typed output/effect policy.",
    ),
)

DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX = (
    DataFrameFutureContractClassificationMatrix(
        rows=DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_ROWS,
    )
)

DATAFRAME_METHOD_CAPABILITY_ROWS: tuple[DataFrameMethodCapability, ...] = (
    _df_method(
        "read_vortex",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "read_csv",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "read_tsv",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "read_json",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "read_parquet",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "read_arrow_ipc",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "read_avro",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "read_orc",
        "source",
        "source_declaration_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "from_rows",
        "source_free_generation",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "range",
        "source_free_generation",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "literal_table",
        "source_free_generation",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "calendar",
        "source_free_generation",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "sequence",
        "source_free_generation",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "sql_values",
        "sql_frontend",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "sql_parser",
            "sql_binder",
            "sql_planner",
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "sql_literal_select",
        "sql_frontend",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "sql_parser",
            "sql_binder",
            "sql_planner",
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "dataframe_source_free_projection",
        "source_free_generation",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "dataframe_literal_projection_contract",
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "dataframe_generated_with_column",
        "source_free_generation",
        "runtime-supported",
        runtime_execution=True,
        write_io=True,
        required_evidence=(
            "generated_row_literal_projection",
            "range_projection_expression_semantics",
            "generated_source_certificate",
            "output_native_io_certificate",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=_GENERATED_OUTPUT_BOUNDARY,
    ),
    _df_method(
        "object_store_generated_output",
        "output",
        "fixture_smoke_supported",
        runtime_execution=True,
        write_io=True,
        materialization_required=True,
        required_evidence=(
            "generated_source_certificate",
            "object_store_write_smoke",
            "object_store_write_policy",
            "output_commit_protocol",
            "no_fallback_evidence",
        ),
        claim_boundary="scoped local-emulator generated-output object-store fixture only; no live S3/GCS/ADLS, lakehouse table commit, production, or performance claim",
    ),
    _df_method(
        "foundry_generated_output",
        "platform",
        "fixture_smoke_supported",
        runtime_execution=True,
        write_io=True,
        materialization_required=True,
        required_evidence=(
            "generated_source_certificate",
            "foundry_style_result_dataset",
            "foundry_style_evidence_dataset",
            "foundry_output_api_invoked_false",
            "foundry_spark_invoked_false",
            "no_fallback_evidence",
        ),
        claim_boundary="local Foundry-style generated-output dataset proof only; no real Foundry runtime, output API, package, production, Marketplace, Spark, object-store, or performance claim",
    ),
    _df_method(
        "filter",
        "lazy_plan",
        "lazy_plan_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "where",
        "lazy_plan",
        "lazy_plan_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "query",
        "lazy_plan",
        "lazy_plan_supported",
        claim_boundary=(
            "Pandas-style alias for filter(...) when no extra query engine kwargs are used. "
            "The predicate remains a lazy ShardLoom expression until an admitted terminal route "
            "runs; pandas expression engines, local variables, and external backends remain "
            "outside the scoped route."
        ),
    ),
    _df_method(
        "select",
        "lazy_plan",
        "lazy_plan_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "project",
        "lazy_plan",
        "lazy_plan_supported",
        claim_boundary=(
            "Alias for select(...). Plan declaration only until an admitted collect/write/"
            "materialization terminal runs through ShardLoom runtime evidence."
        ),
    ),
    _df_method(
        "limit",
        "lazy_plan",
        "lazy_plan_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "rename",
        "dataframe_transform",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "declared_schema_projection_rewrite",
            "projection_alias_contract",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Schema-declared local-source column rename lowers to an admitted ShardLoom SQL "
            "projection alias route when collected or written. Inferred-schema, aggregate, join, "
            "window, expression, and broad production DataFrame rename semantics remain outside "
            "this admitted route and fail closed without pandas/Polars or external fallback."
        ),
    ),
    _df_method(
        "rename_columns",
        "dataframe_transform",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "declared_schema_projection_rewrite",
            "projection_alias_contract",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Alias for rename(...), preserving the same declared-schema projection rewrite and "
            "no-fallback boundary."
        ),
    ),
    _df_method(
        "drop",
        "dataframe_transform",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "declared_schema_projection_rewrite",
            "projection_rewrite_semantics",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Schema-declared local-source column drop lowers to an admitted ShardLoom SQL "
            "projection route when collected or written. Inferred-schema, aggregate, join, "
            "window, expression, and broad production DataFrame drop semantics remain outside "
            "this admitted route and fail closed without hidden all-column reads or external "
            "fallback."
        ),
    ),
    _df_method(
        "drop_columns",
        "dataframe_transform",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "declared_schema_projection_rewrite",
            "projection_rewrite_semantics",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Alias for drop(...), preserving the same declared-schema projection rewrite and "
            "no-fallback boundary."
        ),
    ),
    _df_method(
        "astype",
        "dataframe_transform",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "declared_schema_projection_rewrite",
            "cast_projection_contract",
            "dtype_coercion_policy",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Schema-declared local-source astype lowers to ShardLoom CAST projection rewrites "
            "for explicit dtype maps or one dtype across the current projection. Inferred-schema, "
            "errors='ignore', pandas extension dtypes, index-aware casts, and broad production "
            "DataFrame dtype parity remain outside this scoped route and fail closed."
        ),
    ),
    _df_method(
        "dropna",
        "dataframe_null_cleanup",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_DROPNA_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "declared_schema_filter_rewrite",
            "null_filter_semantics",
            "projection_rewrite_semantics",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Schema-declared local-source dropna lowers to ShardLoom IS NOT NULL filters for "
            "how='any', how='all', or thresh=<int> over an explicit subset or current declared projection. "
            "Inferred-schema, column-axis/inplace, pandas result-shape, and broad production "
            "DataFrame null-drop semantics remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "sample",
        "dataframe_sampling",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_SAMPLE_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_sample_primitive",
            "deterministic_seed_policy",
            "typed_weight_column_sample_contract",
            "bounded_result_contract",
            "bounded_or_fractional_result_contract",
            "replacement_sample_contract",
            "duplicate_output_provenance",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped `sample(n=..., seed=...)`, `sample(n=..., random_state=<int>, "
            "replace=False|True)`, and `sample(frac|fraction=..., seed|random_state=..., "
            "replace=False|True)`, with optional `weights='<numeric-column>'`, "
            "bind local compatibility sources through direct native reads or accept native Vortex input, then "
            "apply deterministic ShardLoom seeded row selection at an explicit bounded "
            "materialization boundary. Replacement sampling carries explicit duplicate-output "
            "provenance, and weighted sampling carries explicit positive weight-column evidence. "
            "Unbounded sampling, opaque RNG objects, and "
            "performance claims remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "explode",
        "dataframe_reshape_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_EXPLODE_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_explode_primitive",
            "typed_list_projection",
            "list_element_scalar_contract",
            "typed_nested_value_contract",
            "nullable_list_null_shape_evidence",
            "single_level_dotted_struct_field_projection",
            "explicit_decode_materialization_boundary",
            "decoded_reference_correctness",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped `explode(\"list_column\")` and same-length multi-column "
            "`explode(\"a\", \"b\", ...)` bind local compatibility sources through direct "
            "native reads or accept native Vortex input, then expand declared list/fixed-size-list columns "
            "with scalar, nullable, list, or struct element values at an explicit ShardLoom "
            "materialization boundary with cardinality and null-shape evidence. Single-level "
            "`explode(\"items.field\")` over list-of-struct elements is admitted as an explicit "
            "field projection. `ignore_index=True` is admitted as a no-hidden-index route option. "
            "Multi-level nested accessors, pandas index semantics, and broad DataFrame parity variants remain "
            "deterministic blockers."
        ),
    ),
    _df_method(
        "merge",
        "dataframe_combine",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "join_alias_semantics",
            "key_resolution_contract",
            "join_operator_capability",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Admitted merge(on=..., how=...) lowers to the ShardLoom join route for "
            "explicit local-source equi-keys. Implicit key inference, left_on/right_on, suffix "
            "handling, right-side operations, pandas/Polars backends, production merge, and broad "
            "DataFrame parity remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "concat",
        "dataframe_combine",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "schema_alignment_contract",
            "set_operation_semantics",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Admitted row-wise concat lowers to UNION ALL only for two local-source branches with "
            "explicit matching projected columns. Schema union/alignment, axis=1, multi-branch, "
            "column-combine, pandas/Polars backend, production concat, and broad DataFrame parity "
            "remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "pivot",
        "dataframe_reshape_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_PIVOT_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_pivot_primitive",
            "single_index_column_contract",
            "single_pivot_column_contract",
            "single_value_column_contract",
            "duplicate_cell_fail_closed_policy",
            "typed_nested_pivot_roles",
            "compact_native_pivot_state",
            "sparse_wide_jsonl_csv_export_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped pivot(index=..., columns=..., values=...) lowers to the native Vortex "
            "pivot primitive for one index column, one pivot column, and one value column "
            "with first-unique duplicate handling and duplicate-cell fail-closed diagnostics. "
            "Static List/FixedSizeList/Struct roles preserve recursive types through compact "
            "native state. Dynamic schemas compose with native operators and bounded local "
            "writers subject to format fidelity, 128 fields and memory admission. ORC admits "
            "supported list/struct payloads; CSV translates nested values to JSON text. Nested roles are included in "
            "published 1.3.0 packages (introduced after v0.4.0). Relational file/resident-memory pivots accept "
            "explicit native spill under one query grant and disk quota; direct unary "
            "execution remains resident and one-shot batch input is unsupported. "
            "Multi-index/multi-value pivots, hidden-index parity, and broader pandas reshape "
            "semantics remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "pivot_table",
        "dataframe_reshape_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_PIVOT_TABLE_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_pivot_primitive",
            "single_index_column_contract",
            "single_pivot_column_contract",
            "single_value_column_contract",
            "explicit_aggregate_kernel",
            "wide_reshape_state",
            "typed_nested_pivot_roles",
            "compact_native_pivot_state",
            "sparse_wide_jsonl_csv_export_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped pivot_table(values=..., index=..., columns=..., aggfunc=first/sum/count/mean/min/max) "
            "lowers to the native Vortex pivot primitive for one index column, one pivot "
            "column, and one value column with dynamic native schema and bounded writer delivery; a single "
            "aggregate may be supplied as a scalar string, one-element sequence, or one-column "
            "mapping. `fill_value`, `dropna`, `margins`, and `margins_name` are admitted for "
            "the scoped aggregate profile with explicit output-policy evidence. Static "
            "List/FixedSizeList/Struct cells admit first_unique/count/min/max; the Python "
            "first alias means first_unique. Nested MIN/MAX skip NULL parents and preserve "
            "complete selected values. Nested fill is absent/NULL, nested index margins "
            "are unsupported, and nested extrema margins require UTF8 index. These nested "
            "roles are included in published 1.3.0 packages (introduced after v0.4.0). Format fidelity, 128 fields "
            "and memory admission still apply. Relational file/resident-memory pivots "
            "accept explicit native spill; direct unary execution remains resident and "
            "one-shot batch input is unsupported. Multi-index, "
            "multiple values, custom callables, hidden-index parity, and broader pandas reshape "
            "semantics remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "melt",
        "dataframe_reshape_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_MELT_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_melt_primitive",
            "explicit_id_value_column_contract",
            "heterogeneous_scalar_value_representation",
            "source_order_row_number_for_ignore_index_false",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped melt is admitted for explicit id columns with explicit or schema-inferred "
            "heterogeneous scalar value columns through the native/prepared Vortex melt primitive. "
            "`ignore_index=False` materializes an explicit source-order row-number column before "
            "melt instead of relying on hidden pandas index state. Nested multi-column expansion "
            "and broad pandas reshape parity remain outside this route."
        ),
    ),
    _df_method(
        "rolling",
        "dataframe_window_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_ROLLING_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_rolling_window_primitive",
            "source_order_window_contract",
            "bounded_centered_window_lookahead",
            "bounded_window_state",
            "complete_window_sum_mean_count_min_max_semantics",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped rolling is admitted for rolling(window=<positive int>, "
            "min_periods<=window, center=True|False).sum(...), .mean(...), .count(...), .min(...), "
            "or .max(...) over "
            "one scalar source-order column through the native/prepared Vortex rolling-window "
            "primitive; time/calendar windows, Python callbacks, custom "
            "aggregates, null-validity variants, and broad pandas rolling parity remain "
            "deterministic blockers."
        ),
    ),
    _df_method(
        "duplicated",
        "dataframe_deduplication_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=(),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_duplicate_mask_primitive",
            "typed_nested_row_key_state",
            "stable_nested_row_key_digest",
            "duplicate_mask_semantics",
            "keep_policy_subset_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "`duplicated(subset=..., keep='first'|'last'|False)` is admitted for declared/projection "
            "scalar, nullable scalar, scalar-list, and scalar-field struct columns through Vortex "
            "preparation or native Vortex input and ShardLoom row-key state. Hidden pandas index "
            "variants and broad DataFrame-library parity remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "tail",
        "dataframe_inspection",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_tail_primitive",
            "source_order_semantics",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped tail(limit) lowers to a native/prepared Vortex scan plus ShardLoom "
            "source-order final-row window. The route reports selected-row decode/materialization "
            "explicitly and does not invoke external fallback. Filtered tail, distinct-tail, "
            "reverse-scan optimization, pandas index semantics, and performance claims remain "
            "outside this explicit claim."
        ),
    ),
    _df_method(
        "describe",
        "dataframe_summary",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_metadata_profile_route",
            "metadata_first_profile_summary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=False,
        claim_boundary=(
            "Scoped describe lowers to ShardLoom's metadata-first native/prepared Vortex profile "
            "route for no-kwargs, optional-column summaries. This is not a pandas-style percentile "
            "matrix, external profiler, arbitrary dtype summary contract, or performance claim."
        ),
    ),
    _df_method(
        "nunique",
        "dataframe_summary",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "distinct_count_semantics",
            "dropna_policy",
            "aggregate_operator_capability",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Admitted one-column nunique(dropna=True) lowers to ShardLoom count(DISTINCT column) "
            "over the current relation. Multi-column, dropna=False, axis/result-shape "
            "pandas parity, production summary claims, and unsafe plan shapes remain outside this "
            "route and fail closed."
        ),
    ),
    _df_method(
        "value_counts",
        "dataframe_summary",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "grouped_count_semantics",
            "dropna_policy",
            "ordering_contract",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Admitted value_counts lowers to ShardLoom group_by(...).count(rows) with "
            "optional IS NOT NULL filtering for dropna and rows-desc ordering. Multi-backend "
            "pandas parity, normalize/bin/axis behavior, production summary claims, and unsafe "
            "plan shapes remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "nlargest",
        "dataframe_ordering",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=(),
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "native_vortex_sort_rows_primitive",
            "top_n_contract",
            "deterministic_tie_policy",
            "source_order_state_budget",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped local-source and native-Vortex nlargest lower to the native/prepared Vortex "
            "sort_rows primitive with deterministic keep='first', keep='last', and keep='all' "
            "tie policy evidence. Hidden pandas index semantics and broad DataFrame-library "
            "parity remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "nsmallest",
        "dataframe_ordering",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=(),
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "native_vortex_sort_rows_primitive",
            "top_n_contract",
            "deterministic_tie_policy",
            "source_order_state_budget",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped local-source and native-Vortex nsmallest lower to the native/prepared Vortex "
            "sort_rows primitive with deterministic keep='first', keep='last', and keep='all' "
            "tie policy evidence. Hidden pandas index semantics and broad DataFrame-library "
            "parity remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "fillna",
        "dataframe_null_cleanup",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_FILLNA_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "null_fill_semantics",
            "dtype_coercion_policy",
            "projection_rewrite_semantics",
            "source_order_forward_fill_state",
            "method_limit_fill_contract",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Schema-declared local-source fillna lowers to ShardLoom COALESCE projection rewrites "
            "for scalar or per-column literal fill values with axis=0/'index' or axis=1/'columns' "
            "spelled as projection-equivalent column rewrites and inplace=False, or to native "
            "source-order forward-fill expression rewrites for fillna(method='ffill', limit=<optional positive int>). Inferred-schema, "
            "aggregate, join, window, expression, backfill, unsupported literal, and broad "
            "pandas DataFrame-wide null-fill semantics remain outside this scoped route and fail closed."
        ),
    ),
    _df_method(
        "fill_null",
        "dataframe_null_cleanup",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_FILLNA_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "null_fill_semantics",
            "dtype_coercion_policy",
            "projection_rewrite_semantics",
            "source_order_forward_fill_state",
            "method_limit_fill_contract",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Alias for fillna(...), preserving the same scoped COALESCE projection rewrite and "
            "no-fallback boundary."
        ),
    ),
    _df_method(
        "isna",
        "dataframe_null_mask",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_ISNA_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "null_mask_semantics",
            "three_valued_logic_policy",
            "projection_result_shape",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Schema-declared local-source isna lowers to ShardLoom IS NULL boolean projection "
            "rewrites over explicit or declared columns. Inferred-schema, aggregate, join, window, "
            "expression, and broad pandas result-shape semantics remain outside this scoped route "
            "and fail closed."
        ),
    ),
    _df_method(
        "isnull",
        "dataframe_null_mask",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_ISNA_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "null_mask_semantics",
            "three_valued_logic_policy",
            "projection_result_shape",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Alias for isna(...), preserving the same scoped IS NULL projection rewrite and "
            "no-fallback boundary."
        ),
    ),
    _df_method(
        "notna",
        "dataframe_null_mask",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_NOTNA_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "not_null_mask_semantics",
            "three_valued_logic_policy",
            "projection_result_shape",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Schema-declared local-source notna lowers to ShardLoom IS NOT NULL boolean projection "
            "rewrites over explicit or declared columns. Inferred-schema, aggregate, join, window, "
            "expression, and broad pandas result-shape semantics remain outside this scoped route "
            "and fail closed."
        ),
    ),
    _df_method(
        "notnull",
        "dataframe_null_mask",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_NOTNA_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "not_null_mask_semantics",
            "three_valued_logic_policy",
            "projection_result_shape",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Alias for notna(...), preserving the same scoped IS NOT NULL projection rewrite and "
            "no-fallback boundary."
        ),
    ),
    _df_method(
        "mask",
        "dataframe_conditional_rewrite",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_MASK_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "conditional_update_semantics",
            "native_vortex_expression_project_primitive",
            "typed_scalar_or_null_rewrite_payload",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped `mask(predicate, scalar-or-null, axis=0/index, inplace=False, level=None)` over "
            "schema-declared projection columns routes through the native/prepared Vortex "
            "expression-project primitive with explicit materialization evidence. Broad pandas "
            "alignment, column-axis, callable, non-null level, and nested mask "
            "semantics still fail closed with deterministic diagnostics."
        ),
    ),
    _df_method(
        "replace",
        "dataframe_conditional_rewrite",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_REPLACE_FUTURE_CONTRACT_BLOCKERS,
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "value_rewrite_semantics",
            "native_vortex_expression_project_primitive",
            "dtype_coercion_policy",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped full-cell scalar/null replacement for schema-declared projection columns routes "
            "through the native/prepared Vortex expression-project primitive with `inplace=False`, "
            "no method/limit policy, column-nested `{column: {old: new}}` scalar or null mappings, "
            "and scoped UTF-8 `regex=True` pattern replacement. Nested-value, method/limit, and "
            "broad DataFrame-wide mixed-dtype replacement variants still fail closed with "
            "deterministic diagnostics."
        ),
    ),
    _df_method(
        "apply",
        "dataframe_plan_transform",
        "lazy_plan_supported",
        future_contract_blocker_ids=_APPLY_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "explicit_shardloom_plan_transform_wrapper",
            "lazy_plan_return_type_contract",
            "terminal_route_preserves_execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped apply support admits only explicit sl.plan_transform(...) wrappers that return "
            "a ShardLoom LazyFrame during lazy plan construction. Arbitrary unwrapped Python "
            "callables, row/column UDF execution, axis semantics, side effects, and non-LazyFrame "
            "return values still fail closed or raise local validation errors; terminal execution "
            "remains on the shared native source route with no fallback."
        ),
    ),
    _df_method(
        "pipe",
        "dataframe_plan_transform",
        "lazy_plan_supported",
        future_contract_blocker_ids=_PIPE_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "explicit_shardloom_plan_transform_wrapper",
            "lazy_plan_return_type_contract",
            "terminal_route_preserves_execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped pipe support admits only explicit sl.plan_transform(...) wrappers that return "
            "a ShardLoom LazyFrame during lazy plan construction. Arbitrary unwrapped Python "
            "callables, data UDF execution, effectful row transforms, and non-LazyFrame return "
            "values still fail closed or raise local validation errors; terminal execution remains "
            "on the shared native source route with no fallback."
        ),
    ),
    _df_method(
        "transform",
        "dataframe_expression_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_TRANSFORM_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_expression_project_primitive",
            "numeric_scalar_assignment_contract",
            "typed_expression_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped transform support admits mapping-style in-place numeric scalar assignments "
            "such as transform({\"amount\": sl.col(\"amount\") + 5}) through the native/prepared "
            "Vortex expression-project primitive. Arbitrary Python callables, shape-changing "
            "transforms, row/cell UDFs, side effects, and DataFrame-library transform parity still "
            "fail closed with deterministic diagnostics."
        ),
    ),
    _df_method(
        "applymap",
        "dataframe_expression_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_APPLYMAP_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_expression_project_primitive",
            "numeric_scalar_assignment_contract",
            "typed_expression_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped applymap support admits only explicit sl.column_transform(...) wrappers that "
            "lower to native/prepared Vortex expression-project rewrites. Python cell callables, "
            "DataFrame-library elementwise parity, arbitrary UDFs, side effects, and non-declarative "
            "transforms still fail closed with deterministic diagnostics."
        ),
    ),
    _df_method(
        "map",
        "dataframe_expression_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_MAP_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_expression_project_primitive",
            "numeric_scalar_assignment_contract",
            "typed_expression_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped map support admits only explicit sl.column_transform(...) wrappers that lower "
            "to native/prepared Vortex expression-project rewrites. Python element callables, broad "
            "Series/DataFrame map parity, arbitrary UDFs, side effects, and non-declarative "
            "transforms still fail closed with deterministic diagnostics."
        ),
    ),
    _df_method(
        "map_rows",
        "dataframe_expression_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_MAP_ROWS_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_expression_project_primitive",
            "declarative_row_transform_contract",
            "numeric_scalar_assignment_contract",
            "typed_expression_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped map_rows support admits only explicit sl.row_transform(...) wrappers that "
            "lower declarative row-shaped column rewrites to the native/prepared Vortex "
            "expression-project primitive. Arbitrary Python row callables, row UDFs, sandboxed "
            "Python execution, side effects, and broad DataFrame map_rows parity still fail "
            "closed with deterministic diagnostics."
        ),
    ),
    _df_method(
        "eval",
        "dataframe_expression_runtime",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_EVAL_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_expression_project_primitive",
            "numeric_scalar_assignment_contract",
            "typed_expression_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped DataFrame eval support admits in-place numeric scalar assignment expressions "
            "such as eval(\"amount = amount + 5\") and multi-assignment forms like "
            "eval(\"amount = amount + 5; tax = tax * 2\") through the native/prepared Vortex "
            "expression-project primitive. Python/numexpr engines, arbitrary expression trees, "
            "new-column assignment, callables, side effects, and "
            "DataFrame-library eval parity still fail closed; no pandas, numexpr, or hidden "
            "expression engine is invoked."
        ),
    ),
    _df_method(
        "with_column",
        "expression",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_cast_or_projection_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Exact native Vortex cast/provider projection shapes only; broad expression trees remain blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "with_columns",
        "expression",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_cast_or_projection_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Alias over repeated admitted with_column shapes; broad expression trees remain blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "assign",
        "expression",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_cast_or_projection_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Alias over admitted with_column shapes; broad pandas-style assignment remains blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "join",
        "join",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_hash_join_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Exact native Vortex hash-join provider shapes only; broad join planning remains blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "group_by",
        "aggregation",
        "lazy_group_handle_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "grouping_sets",
        "aggregation",
        "lazy_group_handle_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "rollup",
        "aggregation",
        "lazy_group_handle_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "cube",
        "aggregation",
        "lazy_group_handle_supported",
        claim_boundary=_LAZY_DECLARATION_BOUNDARY,
    ),
    _df_method(
        "groupby",
        "aggregation",
        "lazy_group_handle_supported",
        claim_boundary="Alias for group_by(...). The grouped handle stays lazy until an admitted agg/aggregate/count action; reducer and grouping shapes outside the declared native surface return deterministic blockers.",
    ),
    _df_method(
        "agg",
        "aggregation",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_aggregate_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Shared native aggregate measures include count/sum/mean/min/max, exact distinct "
            "sum/avg, population/sample variance and standard deviation, covariance/correlation, "
            "exact median/quantiles, ordered first/last/arg_min/arg_max, and list/array_agg/string_agg. "
            "Aggregate FILTER and declared grouping sets/rollup/cube/GROUPING_ID are supported. "
            "Only declared SQL/DataFrame/typed shapes and admitted input types/resources are "
            "supported; arbitrary reducers and unsupported type combinations remain blocked. "
            "Compatibility sources use their declared shared native source adapters; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "aggregate",
        "aggregation",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_aggregate_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Alias over the declared shared native aggregate measures and grouping shapes; arbitrary reducers and unsupported type/resource combinations remain blocked. Compatibility sources use their declared shared native source adapters; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "sort",
        "ordering",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_top_n_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Exact native Vortex global top-N provider shapes only; broad ordering semantics remain blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "order_by",
        "ordering",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_top_n_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Alias over admitted top-N provider shapes only; broad ordering semantics remain blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "sort_by",
        "ordering",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_top_n_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Alias over admitted top-N provider shapes only; broad ordering semantics remain blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "sort_values",
        "ordering",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_top_n_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Pandas-style alias over admitted top-N provider shapes only; broad ordering semantics remain blocked. Local compatibility sources use the shared native source readers; "
            "non-admitted shapes return deterministic blockers without external fallback."
        ),
    ),
    _df_method(
        "distinct",
        "deduplication",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_distinct_primitive",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "No-argument row-level distinct is admitted for native/prepared Vortex primitive "
            "scalar, boolean, and UTF-8 row streams with optional filter/projection and source-order "
            "limit. The route explicitly reports row-key decode/materialization and never invokes "
            "external fallback. Nested/list/struct equality and broad SQL/DataFrame "
            "distinct semantics remain outside this explicit claim."
        ),
    ),
    _df_method(
        "drop_duplicates",
        "deduplication",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=(),
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_drop_duplicates_primitive",
            "explicit_row_key_retention_state",
            "typed_nested_row_key_state",
            "stable_nested_row_key_digest",
            "subset_keep_policy_contract",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "drop_duplicates(subset=..., keep='first'|'last'|False) lowers to the scoped "
            "native/prepared Vortex row-key retention primitive for declared/projection scalar, "
            "nullable scalar, scalar-list, and scalar-field struct columns. Hidden pandas index "
            "variants and broad DataFrame-library parity remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "unique",
        "deduplication",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=(),
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_distinct_primitive",
            "typed_nested_row_key_state",
            "stable_nested_row_key_digest",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "unique lowers to the scoped native/prepared Vortex row-level distinct primitive. "
            "Column-specific unique semantics remain outside this v1 claim unless expressed "
            "through admitted grouped/count-distinct routes."
        ),
    ),
    _df_method(
        "set_index",
        "dataframe_index_metadata",
        "global_runtime_supported",
        future_contract_blocker_ids=_SET_INDEX_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "explicit_index_state_metadata",
            "source_order_preservation",
            "encoded_row_data_preserved",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Scoped set_index(keys, drop=False) records explicit ShardLoom index metadata while "
            "preserving encoded row data and source order through native/prepared Vortex routes. "
            "Default/drop=True pandas semantics, materialized index values, multi-index output, "
            "and hidden row-label state remain deterministic blockers."
        ),
    ),
    _df_method(
        "reset_index",
        "dataframe_index_metadata",
        "global_runtime_supported",
        future_contract_blocker_ids=(),
        required_evidence=(
            "native_vortex_expression_project_primitive",
            "source_order_row_number_column",
            "explicit_index_state_metadata_drop",
            "source_order_preservation",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Scoped reset_index() over schema-declared local/prepared/native Vortex frames "
            "materializes a visible source-order uint64 row-number column through the native "
            "expression-project primitive. reset_index(drop=True) removes only explicit "
            "ShardLoom index metadata. Hidden pandas index labels, multi-index level handling, "
            "and external DataFrame-library parity remain outside this route and fail closed."
        ),
    ),
    _df_method(
        "sort_index",
        "dataframe_index_metadata",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_SORT_INDEX_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "no_explicit_index_state_contract",
            "explicit_index_state_metadata",
            "native_vortex_sort_primitive",
            "source_order_preservation",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Scoped sort_index(ascending=True) preserves source order when no explicit index state "
            "exists; scoped sort_index(ascending=True|False) over explicit "
            "set_index(keys, drop=False) metadata lowers to the native/prepared Vortex sort route "
            "because the index keys remain ordinary ShardLoom columns. Materialized index state, "
            "multi-index ordering, source-order descending without an explicit index, and hidden "
            "pandas-style row identity remain deterministic blockers."
        ),
    ),
    _df_method(
        "window",
        "window",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "scoped_window_projection_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Scoped window projection shapes append to the ShardLoom local workflow only when "
            "the expression is admitted and the source is admitted by the shared native source owner. "
            "Unsupported frame/order/expression shapes still return deterministic blockers "
            "without external fallback."
        ),
    ),
    _df_method(
        "schema_contract",
        "schema_quality",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "schema_validation_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "schema_contract is admitted for bounded local workflows after native source admission and "
            "schema report evidence. It is not a pandas/Polars profiler, external engine, "
            "object-store/table schema contract, or benchmark-backed schema-performance claim."
        ),
    ),
    _df_method(
        "schema",
        "schema_quality",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "schema is admitted for bounded local workflows after native source admission and schema "
            "report evidence. It is not object-store/table schema discovery, a pandas/Polars "
            "profiler, external engine, or benchmark-backed schema-performance claim."
        ),
    ),
    _df_method(
        "describe_schema",
        "schema_quality",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "describe_schema is admitted for bounded local workflows after native source admission and "
            "schema report evidence. It is not object-store/table schema discovery, a "
            "pandas/Polars profiler, external engine, or benchmark-backed schema-performance claim."
        ),
    ),
    _df_method(
        "validate_schema",
        "schema_quality",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "schema_validation_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "validate_schema is admitted for bounded local workflows after native source admission and "
            "schema report evidence. It is not object-store/table schema validation, a "
            "pandas/Polars profiler, external engine, or benchmark-backed schema-performance claim."
        ),
    ),
    _df_method(
        "data_quality_check",
        "schema_quality",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "data_quality_report_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "data_quality_check is admitted for bounded local workflows after native source admission, "
            "schema report evidence, and declared checks. It is not a pandas/Polars profiler, "
            "external engine, production data-quality service, or benchmark-backed claim."
        ),
    ),
    _df_method(
        "data_quality",
        "schema_quality",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "data_quality_report_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "data_quality is admitted for bounded local workflows after native source admission, schema "
            "report evidence, and declared checks. It is not a pandas/Polars profiler, external "
            "engine, production data-quality service, or benchmark-backed claim."
        ),
    ),
    _df_method(
        "data_quality_summary",
        "schema_quality",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "data_quality_report_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "data_quality_summary is admitted for bounded local workflows after native source admission "
            "and schema/data-quality report evidence. It is not a pandas/Polars profiler, "
            "external engine, production data-quality service, or benchmark-backed claim."
        ),
    ),
    _df_method(
        "collect",
        "materialization",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "vortex_local_primitive_runtime_or_provider_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped bounded collect is admitted when the shared native source owner validates "
            "the local source and the normalized "
            "operation shape maps to an admitted primitive/provider route. It is not broad "
            "decoded DataFrame materialization, object-store/table source, external engine, "
            "fallback, or performance claim."
        ),
    ),
    _df_method(
        "count",
        "aggregation",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "vortex_count_or_count_where_runtime",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        claim_boundary=(
            "Scoped count is admitted for local compatibility sources after native source admission "
            "and for native Vortex count/count-where primitive routes. No broad SQL/DataFrame "
            "runtime, decoded row materialization, object-store/table source, external engine, "
            "fallback, or production performance claim."
        ),
    ),
    _df_method(
        "write",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_derived_compatibility_export_contract",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "Scoped write() is admitted for native/prepared Vortex primitive row streams to "
            "JSON arrays/JSONL/CSV and exact provider-backed native Vortex result summaries to "
            "write_vortex/JSONL/CSV. Bounded flat projection, aggregate, and sort routes also "
            "admit Vortex, Parquet, Arrow IPC, Avro, and ORC under feature, type, and size limits. "
            "Unadmitted operators fail closed "
            "with deterministic blockers; direct decoded compatibility sinks remain internal "
            "smoke safeguards only."
        ),
    ),
    _df_method(
        "write_json",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_derived_json_export_contract",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "write_json is admitted only when a JSON array is derived from a native/prepared "
            "Vortex primitive row stream or ordinary SQL/generated scalar/grouped aggregate "
            "result rows with explicit decode/materialization "
            "evidence. It must not execute direct decoded local-source sink code as the public "
            "runtime middle."
        ),
    ),
    _df_method(
        "write_jsonl",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_derived_jsonl_export_contract",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "write_jsonl is admitted only when JSONL output is derived from a native/prepared "
            "Vortex primitive row stream, scalar/grouped aggregate result rows, or exact provider-backed native Vortex result summary "
            "with explicit decode/materialization evidence. It must not execute direct decoded "
            "local-source sink code as the public runtime middle."
        ),
    ),
    _df_method(
        "write_csv",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_derived_csv_export_contract",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "write_csv is admitted only when CSV output is derived from a native/prepared "
            "Vortex primitive row stream, scalar/grouped aggregate result rows, or exact provider-backed native Vortex result summary "
            "with explicit decode/materialization evidence. It must not execute direct decoded "
            "local-source sink code as the public runtime middle."
        ),
    ),
    _df_method(
        "fanout",
        "write",
        "production_admitted_local_workflow",
        future_contract_blocker_ids=_FANOUT_FUTURE_CONTRACT_BLOCKERS,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_derived_jsonl_csv_fanout_export_contract",
            "staged_multi_target_commit_contract",
            "partial_write_cleanup_evidence",
            "explicit_decode_materialization_boundary",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "fanout is admitted for JSONL/CSV outputs when every declared output is derived "
            "from the same native/prepared Vortex primitive row stream or exact provider-backed "
            "native Vortex result summary and local multi-target writes use staged commit with "
            "partial-write cleanup evidence. Unsupported fanout formats, non-local destinations, "
            "or effectful shapes fail closed; direct decoded compatibility fanout is not a public "
            "runtime middle."
        ),
    ),
    _df_method(
        "to_pandas",
        "materialization",
        "optional_dependency_container_supported",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "optional_dependency_policy",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "to_pandas is admitted for bounded local workflows after native source admission and a "
            "bounded ShardLoom materialization report. pandas is an optional container boundary "
            "only, not an execution engine; missing packages fail deterministically."
        ),
    ),
    _df_method(
        "to_arrow",
        "materialization",
        "optional_dependency_container_supported",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "optional_dependency_policy",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "to_arrow is admitted for bounded local workflows after native source admission and a "
            "bounded ShardLoom materialization report. PyArrow is an optional container boundary "
            "only, not an execution engine; missing packages fail deterministically."
        ),
    ),
    _df_method(
        "to_arrow_table",
        "materialization",
        "optional_dependency_container_supported",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "optional_dependency_policy",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "to_arrow_table is admitted for bounded local workflows after native source admission and a "
            "bounded ShardLoom materialization report. PyArrow is an optional container boundary "
            "only, not an execution engine; missing packages fail deterministically."
        ),
    ),
    _df_method(
        "to_arrow_ipc",
        "materialization",
        "optional_dependency_container_supported",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "optional_dependency_policy",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "to_arrow_ipc is admitted for bounded local workflows after native source admission and a "
            "bounded ShardLoom materialization report. PyArrow is an optional container/encoder "
            "boundary only, not an execution engine; missing packages fail deterministically."
        ),
    ),
    _df_method(
        "to_numpy",
        "materialization",
        "optional_dependency_container_supported",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "optional_dependency_policy",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "to_numpy is admitted for bounded local workflows after native source admission and a "
            "bounded ShardLoom materialization report. NumPy is an optional container boundary "
            "only, not an execution engine; missing packages fail deterministically."
        ),
    ),
    _df_method(
        "to_python_objects",
        "materialization",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "to_python_objects is admitted for bounded local workflows after native source admission and "
            "a bounded ShardLoom materialization report. This is decoded Python-row output, not "
            "external engine execution, object-store/table materialization, or a performance claim."
        ),
    ),
    _df_method(
        "preview",
        "materialization",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_collect_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "preview is a bounded collect convenience only when the resulting collect shape is "
            "admitted by the shared native route. Bare select-star or broad decoded preview "
            "shapes remain deterministic blockers until native materialization evidence exists."
        ),
    ),
    _df_method(
        "head",
        "materialization",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_collect_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "head is a bounded collect convenience only when the resulting collect shape is "
            "admitted by the shared native route. Bare select-star or broad decoded preview "
            "shapes remain deterministic blockers until native materialization evidence exists."
        ),
    ),
    _df_method(
        "take",
        "materialization",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_collect_route",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "take collects the requested bounded rows through the shared native workflow, "
            "with explicit result-schema and materialization evidence. Unsupported declarations "
            "remain deterministic blockers."
        ),
    ),
    _df_method(
        "display",
        "materialization",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "notebook_display_contract",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        claim_boundary=(
            "display is admitted as a bounded local preview after native source admission and a "
            "ShardLoom materialization report. It is notebook presentation only, not an external "
            "execution engine, object-store/table materialization, or a performance claim."
        ),
    ),
    _df_method(
        "write_vortex",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_unified_plan",
            "native_vortex_result_sink",
            "output_native_io_certificate",
            "native_vortex_result_export_all_targets_committed",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "Native Vortex output persists the shared engine's admitted result. Inputs normalize "
            "through Vortex before computation; unsupported result types fail explicitly. A "
            "successful commit does not imply independent output readback verification."
        ),
    ),
    _df_method(
        "write_parquet",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "parquet_local_sink_contract",
            "output_replay_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "write_parquet is admitted for local workflows after native source admission and "
            "Parquet sink replay evidence. Parquet is a compatibility output, not a fallback "
            "engine or a full native Vortex-layout preservation claim."
        ),
    ),
    _df_method(
        "write_arrow_ipc",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "arrow_ipc_local_sink_contract",
            "output_replay_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "write_arrow_ipc is admitted for local workflows after native source admission and "
            "Arrow IPC sink replay evidence. Arrow IPC is a compatibility output/container "
            "boundary, not fallback execution or a full native Vortex-layout preservation claim."
        ),
    ),
    _df_method(
        "write_avro",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "avro_local_sink_contract",
            "output_replay_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "write_avro is admitted for local workflows after native source admission and Avro "
            "sink replay evidence. Avro is a compatibility output, not fallback execution or a "
            "full native Vortex-layout preservation claim."
        ),
    ),
    _df_method(
        "write_orc",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "orc_local_sink_contract",
            "output_replay_certificate",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "write_orc is admitted for local workflows after native source admission and ORC "
            "sink replay evidence. ORC is a compatibility output, not fallback execution or a "
            "full native Vortex-layout preservation claim."
        ),
    ),
    _df_method(
        "quarantine",
        "write",
        "production_admitted_local_workflow",
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_quarantine_classification",
            "local_quarantine_sink_replay_evidence",
            "quarantine_policy",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        claim_boundary=(
            "Quarantine classifies a completed bounded sample once. Supported local writes use "
            "those selected rows and preserve sink errors. Object-store and table remediation "
            "are outside this capability."
        ),
    ),
    _df_method(
        "from_pandas",
        "input_boundary",
        "materialized_input_boundary_supported",
        required_evidence=(
            "materialized_input_boundary",
            "generated_source_user_rows",
            "input_fidelity_boundary",
            "no_fallback_evidence",
        ),
        materialization_required=True,
        claim_boundary=_MATERIALIZATION_BOUNDARY,
    ),
    _df_method(
        "from_arrow_table",
        "input_boundary",
        "materialized_input_boundary_supported",
        required_evidence=(
            "materialized_input_boundary",
            "generated_source_user_rows",
            "arrow_interop_boundary",
            "input_fidelity_boundary",
            "no_fallback_evidence",
        ),
        materialization_required=True,
        claim_boundary=_MATERIALIZATION_BOUNDARY,
    ),
    _df_method(
        "from_vortex_ipc",
        "input_boundary",
        "optional_dependency_input_boundary_supported",
        data_read=True,
        required_evidence=(
            "receiving_resource_admission",
            # Retained evidence identifier; the provider version comes from the build.
            "vortex_ipc_0_85_schema_registry_validation",
            "native_transfer_receipt",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Native binding intake of complete dtype and array messages for the pinned "
            "Vortex provider, bounded together to 64 MiB. Supported encoded buffers are copied "
            "under receiving ownership; wire statistics are discarded. Later queries reuse "
            "the source. This does not admit arbitrary Python Vortex objects, private "
            "capsules, unknown encodings, other protocol versions or subprocess intake."
        ),
    ),
    _df_method(
        "from_arrow_ipc",
        "input_boundary",
        "optional_dependency_input_boundary_supported",
        required_evidence=(
            "materialized_input_boundary",
            "generated_source_user_rows",
            "arrow_interop_boundary",
            "optional_dependency_policy",
            "input_fidelity_boundary",
            "no_fallback_evidence",
        ),
        materialization_required=True,
        claim_boundary=_MATERIALIZATION_BOUNDARY,
    ),
    _df_method(
        "sql",
        "sql_frontend",
        "production_admitted_local_workflow",
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "sql_frontend_normalization",
            "vortex_prepared_state_or_native_vortex_input",
            "native_vortex_primitive_or_provider_route",
            "generated_source_certificate_for_source_free_sql",
            "execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped ctx.sql local-source collect routes normalize local inputs through Vortex before "
            "execution, and source-free generated-output SQL keeps its separate generated-source "
            "contract. Broad parse/bind/plan/execute SQL, catalogs, object-store/table SQL, "
            "compatibility writes, external engines, fallback, and performance claims remain blocked."
        ),
    ),
    _df_method(
        "profile",
        "observability",
        "production_admitted_local_workflow",
        required_evidence=(
            "native_vortex_metadata_profile_route",
            "vortex_metadata_summary",
            "vortex_prepared_state_or_native_vortex_input",
            "metadata_summary_plan_only",
            "no_fallback_evidence",
        ),
        runtime_execution=True,
        data_read=False,
        materialization_required=False,
        claim_boundary=(
            "profile is admitted as a metadata-first native/prepared Vortex profile route for "
            "base-source schema/statistics summaries with optional projection/limit metadata. "
            "Filtered/transformed row profiling, resource tracing, decoded materialization, "
            "production observability, and performance claims remain outside this route."
        ),
    ),
)
