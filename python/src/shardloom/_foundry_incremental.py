# SPDX-License-Identifier: Apache-2.0
"""Translate a declared transaction range into one native state transition."""

from __future__ import annotations

from contextlib import ExitStack
from functools import partial
from pathlib import Path
import time
from typing import Any

from . import __version__ as shardloom_version
from ._foundry_inputs import bind as bind_view
from ._foundry_resources import JobResources
from ._foundry_outputs import _validate_result, publish
from ._incremental_aggregate import group_checks, project_groups, reduce_groups
from .context import context
from .foundry import (
    REPORT_SCHEMA_VERSION,
    _EXACT_SAFE_INT_LIMIT,
    FoundryBoundaryError,
    FoundryInputSpec,
    FoundryOutputSpec,
    FoundryResourceProfile,
    FoundryTransformReport,
    IncrementalAggregateSpec,
    IncrementalCheckpointStore,
    _create_scratch_root,
    _resource_identity,
)


def _contracts(
    current: FoundryInputSpec, added: FoundryInputSpec | None, output: FoundryOutputSpec,
    spec: IncrementalAggregateSpec, tx: str, previous: str | None, replacement: bool,
) -> tuple[dict[str, Any], dict[str, Any]]:
    if type(replacement) is not bool:
        raise FoundryBoundaryError("SL_INCREMENTAL_INVALID_MODE", "is_snapshot_replacement must be a boolean")
    if (not isinstance(tx, str) or not tx.strip()
            or previous is not None and (not isinstance(previous, str) or not previous.strip() or previous == tx)):
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_INVALID_TRANSACTION", "supply distinct, nonempty transaction identifiers"
        )
    if current.read_mode != "current" or added is not None and added.read_mode != "added":
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_INVALID_MODE", "current_input requires 'current' and added_input requires 'added'"
        )
    if output.write_mode == "append" or not callable(getattr(output.handle, "commit", None)):
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_INVALID_OUTPUT",
            "a maintained complete snapshot requires a replace transaction with explicit commit acknowledgement",
        )
    views = []
    for source in (current, added):
        if source is None:
            continue
        metadata = _resource_identity(source)
        if (source.resource_kind != current.resource_kind or metadata["rid"] != spec.source_rid
                or metadata["branch"] != spec.branch or metadata["transaction_rid"] != tx):
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_SOURCE_MISMATCH", "both input views must identify the same source, branch and end transaction"
            )
        if source is added and not replacement and metadata["start_transaction_rid"] not in (None, previous):
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_SOURCE_MISMATCH", "the added view starts at a different transaction"
            )
        declaration = None
        if source.schema is not None:
            from ._input_schema import normalize_schema, wire_schema

            # Use the same canonical type declaration as the native reader.
            # Store a digest so a retry never depends on repr() or a live object.
            from ._foundry_checkpoint import _checksum

            declaration = _checksum({"fields": wire_schema(normalize_schema(source.schema))})
        views.append({
            **metadata, "read_mode": source.read_mode, "read_strategy": source.read_strategy,
            "input_format": source.input_format, "schema_sha256": declaration,
        })
    snapshots = [view["snapshot_id"] for view in views]
    if len(snapshots) == 2 and None not in snapshots and snapshots[0] != snapshots[1]:
        raise FoundryBoundaryError("SL_INCREMENTAL_SOURCE_MISMATCH", "input snapshots differ")
    dest = _resource_identity(output)
    if not dest["rid"] or not dest["branch"]:
        raise FoundryBoundaryError("SL_INCREMENTAL_INVALID_OUTPUT", "identify the output dataset and branch")
    identity = {
        "source": [current.resource_kind, spec.source_rid, spec.branch],
        "target": [output.resource_kind, dest["rid"], dest["branch"], output.output_format, output.target_filename],
        "operator": {
            "version": spec.operator_version, "group_by": list(spec.group_by),
            "count": spec.count_column, "sum": [[c, spec.output_sum_name(c)] for c in spec.sum_columns],
            "operation": spec.delta_op_column,
        },
    }
    delivery = {
        "transaction": tx, "previous": previous, "replacement": replacement, "views": views,
    }
    return identity, delivery


def _action(
    prior: dict[str, Any] | None, identity: dict[str, Any], delivery: dict[str, Any], on_gap: str,
) -> str:
    if prior is None:
        return "initial_snapshot"
    old = prior["identity"]
    if old["source"] != identity["source"] or old["target"] != identity["target"]:
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_CHECKPOINT_MISMATCH", "a checkpoint belongs to one source and destination branch"
        )
    if prior["last_transaction_rid"] == delivery["transaction"]:
        if identity != old or delivery != prior["delivery"]:
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_REPLAY_MISMATCH", "transaction already committed with a different contract or range"
            )
        return "duplicate_skipped_idempotent"
    if delivery["replacement"]:
        return "snapshot_replacement_recomputed"
    if delivery["previous"] is None:
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_MISSING_PREVIOUS_TX", "supply previous_transaction_rid or declare snapshot replacement"
        )
    if prior["last_transaction_rid"] != delivery["previous"]:
        if on_gap == "fail":
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_SEQUENCE_GAP", "cannot apply a delta across a transaction gap"
            )
        return "gap_fallback_full_recompute"
    if (old["operator"] != identity["operator"]
            or prior["delivery"]["views"][0]["schema_sha256"] != delivery["views"][0]["schema_sha256"]):
        return "schema_change_full_recompute"
    if len(delivery["views"]) == 1:
        return "snapshot_refresh_recomputed"
    if identity["operator"]["operation"] is not None:
        return "incremental_retraction_and_append"
    return "incremental_append"


def _types(frame: Any, spec: IncrementalAggregateSpec, *, delta: bool) -> list[str]:
    # The ordinary public metadata action uses the same source inventory as
    # collection. No limit(0) query or Arrow export is needed for type checking.
    fields = frame.schema(check=True)
    schema = dict(fields)
    if len(schema) != len(fields):
        raise FoundryBoundaryError("SL_INCREMENTAL_INVALID_SCHEMA", "ambiguous incremental columns")

    def column(name: str) -> Any:
        if name not in schema:
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_INVALID_SCHEMA", f"missing or ambiguous incremental column {name!r}"
            )
        return schema[name].label

    result = [column(key) for key in spec.group_by]
    for name in spec.sum_columns:
        dtype = column(name)
        if dtype not in {"int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64"}:
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_UNSUPPORTED_TYPE", f"exact sum requires an integer column, got {name!r} of type {dtype}"
            )
        result.append(dtype)
    if delta and spec.delta_op_column is not None:
        dtype = column(spec.delta_op_column)
        if dtype != "utf8":
            raise FoundryBoundaryError("SL_INCREMENTAL_UNSUPPORTED_TYPE", "delta operation must be a string")
    return result


def _validate_state(ctx: Any, frame: Any, spec: IncrementalAggregateSpec, job: JobResources) -> int:
    result = group_checks(ctx, frame, len(spec.sum_columns), _EXACT_SAFE_INT_LIMIT).collect(
        check=True, spill=job.spill,
    )
    _validate_result(result, file=None)
    job.verify(result)
    summary, = job.export(result).to_pylist()
    if summary["invalid_op"]:
        raise FoundryBoundaryError("SL_INCREMENTAL_INVALID_OPERATION", "expected 'insert' or 'delete' on every changed row")
    if summary["inconsistent"]:
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_NEGATIVE_RETRACT", "a retraction contradicts retained counts or exact sums"
        )
    if summary["too_large"]:
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_PRECISION_BOUND", "maintained integer sum exceeded the exact 2^53 contract"
        )
    return summary["groups_kept"]


def _compute_state(
    ctx: Any, store: IncrementalCheckpointStore, prior: dict[str, Any] | None, scratch: Path,
    identity: dict[str, Any], delivery: dict[str, Any], action: str,
    current: FoundryInputSpec, added: FoundryInputSpec | None, spec: IncrementalAggregateSpec,
    path: Path, job: JobResources,
) -> tuple[Any, dict[str, Any], tuple[dict[str, Any], ...], int]:
    delta = action in {"incremental_append", "incremental_retraction_and_append"}

    def bind(use_delta: bool):
        selected = added if use_delta else current
        assert selected is not None
        return bind_view(
            ctx, selected, scratch, job, expected=delivery["views"][int(use_delta)],
            mismatch_code="SL_INCREMENTAL_SOURCE_MISMATCH",
        )

    # Bind the confirmed Vortex parent before asking a host for the next
    # view. A callback must not silently switch the state being reduced.
    previous = None
    if delta and prior is not None:
        previous = ctx.read_vortex(store._payload(prior))
        job.retain_files(previous)
    bound = bind(delta)
    inputs = [bound.metadata_dict()]
    types = _types(bound.frame, spec, delta=delta)
    if delta and prior is not None and prior["column_types"] != types:
        # Never cast a new group key domain into the previous state. A complete
        # current view is the only authority after a schema change.
        action = "schema_change_full_recompute"
        previous = None
        bound = bind(False)
        inputs.append(bound.metadata_dict())
        types = _types(bound.frame, spec, delta=False)
    started = time.monotonic_ns()
    job.verify_files()
    change = reduce_groups(
        ctx, bound.frame, previous, group_by=spec.group_by, sum_columns=spec.sum_columns,
        operation=spec.delta_op_column if previous is not None else None,
    )
    written = change.write(path, output_format="vortex", check=True, spill=job.spill)
    _validate_result(written, file=path)
    job.verify(written)
    state = ctx.read_vortex(path)
    groups = _validate_state(ctx, state, spec, job)
    record = {
        "last_transaction_rid": delivery["transaction"], "identity": identity,
        "delivery": delivery, "column_types": types, "group_count": groups, "action": action,
    }
    return state, record, tuple(inputs), started


def run(
    *, current: FoundryInputSpec, added: FoundryInputSpec | None, output: FoundryOutputSpec,
    spec: IncrementalAggregateSpec, store: IncrementalCheckpointStore, resources: FoundryResourceProfile,
    tx: str, previous: str | None, replacement: bool, transport: str, route: str, host: str,
    binary: Any, repo_root: Any, check: bool,
) -> FoundryTransformReport:
    if transport != "native":
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_INVALID_TRANSPORT", "incremental state requires the installed native transport"
        )
    start = time.monotonic_ns()
    common = dict(
        schema_version=REPORT_SCHEMA_VERSION, shardloom_version=shardloom_version, transport=transport,
        route=route, execution_host=host, query_engine="shardloom_native", resource_allocation=resources.as_dict(),
    )
    info = {
        "current_transaction_rid": tx, "previous_transaction_rid": previous,
        "is_snapshot_replacement": replacement, "operator_version": spec.operator_version,
        "state_format": "vortex", "engine_mode": "batch",
    }
    with store._exclusive():
        identity, delivery = _contracts(current, added, output, spec, tx, previous, replacement)

        prior = store._read(store.path)
        pending = store._outstanding(prior)
        if pending is not None and (pending["identity"] != identity or pending["delivery"] != delivery):
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_PENDING_DELIVERY",
                "finish the outstanding complete replacement before accepting another transaction",
            )
        action = _action(prior, identity, delivery, spec.on_gap)
        if action == "duplicate_skipped_idempotent":
            return FoundryTransformReport(
                **common, inputs=(), scratch_cleaned=True,
                output={
                    "resource_kind": output.resource_kind, "output_format": output.output_format,
                    "write_mode": output.write_mode, "commit_status": "skipped_duplicate_idempotent",
                    "general_foundry_tabular_support": output.output_format != "vortex",
                },
                timings_nanos={
                    "io_and_conversion_nanos": time.monotonic_ns() - start, "action_nanos": 0,
                    "engine_nanos": 0, "publication_nanos": 0, "total_job_nanos": time.monotonic_ns() - start,
                },
                incremental=dict(info, action=action, checkpoint_transaction_rid=tx),
            )

        scratch, cleanup = _create_scratch_root(resources)
        try:
            job = JobResources(resources, scratch)

            def verify_views() -> None:
                job.verify_files()
                if _contracts(current, added, output, spec, tx, previous, replacement) != (identity, delivery):
                    raise FoundryBoundaryError(
                        "SL_INCREMENTAL_SOURCE_MISMATCH", "input or destination changed during maintenance"
                    )

            with ExitStack() as owners, context(
                transport=transport, binary=binary, repo_root=repo_root, resources=resources.execution_resources,
            ) as ctx:
                before_commit = None
                if pending is None:
                    path = owners.enter_context(store._candidate())
                    state, pending, inputs, action_start = _compute_state(
                        ctx, store, prior, scratch, identity, delivery, action, current, added, spec, path, job,
                    )
                    # A rejected view must never be replayable. Make the
                    # candidate durable after the final check and before
                    # the first call that can commit the host transaction.
                    before_commit = partial(store._stage, path, pending, prior)
                    action = pending["action"]
                else:
                    # The host may have committed before a crash. Re-send the
                    # exact complete snapshot, never apply the delta twice.
                    inputs = ()
                    action = "pending_snapshot_replayed"
                    action_start = time.monotonic_ns()
                    state = ctx.read_vortex(store._payload(pending))
                # Keep the exact published groups bound across callbacks,
                # including a replay that has no live input view.
                state_generation = job.retain_files(state)
                snapshot = project_groups(
                    ctx, state, group_by=spec.group_by, count_name=spec.count_column,
                    sum_names=tuple(spec.output_sum_name(c) for c in spec.sum_columns),
                )
                reduction_ns = time.monotonic_ns() - action_start
                published = publish(
                    snapshot, output, scratch, check, pending["group_count"], job=job,
                    verify_views=verify_views, before_commit=before_commit,
                )
                if published.commit_status != "committed":
                    raise FoundryBoundaryError(
                        "SL_INCREMENTAL_UNCONFIRMED_OUTPUT", "host did not confirm the complete snapshot"
                    )
                # A successful commit may advance the host's own transaction.
                # Only our private checkpoint must still be unchanged.
                job.verify_generation(state_generation)
            store._confirm(prior, pending)
        finally:
            cleanup()

    return FoundryTransformReport(
        **dict(common, resource_allocation=job.as_dict()), inputs=inputs, output=published.as_dict(), scratch_cleaned=not scratch.exists(),
        timings_nanos={
            "io_and_conversion_nanos": action_start - start,
            "action_nanos": reduction_ns + published.action_nanos,
            "engine_nanos": None,  # The native file writer has no separate execution clock.
            "publication_nanos": published.publication_nanos,
            "total_job_nanos": time.monotonic_ns() - start,
        },
        incremental=dict(info, action=action, maintained_group_count=pending["group_count"]),
    )
