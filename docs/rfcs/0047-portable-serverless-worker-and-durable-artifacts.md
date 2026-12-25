<!-- SPDX-License-Identifier: Apache-2.0 -->

# RFC 0047: Portable serverless native worker and durable artifacts

## Status

Proposed and locally verified for Deliveries 1 and 2 alongside local policy/projection
foundations for Deliveries 4 and 5 (November 22, 2026) under the
[portable serverless execution queue](../architecture/native-serverless-execution-2026-11-08.md) and
the [phased execution plan](../architecture/phased-execution-plan.md#current-execution). Covers the
headless Rust worker entrypoint, deterministic job/manifest/evidence schemas, durable prepared
source validation (including canonicalized selective-column `projected_columns` preparation),
cost-aware routing policy (`PrepareIfReuseJustifies` plus frozen 5-cohort local execution parity),
isolated attempt cleanup, atomic host commit fencing, and retained-owner protection. Live managed
host deployment, real billed host usage telemetry, and remote cloud object-store selective range
access (`live_host_verified=false`, `billed_usage_available=false`) remain explicitly deferred
pending actual host access; no HTTP listener, fallback engine, or competitive gate closes here.

## Summary and context

The November 8 [portable serverless queue addition](../architecture/native-serverless-execution-2026-11-08.md)
structures serverless execution around five ordered deliveries so compute instances can stay
short-lived while validated native data, manifests, and committed outputs survive worker loss.
Following the non-retention of RFC 0046 (`Resonance`) and local retention of RFC 0045 (`Chrysalis`),
Deliveries 1 and 2 freeze the smallest missing local wire, identity, publication, and fencing
contracts over existing resident native owners:

1. **Delivery 1 — Native worker (`portable_worker`)**: Headless Rust execution boundary
   (`PortableWorker::execute`) taking a bounded `PortableWorkerJob` (`shardloom.portable_worker_job.v1`),
   enforcing declared memory, parallelism, float policy, recursion limit, optional spill quota, and
   explicit deadline cancellation, executing via shared `NativeRelationDeclaration::prepare_admitted` +
   `PreparedNativeOperation::write_fields`, and returning complete outputs (`inline_payload_bytes`
   below the caller cutoff or a durable committed manifest handle) with stage-separated monotonic
   timings and `fallback_attempted=false` / `external_engine_invoked=false`.
2. **Delivery 2 — Durable preparation & atomic publication (`portable_worker_store`)**: Content- and
   policy-addressed `DurableArtifactStore` maintaining isolated per-attempt scratch workspaces
   (`attempts/<request_id>/<attempt_id>/`), self-validating prepared Vortex artifacts
   (`prepared/<artifact_id>/` matching `shardloom.durable_prepared_source.v2`), atomic first-writer
   host commit manifests (`committed/<request_id>/` matching `shardloom.durable_result_manifest.v2`),
   and retained-owner `.lease` protection preventing reclamation while downstream readers still hold
   an owner handle.

## Vortex-first provider review

The worker uses **`use_vortex_native_provider`** for native file reads, columnar
normalization, SQL relational execution, spillable intermediate buffers and artifact
publication. The [workspace pins](../../Cargo.toml) determine its Vortex and
Arrow/Parquet versions. It uses **`wrap_vortex_concept`** for job admission,
content and policy identity hashing, atomic directory publication, attempt
workspace guards and retained-owner lease files.

| Existing owner / provider | Role in RFC 0047 | Explicit boundary added |
| --- | --- | --- |
| `ResidentVortexSession` & `LiveMemoryPool` | Enforces memory cap, CPU lanes, `FloatPolicy`, `RecursionLimit`, and session optional-memory reclamation. | Fresh per-worker session dropped before completion; worker asserts zero residual leaked reservations. |
| `NativeRelationDeclaration::prepare_admitted` & `PreparedNativeOperation::write_fields` | Shared SQL binder and native operator/writer pipeline across Vortex, Parquet, Arrow IPC, JSON, JSONL, and CSV. | Job validation, secret rejection, live source SHA-256 verification before and after execution, and deadline cancellation token. |
| Local `DurableArtifactStore` filesystem boundary | Persists `.vortex` prepared sources and committed output files outside worker process memory. | Strict `[A-Za-z0-9._-]` ID validation (no path traversal), locked, staged directory rename and owner `.lease` pinning. |

No new external crate dependency, external query engine fallback (`Spark`, `DataFusion`, `DuckDB`,
`Polars`, `Velox`), Flight fragment transport, or network listener (`shardloom-core/src/remote_api.rs`
unchanged) is introduced.

## Local worker integration contract

The portable worker admits one parsed native declaration before inspecting any input.
Every file leaf must resolve to an explicit job input, and every job input must be used.
A quoted source matches an exact logical name or staged path. An identifier follows
the SQL binder's lexical scope. A CTE shadowing a file name cannot open that file.
Each binding authorizes one regular file. A collection needs its own membership
contract. The worker charges SQL and binding metadata
to the ordinary session before opening inputs or creating scratch. Aliases share
a file fingerprint within one verification pass, with separate expected generation
checks. Conflicting schema or format declarations fail before preparation.
Within an attempt, bindings with the same complete preparation identity share
one verified Vortex file and one owner lease. Each binding still has to satisfy
its own column demand. Other attempts acquire independent leases. The worker
checks staged inputs again before publication, including separately staged copies.

A typed native scan prepares the chosen columns. Direct and prepared files then
enter the same declaration and physical planner. Preparation preserves the original
input's aggregate field names. A partial preparation needs complete field demand
from the shared projection walk. Whole-row expressions, unresolved branches and
unproved subqueries require full preparation. A join may require the union of its
input names. Readers may still use partial hints after checking bound demand.

The local store assumes a host-controlled directory and cooperating workers on a
filesystem with advisory locking and atomic publication. A stable set of up to 256 locks per
namespace orders owner acquisition, publication and reclamation. Readers hold
independent owner leases through consumption. The operating system releases
locks on process exit. A later owner can remove an abandoned marker only after
locking it. An expired attempt lease permits cleanup of that attempt's scratch.
Preparation keys include a digest of the supplied input schema. A result belongs
to one request and one digest of its statement, bound sources, semantics, output
format and authorization scope. Neither an attempt ID nor a routing choice defines
a different query. Before returning a winning result, validate its identity, exact
location, row count, schema digest, byte length and payload digest. A late or
repeated attempt must leave it intact.

Publish the data, capped manifest and binary checksum together with one directory
rename under the entry lock. Synchronize files and directories before reporting
success. The manifest uses the existing 1 MiB commit metadata limit. Verify
`manifest.sha256` before decoding `manifest.json`. This detects storage damage
inside the host's trusted namespace. Host authorization and isolation are still
required. An entry with missing or invalid metadata cannot be reused or reclaimed
by the worker. The old v1 durable manifests require independent host retirement.
The input job stays at v1.

Exercise direct, cold and reused inputs, repeated and shadowed source names,
undeclared files, schema changes, whole-row projections, corrupted data, same-ID
retries, competing attempts, cancellation, memory denial and owner release on
both success and error. Managed host and remote range-read acceptance remain open.

## Contract schemas and invariants

1. **`shardloom.portable_worker_job.v1` (`PortableWorkerJob`)**:
   - Binds safe identifiers `request_id`, `attempt_id`, `authorization_scope_id` (no secrets;
     secret-like markers in identifiers or scope names fail deterministically).
   - Declares input bindings (`reference`, local regular-file `path`, normalized `format`, optional
     text `schema`, optional `expected_sha256` and `expected_size_bytes`), explicit `ExecutionResources`
     + optional `ExecutionResourceLimits`, `deadline_ms`, `spill_buffer_bytes`, routing policy
     (`DirectOnly`, `ReuseIfCompatible`, `PrepareAndReuse`, `PrepareIfReuseJustifies`,
     `RequirePrepared`), output format, and
     `inline_max_bytes`.
   - Sets `allow_cross_request_result_reuse: false` (`true` fails deterministically in v1 per
     [v1-source-prepared-state-scope.md](../architecture/v1-source-prepared-state-scope.md)).
2. **`shardloom.durable_prepared_source.v2` (`DurablePreparedSourceManifest`)**:
   - Deterministic `artifact_id` = SHA-256 of canonical JSON binding `source_sha256`,
     `source_size_bytes`, normalized `source_format`, `source_schema_sha256` for supplied text schemas,
     canonical `projected_columns`, `float_policy`, `recursion_limit`,
     `runtime_version`, `provider_vortex_version`, `provider_arrow_version`
     and `authorization_scope_id`.
   - Use the exact Vortex manifest requirement including its leading `=` and
     the dotted Arrow array version from the same native build. Check both
     on prepared artifacts and committed results even when the checksums match.
   - Reopening validates every identity field, file existence, exact byte length, and exact file
     SHA-256; stale, corrupted, incompatible-version, or wrong-scope artifacts fail deterministically.
3. **`shardloom.durable_result_manifest.v2` (`DurableResultManifest`)**:
   - `committed/<request_id>/manifest.json` records the winning attempt, `request_sha256`,
     `result_schema_sha256` over the writer's `vortex.dtype.serde.v1` JSON, and the output
     location, rows, bytes and SHA-256. Store the original winning bytes unchanged.
   - A retry executes its ordinary plan. Only a matching request, row count and schema can
     receive `CommitOutcome::FencedAlreadyCommitted` after checking the winner's payload.
     A caller receives inline bytes only within the requested cutoff and available memory.
     Otherwise the same committed manifest identifies the result.
4. **Retained-owner protection (`DurableArtifactLease`)**:
   - `reclaim_prepared` and `reclaim_committed` refuse deletion (`ProtectedByRetainedOwners`) while
     any owner `.lease` remains active, allowing reclamation once all retained leases drop.
5. **`shardloom.portable_worker_evidence.v2` (`PortableWorkerReport`)**:
   - Emits distinct non-overlapping monotonic nanosecond stage fields (`worker_startup_nanos`,
     `input_validation_nanos`, `preparation_or_artifact_open_nanos`, `binding_planning_nanos`,
     `engine_execution_nanos`, `output_publication_nanos`) alongside enclosing
     `complete_request_nanos`, plus `fallback_attempted: false`, `external_engine_invoked: false`,
     and `claim_gate_status: "not_claim_grade"`.

## Local Delivery 4 & 5 foundations and remaining live-host scope

- **Local Delivery 4 additions**: `WorkerRoutingPolicy::PrepareIfReuseJustifies { expected_reuse_count, max_source_bytes }` records explicit `direct_source_policy_declined_prep` decisions when declared reuse or byte thresholds do not justify preparation, and `PortableWorkerReport` exposes `live_host_verified: false`, `billed_usage_available: false`, and `routing_uncertainty_note`.
- **Local Delivery 5 additions**: `WorkerInputSpec::prepare_columns` and `DurablePreparedSourceIdentity::projected_columns` hash canonicalized column projections into the durable artifact key so narrow `.vortex` preparations stay isolated from wider queries.
- **Still deferred pending live host access**:
  - **Delivery 3**: Selecting and deploying to one real managed serverless host (`Foundry` batch transforms remain package/transform-first; Compute Modules remain optional without preference).
  - **Delivery 4 (live host)**: Cold/warm/scale-to-zero routing policy comparisons and host billing attribution on a live deployment.
  - **Delivery 5 (remote storage)**: Live remote selective range reader and partition/column preparation over object storage or Foundry datasets beyond host-staged local files.
