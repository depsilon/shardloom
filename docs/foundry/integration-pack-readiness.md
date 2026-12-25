<!-- SPDX-License-Identifier: Apache-2.0 -->

# Foundry Integration Pack Readiness

Status: Priority 9 local proof and report-schema posture. This document does not invoke Foundry,
publish packages, create tags, add secrets, or authorize Foundry compute as ShardLoom execution.

The October 25 [implementation handoff](../architecture/native-foundry-integration-2026-10-25.md)
queues a real installed-package transform, scalable dataset adapter and
incremental/managed-Iceberg support after everyday analytics and before AI
workflows. Current local proof remains unchanged until those platform checks
pass. Foundry may host the same ShardLoom engine without becoming its query
execution provider.

The November 8 [serverless queue addition](../architecture/native-serverless-execution-2026-11-08.md)
preserves native packages in ordinary single-node transforms as the primary
Foundry route. BYOC and externally hosted native workers are separate options;
Compute Modules are an optional serving adapter, neither the sole path nor
the preferred host. Certification is specific to the selected workload and
route: transform acceptance does not depend on Compute Module support. This
sequencing clarification adds no platform proof and changes none of the local
readiness or blocked deployment statuses below.

## Scope

Foundry is an optional integration pack. It must make ShardLoom easier to install, import, run,
certify, and inspect inside a Foundry Python code repository without turning Foundry Spark,
Snowflake, Databricks, BigQuery, virtual tables, or external compute into ShardLoom-native
execution.

## Maturity Ladder

| Level | Meaning |
| --- | --- |
| F0 | declared only |
| F1 | docs and package posture |
| F2 | local Foundry-style transform fixture |
| F3 | CLI/import smoke proof |
| F4 | staged dataset path proof |
| F5 | certificate/metrics output proof |
| F6 | Data Health/Data Expectations bridge proof |
| F7 | governed source/sink transaction proof |
| F8 | benchmark/report boundary proof |
| F9 | release artifact install proof |
| F10 | workload-certified Foundry deployment |

Current state is F5 local proof plus local Foundry-style result/evidence dataset output. F10 remains
future.

## Required Report Schemas

Priority 9 report schemas:

- `FoundryExecutionContext`
- `FoundryDatasetTransactionReport`
- `FoundryBranchContextReport`
- `FoundryPreviewModeReport`
- `FoundryReleaseReadinessReport`
- `FoundryDatasetSource`
- `FoundryDatasetSink`
- `FoundryCertificateOutput`
- `FoundryIncrementalRunReport`
- `FoundryDataHealthBridge`
- `FoundryLineageFacet`
- `FoundryScheduleBuildReport`
- `FoundryDataConnectionBoundaryReport`
- `FoundryGovernanceBoundaryReport`
- `FoundryS3DatasetAdapter`
- `FoundryVirtualTableSource`
- `FoundryVirtualTableSink`
- `FoundryVirtualTableRef`
- `FoundryExternalComputeBoundaryReport`
- `FoundryIcebergTableSource`
- `FoundryIcebergTableSink`
- `FoundryMediaSetSource`
- `FoundryVirtualMediaSetSource`
- `FoundryMediaSetSink`
- `FoundryMediaExtractionBoundaryReport`
- `FoundryModelCallBoundaryReport`
- `FoundryEmbeddingBoundaryReport`
- `FoundryOntologyMappingReport`
- `FoundryFunctionSurface`
- `FoundryAipLogicBridge`
- `FoundryAipLogicBoundaryReport`
- `FoundryModelBoundaryReport`
- `FoundryUnstructuredWorkflowCertificate`
- `FoundryScenarioBoundaryReport`
- `FoundryByocImageReport`
- `FoundryComputeModuleSurface`
- `FoundryComputeModuleReadinessReport`
- `FoundryMarketplaceStarterProduct`

These names are report contracts until real platform integration exists.

## No-Fallback Boundary

The existing local proof reports:

```text
fallback_attempted=false
external_engine_invoked=false
foundry_compute_invoked=false unless explicitly labeled external boundary
```

For actual deployment, report Foundry as the execution host and ShardLoom as
the compute engine. Preserve `fallback_attempted=false` and no external engine
execution, while recording real platform calls and transactions truthfully.
Define compatible report semantics before changing invocation fields; the
historical false values above do not prohibit Foundry-hosted native execution.

Virtual tables and external compute are governed handles, baselines, or migration/oracle references.
ShardLoom-native execution requires staged/native data plus execution and Native I/O certificates.

## Local Proof

For the user-facing starter path, see
[`docs/foundry/dev-stack-starter-kit.md`](dev-stack-starter-kit.md) and
`shardloom.foundry_dev_stack_starter_kit.v1`.

For the Foundry package/proof boundary, see
[`docs/foundry/package-proof-boundary-matrix.md`](package-proof-boundary-matrix.md) and
`shardloom.foundry_package_proof_boundary_matrix.v1`. That report-only matrix separates the current
local Foundry-style proof rows from blocked `shardloom-foundry` package publication, Artifact
Repository publication, Foundry service invocation, Compute Module invocation, virtual-table native
execution, dataset transaction runtime, and F10 workload-certified deployment. It preserves:

```text
foundry_package_proof_boundary_matrix_status=report_only
foundry_package_proof_boundary_matrix_ref=foundry_package_proof_boundary_matrix
foundry_runtime_invoked=false
foundry_compute_invoked=false
foundry_spark_invoked=false
fallback_attempted=false
external_engine_invoked=false
public_foundry_claim_allowed=false
claim_gate_status=not_claim_grade
```

Use:

```powershell
python scripts\foundry_proof_of_use.py --rows 64 --iterations 1
```

The proof emits:

```text
target/foundry-proof-of-use/report.json
target/foundry-proof-of-use/certificate-output.json
target/foundry-proof-of-use/local-vortex-benchmark-smoke.json
```

This covers local package/import posture, deterministic CLI binary resolution, no-dataset smoke,
source-free generated output, a staged local CSV transform, local Foundry-style result/evidence
dataset output, local ShardLoom execution smoke, certificate output, benchmark metrics output,
materialization/staging boundary refs, and no-fallback evidence.

The same report includes `shardloom.foundry_generated_output_boundary.v1`. That boundary keeps
local dev-stack generated-output proof separate from current no-dataset smoke and real Foundry
runtime claims: `foundry_output_api_required=true`, `foundry_style_output_api_invoked=true`,
`foundry_style_result_dataset_written=true`, `foundry_style_evidence_dataset_written=true`,
`foundry_output_api_invoked=false`, `foundry_result_dataset_written=false`,
`foundry_evidence_dataset_written=false`, `direct_s3_read_invoked=false`,
`direct_s3_write_invoked=false`, `object_store_write_invoked=false`,
`object_store_commit_invoked=false`, `fallback_attempted=false`, and
`external_engine_invoked=false`.

## Local Native Package And Transform Adapter Foundations

The [Foundry integration plan](../architecture/native-foundry-integration-2026-10-25.md#local-integration-and-recovery)
defines the local contract and the remaining enrollment checks.

- The [native Conda recipe](../../packaging/conda/shardloom-native/meta.yaml)
  builds the extension and release CLI. The recipe and CI wheel jobs exercise
  the [same local transform](../../packaging/conda/shardloom-native/run_test.py).
  A grouped join spans two Parquet parts and an Arrow handle. The test checks
  a successful handoff, a declined write and independent output readback.
  CI requires the installed binary hashes and interpreter to match the intended
  wheel and test environment.
- The [optional Python adapter](../../python/src/shardloom/foundry.py)
  binds a resolved host view to ordinary ShardLoom SQL or DataFrame execution.
  `shardloom.foundry_native_transform_report.v1` records the selected view,
  resources, actual result fields and handoff or confirmation status.
- `shardloom.foundry_incremental_state.v2` retains native Vortex state for
  grouped counts and bounded integer sums. It requires a trusted logical change
  view, a local single-writer checkpoint and replayable full replacements with
  explicit host acknowledgement. An interrupted replacement can be retried
  only against the same predecessor and transaction. The host may receive
  the complete replacement again. Consumers must tolerate that replay while
  the checkpoint advances once. Start from a complete
  snapshot at a new path when migrating from v1.
- The job resource profile binds engine limits, checks Arrow exchange against
  headroom and accepts an explicit native spill grant. The tests cover
  multi-file sorting and incremental grouping with spill, quota refusal,
  preserved unrelated files and refusal before handoff on missing cleanup evidence.
- The [integration tests](../../python/tests/test_foundry_native_adapter.py)
  exercise native execution against local host fixtures, including denied
  access, failed publication and independent result readback. The isolated
  wheel check runs them via [the wheel proof](../../scripts/prove_native_python_wheel.py).

This local groundwork keeps all live platform claims closed (`foundry_runtime_invoked=false`,
`foundry_compute_invoked=false`, `live_foundry_enrollment_proved=false`, `fallback_attempted=false`,
`external_engine_invoked=false`, `claim_gate_status=not_claim_grade`). Maturity remains at F5
local proof; live Foundry enrollment build, target Linux environment compatibility, and real
Foundry dataset/Iceberg transaction readback remain open until enrollment access is available.
