# Workspace Feature Build Matrix

## Purpose

This document records the Priority 3.5 workspace feature/build validation matrix. It is a
release-readiness gate only. It does not publish packages, expand dependencies, promote runtime
behavior, invoke external engines, or permit fallback execution.

The corresponding code surface is:

```text
WorkspaceFeatureBuildMatrixReport
WorkspaceFeatureBuildMatrixRow
WorkspaceFeatureBuildMatrixFeatureSet
WorkspaceFeatureBuildMatrixRowStatus
plan_workspace_feature_build_matrix()
```

## Required Rows

| Feature set | Command | Purpose |
| --- | --- | --- |
| `default_features` | `cargo check --workspace` | Ensure default workspace compile remains healthy. |
| `all_features` | `cargo check --workspace --all-features` | Ensure optional feature surfaces compile together. |
| `no_default_features` | `cargo check --workspace --no-default-features` | Ensure default-free report surfaces still compile. |
| `upstream_vortex` | `cargo check -p shardloom-vortex --features upstream-vortex` | Validate upstream Vortex dependency linkage posture. |
| `vortex_file_io` | `cargo check -p shardloom-vortex --features vortex-file-io` | Validate Vortex file-I/O feature-gated surfaces compile. |
| `vortex_local_primitives` | `cargo clippy -p shardloom-vortex --lib --features vortex-local-primitives -- -D warnings` | Compile and lint the local primitive library without requiring writes or compatibility readers. |
| `vortex_encoded_read_spike` | `cargo check -p shardloom-vortex --features vortex-encoded-read-spike` | Validate encoded-read spike feature-gated surfaces compile. |
| `packaging_deployment` | `cargo test -p shardloom-contract-tests --test conda_packaging_recipes` | Validate current packaging/deployment recipe contracts. |
| `release_user_surfaces` | `cargo check -p shardloom-vortex --features release-user-surfaces` | Validate the shared native engine with local adapters and requested outputs. |
| `future_foundry_optional` | future optional package; no crate exists yet | Keep the future Foundry package lane explicit without inventing a crate. |

## Release Gate

Public release/package claims stay blocked until this matrix is run in the release environment and
the required rows pass. The current report surface keeps:

```text
public_release_claim_blocked_until_matrix_passes=true
public_package_claim_blocked_until_matrix_passes=true
package_publication_performed=false
dependency_expansion_performed=false
runtime_expansion_performed=false
external_engine_invoked=false
fallback_attempted=false
```

Feature-disabled execution commands must continue returning deterministic unsupported diagnostics
instead of reaching for a runtime fallback.

The optional `output-window-observation` feature is a diagnostic test surface in
`shardloom-vortex` and `shardloom-python`, absent from default and
`release-user-surfaces` feature groups. The native Vortex CI lane explicitly
tests its 16 observer regressions, and each native Python lane builds a separate
diagnostic library for 13 delivery/lifetime checks after proving the ordinary
installed wheel. See the [CI gate matrix](../release/ci-gate-matrix.md). These
checks add no release feature row or package capability claim.

## Optimized Build Profile Follow-Up

`GAR-PERF-2H` is the optimized build-profile and PGO benchmark lane. It is separate from the current
feature/build matrix. Release-readiness evidence distinguishes portable release profiles from
benchmark-only profiles such as `release-native-benchmark`, records LTO/PGO/native status when
benchmark rows use optimized binaries, and keeps `target-cpu=native` out of portable release
artifacts.
