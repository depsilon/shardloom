# CI Gate Matrix

## Purpose and release boundary

`shardloom.ci_gate_matrix_report.v1` is the release-grade GitHub Actions gate contract, synchronized
with `.github/workflows/ci.yml` and `scripts/check_ci_gate_matrix.py`. Its 26 required lanes cover
work shaping, Rust, native Vortex and patched providers, Python, native packages, dependency and
security review, release evidence, website/docs, and drift validation.

This gate does not publish packages, create release tags, use signing keys, upload artifacts to
package channels, expand runtime support, or authorize production, performance, Spark-replacement,
object-store, lakehouse, Foundry, broad SQL, or broad DataFrame claims. This change makes no remote
performance claim.

```text
public_release_claim_allowed=false
public_package_claim_allowed=false
publication_attempted=false
tag_created=false
secrets_required=false
package_upload_attempted=false
fallback_attempted=false
external_engine_invoked=false
skipped_gate=clean_conda_release_environment
skipped_gate=real_publication
```

The workflow uses `concurrency:`, `cancel-in-progress: true`, and read-only `actions: read`
permissions. No external query-engine fallback is permitted.

Aggregation jobs use `!cancelled()` so failed prerequisite jobs still reach the
failure-reporting gates, while an obsolete run releases its concurrency slot
when cancelled. Step-level `always()` remains appropriate for uploading failure
evidence. The CI matrix validator requires the cancellation condition at the job
boundary; a step or comment cannot satisfy it. See GitHub's
[workflow cancellation behavior](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-cancellation).

## Execution topology

- `rust-baseline` runs formatting, workspace Clippy and all-target tests as named steps
  on one runner. A failure stops that job.
- `rust-feature-matrix` groups commands that can share a Cargo target and cache.
  `workspace_features` covers default, no-default, all-feature and Conda checks.
  `vortex_features` checks upstream, file I/O, local primitives, encoded reads,
  release surfaces and release Clippy. Observation, synthetic spill and preparation
  resource tests keep separate runners. Each group stops on its first error and
  the others keep running. The six Rust checks replace sixteen. They retain
  nineteen command invocations, the scheduling rules and release dependencies.
  The observation job runs output and credit window tests together, then
  reuses the same binary to check provider selection. A negative control
  disables file kernels and verifies that the physical plan changes while
  the logical result stays the same. The observation features stay out of
  the release build.
- Native tests use one checked optimized build with the `ci-native` profile inheriting dev
  opt-level 2, debug level 1, assertions and overflow checks enabled, and LTO disabled. The exact
  test inventory is split into four duration-balanced partitions, each run serially per runner;
  aggregation validates ownership and failure propagation.
- Thirty patched-provider configurations run in four groups (`arrays`, `io`,
  `buffer`, `formats`) using committed locks and a shared Cargo target directory.
- CLI debug and release artifacts are produced in separate jobs and verified by release evidence.
- Linux builds one abi3 wheel plus a separate observation product. Python 3.10 and 3.13 proof jobs
  consume and identify the same Linux wheel artifact. On macOS one runner builds the wheel and
  separate observation extension, then verifies the manifest and installs that wheel in an isolated
  Python 3.13 environment. The same runner switches to Python 3.11 for the separate compatibility
  build. Either check can fail the job. The 3.11 check still runs after a native failure if checkout
  succeeded and the workflow is active. The three evidence products remain separate. The Python
  matrix retains the Linux versions and Windows compatibility, bundled CLI and admission checks.
  Selecting the matrix requires the macOS job at both planning and final acceptance.
- The native-wheel aggregate verifies all three platform/interpreter proofs and identical Linux
  wheel identity across Python 3.10 and 3.13.
- Evidence producers run independently; the always-running `release-readiness` job aggregates
  their outputs and executes final release gates.

The canonical Linux wheel still audits both its extension and bundled CLI against
`manylinux_2_39_x86_64`. The pinned auditwheel tool must succeed without patching
binaries or adding libraries; every payload except WHEEL/RECORD metadata remains
byte-identical. Each interpreter verifies the sealed audit evidence, dependency
notices and payload identities, then performs a fresh isolated installation,
complete binding suite and uninstall verification. Zero tests or any skipped
binding test fails the proof. Package and proof directories remain outside the
Cargo cache and reject pre-existing destinations.

The separate observation extension runs all 13 queue, acknowledgment,
cancellation and retained-owner checks on each interpreter/platform. Its getters
remain absent from the ordinary wheel. The native Rust observation configuration
and ordinary debug public-surface tests remain separate coverage obligations;
the checked optimized library profile does not claim to duplicate debug coverage.
Windows extension support remains unclaimed. Provider lock provenance is recorded
in [the standalone validation lock review](../../.github/provider-locks/README.md).

## Required lanes

Each lane below records its required commands, artifact references, release blocker references,
and workflow markers verbatim for contract checking.

### ci_work_shaping_contract — ci-work-shaping

- Commands: `cargo run -q -p shardloom-cli -- ci-work-shaping-plan`; `python scripts/ci_execution_plan.py plan`
- Artifacts: `target/ci-work-shaping-plan.json`; `target/ci-work-shaping-changed-files.txt`; `ci-work-shaping-evidence`; `target/ci-execution-plan.json`
- Release blockers: `metadata-first CI work shaping`; `capillary changed-file selection`; `pulseweave evidence fingerprint`; `source-aware benchmark rerun recommendations`
- Workflow markers: `fetch-depth: 0`; `Collect changed files`; `SHARDLOOM_CI_WORK_SHAPING_MODE=pull_request`; `SHARDLOOM_CI_WORK_SHAPING_MODE=merge`; `--changed-paths-file target/ci-work-shaping-changed-files.txt`; `retention-days: 14`; `selected_jobs:`; `full_validation:`; `git diff --no-renames --name-only`

### rust_baseline — rust-baseline

- Commands: `cargo fmt --all -- --check`; `cargo clippy --workspace --all-targets -- -D warnings`; `cargo test --workspace --all-targets`
- Artifacts: none
- Release blockers: `default Rust formatting, linting, and tests`
- Workflow markers: none

### rust_feature_matrix — rust-feature-matrix

- Commands: `cargo check --workspace`; `cargo check --workspace --all-features`; `cargo check --workspace --no-default-features`; `cargo check -p shardloom-vortex --features upstream-vortex`; `cargo check -p shardloom-vortex --features vortex-file-io`; `cargo clippy -p shardloom-vortex --lib --features vortex-local-primitives -- -D warnings`; `cargo check -p shardloom-vortex --features vortex-encoded-read-spike`; `cargo check -p shardloom-vortex --features release-user-surfaces`; `cargo test --locked -p shardloom-vortex --lib --features release-user-surfaces,output-window-observation,native-plan-observation -- output_window_observation::tests credit_window::tests native_physical_observation:: computation_tests::`; `cargo test --locked -p shardloom-vortex --lib --features release-user-surfaces,output-window-observation,native-plan-observation provider_tests::normalization_tests::`; `cargo test -p shardloom-exec --lib --features spill-payload-fs spill_payload::tests -- --test-threads=1`; `cargo test -p shardloom-vortex --lib --features shardloom-exec/spill-payload-fs bounded_execution::tests -- --test-threads=1`; `cargo test -p shardloom-cli --test required_execution_resources --features shardloom-exec/spill-payload-fs -- --test-threads=1`; `cargo test -p shardloom-cli --all-targets --no-default-features --features vortex-write`; `cargo clippy -p shardloom-cli -p shardloom-vortex --all-targets --features release-user-surfaces -- -D warnings`; `cargo test -p shardloom-contract-tests --test conda_packaging_recipes`
- Artifacts: none
- Release blockers: `workspace feature/build matrix`
- Workflow markers: `native_vortex_observation`; `fail-fast: false`

### native_optimized_build — native-test-build

- Commands: `python scripts/ci_build_artifact.py build --product native-tests --directory "$RUNNER_TEMP/ci-native-tests"`; `python scripts/ci_native_tests.py prepare --bundle "$RUNNER_TEMP/ci-native-tests"`
- Artifacts: `native-test-executable`; `${{ runner.temp }}/ci-native-tests`
- Release blockers: `checked optimized native build and complete inventory`
- Workflow markers: `ubuntu-24.04`; `if-no-files-found: error`

### native_test_partitions — native-test-partitions

- Commands: `python scripts/ci_native_tests.py run --bundle target/ci-native-tests --partition ${{ matrix.partition }} --output target/ci-native-results/${{ matrix.partition }}`
- Artifacts: `native-test-executable`; `native-test-partition-${{ matrix.partition }}`; `target/ci-native-results/${{ matrix.partition }}`
- Release blockers: `duration-balanced complete native execution`
- Workflow markers: `partition: [0, 1, 2, 3]`; `fail-fast: false`; `native-test-build`

### patched_provider_tests — patched-provider-tests

- Commands: `python scripts/ci_provider_tests.py --group ${{ matrix.group }} --output target/provider-evidence/${{ matrix.group }}`
- Artifacts: `provider-evidence-${{ matrix.group }}`; `target/provider-evidence/${{ matrix.group }}`
- Release blockers: `all 33 patched-provider configurations`
- Workflow markers: `group: [arrays, io, buffer, formats]`; `CARGO_TARGET_DIR: ${{ github.workspace }}/target/providers`; `.github/provider-locks/*.lock`

### native_test_coverage — native-tests

- Commands: `python scripts/ci_native_tests.py aggregate --bundle target/ci-native-tests --output target/ci-native-results`
- Artifacts: `native-test-executable`; `native-test-partition-*`; `native-test-coverage`; `target/ci-native-results/coverage.json`
- Release blockers: `native test ownership and failure propagation`
- Workflow markers: `Rust feature matrix (native_vortex_tests)`; `!cancelled()`; `native-test-build`; `native-test-partitions`; `patched-provider-tests`; `rust-feature-matrix`

### native_cli_debug — native-cli-build-debug

- Commands: `cargo test --locked -p shardloom-cli --lib --bin shardloom --test vortex_prepare --test public_memory_inputs --test public_workflow_route --test resident_worker --test capability_runtime_discovery --test capability_discovery_snapshots --features release-user-surfaces`; `python scripts/ci_build_artifact.py build --product cli-debug --directory "$RUNNER_TEMP/ci-cli-debug"`
- Artifacts: `native-cli-debug-linux`; `${{ runner.temp }}/ci-cli-debug`
- Release blockers: `ordinary debug native public-surface coverage`
- Workflow markers: `Rust feature matrix (native_public_surface_tests)`; `ubuntu-24.04`

### native_cli_release — native-cli-build-release

- Commands: `python scripts/ci_build_artifact.py build --product cli-release --directory "$RUNNER_TEMP/ci-cli-release"`
- Artifacts: `native-cli-release-linux`; `${{ runner.temp }}/ci-cli-release`
- Release blockers: `exact release CLI artifact`
- Workflow markers: `ubuntu-24.04`

### rust_msrv_validation — rust-msrv

- Commands: `cargo check --workspace --no-default-features`; `cargo check --workspace --all-targets --features release-user-surfaces`; `python scripts/write_release_compatibility_lane_report.py`; `--lane "$SHARDLOOM_RUST_MSRV_LANE"`; `--rust-toolchain "$SHARDLOOM_RUST_MSRV_TOOLCHAIN"`
- Artifacts: `target/release-compatibility/rust_msrv_*.json`; `release-compatibility-rust-msrv`
- Release blockers: `Rust MSRV derived from root Cargo.toml validation`
- Workflow markers: `python scripts/write_ci_version_env.py --github-env "$GITHUB_ENV"`; `rustup toolchain install "$SHARDLOOM_RUST_MSRV_TOOLCHAIN"`; `rustup default "$SHARDLOOM_RUST_MSRV_TOOLCHAIN"`; `key: rust-msrv-${{ hashFiles('Cargo.toml') }}`; `SHARDLOOM_RUST_MSRV_LANE`; `retention-days: 14`

### python_test_shards — python-test-shards

Three existing jobs split the Python checks. Each runs its client tests first,
then its assigned checks. The core job installs the locked PyArrow and Avro
readers before testing IPC, temporal input and result delivery. The other
two install the same readers after their client tests. The native wheel
job still checks both quickstart transports in an isolated installation.

| Shard | Checks after the client tests |
| --- | --- |
| `core` | Seven expanded analytical replays, starting with `python -B benchmarks/traditional_analytics/query_surface/expanded_replay.py --packet "$packet/packet" --reports "$packet"` |
| `front_door_benchmark_publication` | Ten saved I/O and operator replays, starting with `python -B scripts/verify_local_io_packet.py docs/benchmarks/evidence/native-local-io-portable-2026-11-03` |
| `release_scripts` | Isolated script suites via `python -B scripts/run_python_test_shard.py --script-tests` |

`test_count` counts discovered cases. `started_count` includes cases that
`unittest` starts and explicitly skips. A skipped class fixture contributes
one skip event to `skipped_count` even if all its methods remain in
`not_started_count`. Only a successful test callback adds to `passed_count`.
Expected failures are recorded separately. Module coverage describes discovery.

- The shared install uses `python -m pip install --require-hashes --only-binary=:all: -r .github/requirements/ci-local-io-replay.txt`.
- Commands: `python scripts/run_python_test_shard.py --shard ${{ matrix.shard }}`
- Artifacts: `target/python-test-shards/${{ matrix.shard }}.json`; `python-test-shard-${{ matrix.shard }}`
- Release blockers: `Python test shards`
- The first install uses `if: matrix.shard == 'core'`. The second reuses the same
  command under `if: matrix.shard != 'core'`. The matrix uses `fail-fast: false`.

The [key](../../scripts/verify_shared_key_lookup_packet.py) and
[numeric](../../scripts/verify_shared_numeric_values_packet.py) suites each
run once. Both [check archive bounds and digests](../../scripts/shared_packet_evidence.py)
before replay. A corrupt candidate can fail its own checks without expanding
older archives. Every accepted candidate still requires the complete prior
chain, linked inputs, saved results and distinct runtime products. Neither
suite runs queries or shares a cached verdict.

The [Python runner](../../scripts/run_python_test_shard.py) discovers
`scripts/test_*.py`. Wheel, website and CI contract suites run in their
dedicated jobs. Each other suite runs in its own process so expanded archive
fixtures are released between suites. A failing suite fails the job. The
three client test shards still supply their own evidence.

The [reference fixture tests](../../scripts/test_reference_fixtures.py)
regenerate the [decimal cases](../../scripts/generate_decimal_output_reference.py)
in a temporary directory and check the [window totals](../../scripts/generate_native_window_float_reference.py)
against exact rational arithmetic. The checked-in files consumed by Rust stay
read-only during verification.

### python_tests — python-tests

The aggregate job uses a source checkout to compile Python and reconcile
the three reports. A shard can upload its test report and then fail a
saved check. The aggregate therefore requires the matrix to succeed before
merging reports. Cancellation still stops the job.

- `python -m compileall -q python/src python/tests scripts examples benchmarks/traditional_analytics`
- `test "${{ needs.python-test-shards.result }}" = success`
- `python scripts/merge_python_test_shard_evidence.py`

- Artifacts: `python-test-shard-*`; `target/python-test-evidence.json`; `python-test-evidence`
- Release blockers: `Python tests`; `Python compile check`
- Workflow markers: `needs:`; `python-test-shards`; `if: ${{ !cancelled() }}`; `actions/download-artifact@v8`; `merge-multiple: true`

### python_compatibility_matrix — python-compatibility-matrix

- Commands: `python -m compileall -q python/src scripts examples benchmarks/traditional_analytics`; `python -m build python`; `cargo build --release -p shardloom-cli --bin shardloom --features release-user-surfaces`; `./target/release/shardloom.exe --version`; `cargo test --release -p shardloom-cli --test non_unix_resource_admission --features release-user-surfaces`; `python scripts/write_release_compatibility_lane_report.py --lane ${{ matrix.lane }} --surface python --python-version ${{ matrix.python-version }} --os-name ${{ matrix.os }}`
- Artifacts: `target/release-compatibility/${{ matrix.lane }}.json`; `release-compatibility-${{ matrix.lane }}`
- Release blockers: `Python 3.10 through 3.13 compatibility`; `OS matrix`; `Windows bundled native CLI compilation`; `Windows native resource-admission refusal`
- Workflow markers: `fail-fast: false`; `python-version: "3.10"`; `python-version: "3.11"`; `python-version: "3.12"`; `python-version: "3.13"`; `ubuntu-latest`; `windows-latest`; `if: ${{ matrix.os == 'windows-latest' }}`; `key: windows-release-user-surfaces`; `retention-days: 14`

### python_compatibility_macos — python-native-wheel-macos

- Commands: `python -m pip install --require-hashes -r .github/requirements/ci-python-build.txt`; `python -m compileall -q python/src scripts examples benchmarks/traditional_analytics`; `python -m build python --outdir "$RUNNER_TEMP/compatibility-py311"`; `python scripts/write_release_compatibility_lane_report.py --lane py311_macos --surface python --python-version 3.11 --os-name macos-latest`
- Artifacts: `target/release-compatibility/py311_macos.json`; `release-compatibility-py311_macos`
- Release blockers: `macOS Python 3.11 compatibility`
- Workflow markers: `runs-on: macos-latest`; `python-version: "3.11"`; `if: ${{ !cancelled() && steps.mac_source.outcome == 'success' }}`; `if: ${{ !cancelled() && steps.compat_python.outcome == 'success' }}`; `if: ${{ !cancelled() && steps.compat_report.outcome == 'success' }}`; `if-no-files-found: error`; `retention-days: 14`

### native_package_build_linux — native-package-build-linux

- Commands: `python -m pip install --require-hashes -r .github/requirements/ci-native-python-build.txt`; `python scripts/ci_native_package.py build --output "$RUNNER_TEMP/native-package" --cli-bundle target/ci-cli-release`
- Artifacts: `native-package-linux`; `${{ runner.temp }}/native-package/manifest.json`; `${{ runner.temp }}/native-package/wheel-build/report.json`; `${{ runner.temp }}/native-package/wheel-build/dist/*.whl`
- Release blockers: `platform native package and distinct observation product`
- Workflow markers: `ubuntu-24.04`; `python-version: "3.10"`; `if-no-files-found: error`; `native-cli-build-release`; `native-cli-release-linux`

### native_package_build_macos — python-native-wheel-macos

- Commands: `python -m pip install --require-hashes -r .github/requirements/ci-native-python-build.txt`; `python scripts/ci_native_package.py build --output "$RUNNER_TEMP/native-package"`
- Artifacts: `native-package-macos`; `${{ runner.temp }}/native-package/manifest.json`; `${{ runner.temp }}/native-package/wheel-build/report.json`; `${{ runner.temp }}/native-package/wheel-build/dist/*.whl`
- Release blockers: `platform native package and distinct observation product`
- Workflow markers: `macos-latest`; `python-version: "3.13"`; `if-no-files-found: error`

### native_package_proof_linux — python-native-wheel-linux

- Commands: `python -m pip install --require-hashes -r .github/requirements/ci-native-python-build.txt`; `python -m pip download --require-hashes --only-binary=:all: --no-deps -r .github/requirements/ci-native-python.txt --dest "$RUNNER_TEMP/native-wheelhouse"`; `python -B -m unittest discover -s scripts -p 'test_*native_python*.py' -v`; `python -B -m unittest discover -s scripts -p test_python_license_bundle.py -v`; `python scripts/ci_native_package.py test --package "$RUNNER_TEMP/native-package" --output "$RUNNER_TEMP/native-proof" --wheelhouse "$RUNNER_TEMP/native-wheelhouse"`
- Artifacts: `native-package-linux`; `${{ runner.temp }}/native-proof/ci-package-proof.json`; `${{ runner.temp }}/native-proof/proof/report.json`; `${{ runner.temp }}/native-proof/proof/integration.json`; `${{ runner.temp }}/native-proof/output-window-tests.json`; `native-python-wheel-${{ matrix.lane }}`
- Release blockers: `native Python wheel integrity and isolated installation`
- Workflow markers: `ubuntu-24.04`; `native-package-build-linux`; `if-no-files-found: error`; `python-version: "3.10"`; `python-version: "3.13"`

### native_package_proof_macos — python-native-wheel-macos

- Commands: `python -m pip install --require-hashes -r .github/requirements/ci-native-python-build.txt`; `python -m pip download --require-hashes --only-binary=:all: --no-deps -r .github/requirements/ci-native-python.txt --dest "$RUNNER_TEMP/native-wheelhouse"`; `python -B -m unittest discover -s scripts -p 'test_*native_python*.py' -v`; `python -B -m unittest discover -s scripts -p test_python_license_bundle.py -v`; `python scripts/ci_native_package.py test --package "$RUNNER_TEMP/native-package" --output "$RUNNER_TEMP/native-proof" --wheelhouse "$RUNNER_TEMP/native-wheelhouse"`
- Artifacts: `native-package-macos`; `${{ runner.temp }}/native-proof/ci-package-proof.json`; `${{ runner.temp }}/native-proof/proof/report.json`; `${{ runner.temp }}/native-proof/proof/integration.json`; `${{ runner.temp }}/native-proof/output-window-tests.json`; `native-python-wheel-py313_macos`
- Release blockers: `native Python wheel integrity and isolated installation`
- Workflow markers: `macos-latest`; `if-no-files-found: error`; `python-version: "3.13"`

### native_python_wheel — python-native-wheel

- Commands: `python scripts/ci_native_package.py aggregate --reports target/native-package-results --output target/ci-native-package-coverage.json`
- Artifacts: `native-python-wheel-py*`; `native-python-wheel-coverage`; `target/ci-native-package-coverage.json`
- Release blockers: `all platform proofs and identical Linux wheel acceptance`
- Workflow markers: `!cancelled()`; `python-native-wheel-linux`; `python-native-wheel-macos`

### python_package_smoke — python-package

The wheel installed in a clean environment supplies the package evidence for
both release checks. The [transfer procedure](release-provenance-dry-run.md#the-package-tested-in-ci)
keeps one copy per file in transit, checks the producing revision and
reconstructs the exact staged bundle before validation.

- Commands: `python -m build python`; `python scripts/release_dry_run_proof.py --rows 8 --iterations 1 --skip-clean-conda`; `python scripts/ci_release_package.py --seal`
- Artifacts: `target/release-dry-run-proof/transcript.json`; `target/release-dry-run-proof/python-package-stage/src/shardloom/bin/*/shardloom`; `target/release-provenance-dry-run/*.*`; `target/release-provenance-dry-run/github-prerelease-assets/asset-manifest.json`; `python/dist/shardloom-*.whl`; `python/dist/shardloom-*.tar.gz`; `release-local-smoke-evidence`; `release-smoke-transcript`
- Release blockers: `package/install smoke`; `local provenance dry run`
- Workflow markers: `Python and package smoke`; `steps.package.outputs.sha256`

### dependency_security — dependency-security

- Commands: `python scripts/check_dependency_audit.py --release-gate --json-output target/dependency-audit-report.json`; `python scripts/check_security_posture.py`
- Artifacts: `target/dependency-audit-report.json`; `target/security-posture-report.json`
- Release blockers: `dependency/license audit`; `security posture`
- Workflow markers: none

### release_runtime_core_evidence — release-runtime-core

- Commands: `python scripts/check_golden_workflows.py`; `python scripts/check_admitted_semantics_matrix.py`; `python scripts/check_release_architecture_tracker.py --allow-blocked`
- Artifacts: `target/golden-workflow-report.json`; `target/golden-workflows`; `target/admitted-semantics-matrix-report.json`; `target/admitted-semantics-matrix`; `target/release-architecture-tracker-report.json`
- Release blockers: `golden workflow validator`; `admitted semantics matrix`; `release architecture tracker`
- Workflow markers: none

### release_package_governance_evidence — release-package-governance

- Commands: `python scripts/merge_release_evidence_artifacts.py`; `python scripts/ci_release_package.py --restore "$PACKAGE_SHA256"`; `python scripts/check_release_security_gate.py`; `python scripts/check_contribution_governance.py`; `python scripts/check_workspace_version_sources.py`; `python scripts/check_package_channel_readiness.py --require-local-evidence`
- Artifacts: `target/release-security-gate-report.json`; `target/contribution-governance-report.json`; `target/workspace-version-source-report.json`; `target/package-channel-readiness-report.json`
- Release blockers: `release security gate`; `contribution governance`; `workspace Rust/Vortex version source contract`; `package channel matrix`
- Workflow markers: `needs:`; `dependency-security`; `python-package`; `actions/download-artifact@v8`; `dependency-security-evidence`; `release-local-smoke-evidence`; `needs.python-package.outputs.package_sha256`; `target/downloads`; `Merge package/governance input evidence`; `merge_release_evidence_artifacts.py`; `Workspace version source contract`

### release_user_surface_evidence — release-user-surface

- Commands: `python scripts/ci_build_artifact.py verify --product cli-debug --directory target/ci-cli-debug --restore target/debug/shardloom --replace-existing`; `python scripts/ci_build_artifact.py verify --product cli-release --directory target/ci-cli-release --restore target/release/shardloom --replace-existing`; `python scripts/check_python_user_surface_completion.py`; `python scripts/check_sql_python_dataframe_parity.py`; `python scripts/check_v1_front_door_runtime_scope.py`; `python scripts/check_v1_vortex_runtime_scope.py`; `python scripts/check_v1_source_prepared_state_scope.py`; `python scripts/check_v1_local_output_sink_scope.py`; `python scripts/check_v1_local_resource_safety.py --skip-build`; `python scripts/check_v1_observability_support.py --skip-build`; `python scripts/check_v1_example_replay.py --binary target/release/shardloom --profile-order release,debug --skip-build`; `python scripts/check_user_surface_runtime_gap_inventory.py`; `python scripts/check_user_surface_graduation_matrix.py`; `python scripts/check_runtime_gap_family_burn_down.py`; `python scripts/check_user_route_capability_report.py`
- Artifacts: `target/python-user-surface-completion-gate.json`; `target/sql-python-dataframe-parity-gate.json`; `target/v1-front-door-runtime-scope-report.json`; `target/v1-vortex-runtime-scope-report.json`; `target/v1-source-prepared-state-scope-report.json`; `target/v1-local-output-sink-scope-report.json`; `target/v1-local-resource-safety-report.json`; `target/v1-observability-support-report.json`; `target/v1-example-replay-report.json`; `target/v1-example-replay`; `target/user-surface-runtime-gap-inventory.json`; `target/user-surface-graduation-matrix.json`; `target/runtime-gap-family-burn-down.json`; `target/user-route-capability-report.json`; `native-cli-debug-linux`; `native-cli-release-linux`
- Release blockers: `Python user-surface completion gate`; `SQL/Python/DataFrame parity gate`; `v1 front-door runtime scope gate`; `v1 Vortex runtime scope gate`; `v1 SourceState/prepared-state scope gate`; `v1 local resource-safety gate`; `v1 observability/supportability gate`; `user-surface runtime gap inventory`; `v1 example replay gate`; `user-surface graduation matrix`; `runtime gap family burn-down`; `user route capability report`
- Workflow markers: `needs:`; `python-package`; `release-runtime-core`; `actions/download-artifact@v8`; `release-smoke-transcript`; `release-runtime-core-evidence`; `target/downloads`; `Merge local package smoke evidence`; `merge_release_evidence_artifacts.py`; `native-cli-build-debug`; `native-cli-build-release`

### release_readiness_reports — release-readiness

- Commands: `python scripts/ci_execution_plan.py summary --plan target/downloads/ci-execution-plan/ci-execution-plan.json --output target/ci-execution-summary.json`; `python scripts/merge_release_evidence_artifacts.py`; `python scripts/ci_release_package.py --restore "$PACKAGE_SHA256"`; `python scripts/final_release_rehearsal.py --allow-blocked`; `python scripts/check_production_usability_gate.py`; `python scripts/check_v1_api_schema_stability.py`; `python scripts/check_v1_correctness_conformance.py`; `python scripts/check_v1_security_ci_hardening.py`; `python scripts/check_v1_release_boundary.py`; `python scripts/check_production_certification_gate.py`; `python scripts/check_release_readiness.py`; `python scripts/check_finished_product_readiness.py`
- Artifacts: `target/dependency-audit-report.json`; `target/security-posture-report.json`; `target/release-dry-run-proof`; `target/release-provenance-dry-run`; `python/dist`; `target/python-test-evidence.json`; `target/release-security-gate-report.json`; `target/contribution-governance-report.json`; `target/package-channel-readiness-report.json`; `target/golden-workflow-report.json`; `target/golden-workflows`; `target/admitted-semantics-matrix-report.json`; `target/admitted-semantics-matrix`; `target/release-architecture-tracker-report.json`; `target/final-release-rehearsal`; `target/public-status-docs-report.json`; `target/website-readiness-report.json`; `target/workspace-version-source-report.json`; `target/production-usability-gate.json`; `target/v1-api-schema-stability-report.json`; `target/v1-example-replay-report.json`; `target/v1-example-replay`; `target/v1-correctness-conformance-report.json`; `target/v1-security-ci-hardening-report.json`; `target/v1-release-boundary-report.json`; `target/production-certification-gate.json`; `target/python-user-surface-completion-gate.json`; `target/sql-python-dataframe-parity-gate.json`; `target/v1-front-door-runtime-scope-report.json`; `target/v1-vortex-runtime-scope-report.json`; `target/v1-source-prepared-state-scope-report.json`; `target/v1-local-output-sink-scope-report.json`; `target/v1-local-resource-safety-report.json`; `target/v1-observability-support-report.json`; `target/user-surface-runtime-gap-inventory.json`; `target/user-surface-graduation-matrix.json`; `target/runtime-gap-family-burn-down.json`; `target/user-route-capability-report.json`; `target/ci-gate-matrix-report.json`; `target/ci-work-shaping-plan.json`; `target/ci-work-shaping-changed-files.txt`; `target/hard-release-readiness-gate.json`; `target/finished-product-readiness-report.json`; `target/ci-execution-summary.json`; `ci-execution-summary`
- Release blockers: `final rehearsal`; `production usability gate`; `v1 API/schema stability gate`; `v1 correctness/conformance gate`; `v1 security/CI hardening gate`; `v1 release boundary firewall`; `production certification gate`; `hard release readiness gate`; `finished product readiness gate`; `release readiness artifact aggregation`
- Workflow markers: `needs:`; `ci-work-shaping`; `ci-gate-matrix`; `dependency-security`; `python-tests`; `python-package`; `release-runtime-core`; `release-package-governance`; `release-user-surface`; `website-docs`; `actions/download-artifact@v8`; `ci-work-shaping-evidence`; `dependency-security-evidence`; `release-local-smoke-evidence`; `needs.python-package.outputs.package_sha256`; `python-test-evidence`; `target/downloads`; `target/downloads/ci-work-shaping-evidence`; `ci-gate-matrix-report`; `release-runtime-core-evidence`; `release-package-governance-evidence`; `release-user-surface-evidence`; `website-docs-evidence`; `Merge downloaded release evidence`; `Verify downloaded release evidence`; `continue-on-error: true`; `Finished product readiness gate`; `!cancelled()`; `needs.ci-work-shaping.outputs.full_validation == 'true'`; `native-tests`; `python-native-wheel`; `native-cli-build-debug`; `native-cli-build-release`

### website_docs_validation — website-docs

- Commands: `npm audit --audit-level=low`; `npm run build`; `npm run check`; `python scripts/check_public_status_docs.py`; `python -m unittest discover -s scripts -p test_website_links.py`; `python scripts/check_website_readiness.py`; `node scripts/validate_static_assets.cjs`
- Artifacts: `target/public-status-docs-report.json`; `target/website-readiness-report.json`
- Release blockers: `website build`; `public status docs`; `docs/status generated assets`
- Workflow markers: none

### ci_gate_matrix_contract — ci-gate-matrix

- Commands: `python scripts/check_ci_gate_matrix.py`; `python -B -m unittest discover -s scripts -p 'test_ci_*.py' -v`
- Artifacts: `target/ci-gate-matrix-report.json`
- Release blockers: `CI matrix drift contract`
- Workflow markers: none


## Compatibility and provenance contracts

The MSRV toolchain is derived from the workspace manifest. Python compatibility covers 3.10 through
3.13 on Ubuntu, plus macOS and Windows. Windows compiles and invokes the bundled native CLI and
checks native resource admission refusal.

```text
python scripts/write_ci_version_env.py --github-env "$GITHUB_ENV"
SHARDLOOM_RUST_MSRV_TOOLCHAIN
SHARDLOOM_RUST_MSRV_LANE
rustup toolchain install "$SHARDLOOM_RUST_MSRV_TOOLCHAIN"
rustup default "$SHARDLOOM_RUST_MSRV_TOOLCHAIN"
key: rust-msrv-${{ hashFiles('Cargo.toml') }}
python-version: "3.10"
python-version: "3.11"
python-version: "3.12"
python-version: "3.13"
key: windows-release-user-surfaces
cargo build --release -p shardloom-cli --bin shardloom --features release-user-surfaces
./target/release/shardloom.exe --version
cargo test --release -p shardloom-cli --test non_unix_resource_admission --features release-user-surfaces
retention-days: 14
rust_msrv_source=Cargo.toml#[workspace.package].rust-version
upstream_vortex_manifest_source=Cargo.toml#[workspace.dependencies].vortex
upstream_vortex_provider_source=Cargo.toml#[workspace.dependencies].vortex via shardloom-vortex/build.rs
```

`python scripts/check_finished_product_readiness.py` remains part of the release boundary. Clean
Conda environment proof, real publication, tag creation, signing-key use, and package upload remain
skipped or unauthorized. Placeholder artifact paths do not prove real Vortex output payload
coverage. Public performance claims require CG-5 correctness and CG-6 reproducible benchmark
evidence.
