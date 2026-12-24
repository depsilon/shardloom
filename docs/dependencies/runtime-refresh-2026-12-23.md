<!-- SPDX-License-Identifier: Apache-2.0 -->

# December 23 runtime dependency review

This intake applies the compatible Cargo updates together against one lockfile.
The Arrow and Vortex updates need a coordinated review of the local provider
patches. They are outside this change.

| PR | Reviewed versions | Scope and evidence |
| --- | --- | --- |
| [#1838](https://github.com/depsilon/shardloom/pull/1838) | rusqlite 0.44.0, libsqlite3-sys 0.41.0 | [Borrowed parameter binding](sqlite-rusqlite-dependency-review.md) in the SQLite snapshot boundary. Test nulls, numbers and UTF-8 with bound parameters. |
| [#1837](https://github.com/depsilon/shardloom/pull/1837) | tokio 1.54.2 | Same runtime, time, synchronization and network features. |
| [#1836](https://github.com/depsilon/shardloom/pull/1836) | rustls 0.23.49 | Preserve the explicit ring, std and TLS 1.2 feature set. |
| [#1835](https://github.com/depsilon/shardloom/pull/1835) | sysinfo 0.40.5, libc 0.2.191 | Probe construction can fail. Keep explicit memory budgets independent of the probe and reject unavailable automatic sizing deterministically. Keep Linux group limits in the budget. |
| [#1735](https://github.com/depsilon/shardloom/pull/1735) | memchr 2.8.4, rustc-hash 2.1.5 | Lockfile updates only. Preserve existing byte search and hashing semantics. |
| [#1729](https://github.com/depsilon/shardloom/pull/1729) | sha2 0.11.3 | [Same digest and evidence format](json-digest-dependency-review.md). |
| [#1728](https://github.com/depsilon/shardloom/pull/1728) | hashbrown 0.17.2 | Rechecked the raw table bucket and control-byte assumptions used by dictionary grouping. |
| [#1715](https://github.com/depsilon/shardloom/pull/1715) | jiff 1.1.1, jiff-tzdb 1.0.0 | [Native calendar and embedded timezone rules](temporal-calendar-provider-review.md). |

The published manifests for these crates offer MIT or Apache-2.0 permissions.
The highest declared Rust requirement among the updates is 1.95 (sysinfo),
below the workspace minimum of 1.96. The Python notice inventory records
the release closure and source checksums. No new execution provider is admitted.

Check the locked graph with `python3 scripts/check_dependency_audit.py --release-gate`,
`python3 scripts/check_workspace_version_sources.py` and
`python3 scripts/check_python_license_bundle.py`. The Python audit covers the
runtime requirements. Benchmark environments are separate. The CLI snapshot,
local resource, calendar and native dictionary tests exercise the affected
boundaries alongside the workspace checks.
