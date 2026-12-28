<!-- SPDX-License-Identifier: Apache-2.0 -->

# December 27 runtime dependency review

Three updates share one workspace lockfile and one Python notice inventory.
All existing feature selections stay in force. No external query engine or
new public entry point is introduced.

| Proposal | Locked changes | Checks |
| --- | --- | --- |
| [#1957](https://github.com/depsilon/shardloom/pull/1957) | mimalloc and libmimalloc-sys 3.7.3 | [Allocator provenance and CLI isolation](mimalloc-dependency-review.md). Keep the default binary and libraries unchanged. |
| [#1958](https://github.com/depsilon/shardloom/pull/1958) | tonic 0.14.11 and hyper 1.13.1 | Preserve the transport, code generation, router and ring TLS features. Check the existing Flight and remote interfaces. |
| [#1959](https://github.com/depsilon/shardloom/pull/1959) | tokio 1.55.0 and mio 1.2.6, plus windows-link 0.101.0 | Preserve the runtime, macros, timers, synchronization, network and I/O features. Keep windows-link 0.2.1 for its existing consumers. |

The seven new registry identities declare MIT or a choice of MIT and
Apache-2.0. Their highest declared Rust requirement is 1.88 for tonic,
below the workspace minimum of 1.96. The notice generator checks each
archive and records the origin of its license text. These updates retain
the existing version of tonic-prost.

The original proposals fail the [notice check](../../scripts/check_python_license_bundle.py)
and the [generated reference check](../../scripts/write_public_api_reference.py).
Generate the notice inventory from the locked graph and update the public
reference together. Compare the changed source hashes without changing
the published package identity. Verify with the dependency audit,
workspace checks, core Python test shard and native packaging checks.
The [separate Arrow and Vortex review](vortex-upstream-review.md) owns
changes to the native provider graph.
