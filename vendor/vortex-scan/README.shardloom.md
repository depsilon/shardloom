# ShardLoom Vortex scan provider

This directory contains the Apache-2.0 `vortex-scan` 0.95.0 registry
source. Shared scan arrays accept an optional allocator for storage they
retain beyond the current evaluation. The shared array computes its value
with that allocator when one is supplied. The caller keeps control of
evaluation scope and storage ownership.

This logic moved from the array provider. The local manifest disables
publication. See `upstream-provenance.json` for the original archive,
license and exact file changes.
