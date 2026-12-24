# ShardLoom Vortex compression provider

This directory contains the Apache-2.0 `vortex-compressor` 0.95.0
registry source. The constant compressor detaches nested scalar values
with an explicit traversal stack. The small-stack test covers nested
tuples, nulls and release of the source owner.

The local manifest disables publication. See `upstream-provenance.json`
for the original archive, license and exact file changes.
