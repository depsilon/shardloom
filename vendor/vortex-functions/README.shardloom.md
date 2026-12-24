# ShardLoom Vortex expression provider

The December 24 tests distinguish projection of a demanded lazy field
from simplification of a plain root. The latter can decline a rewrite
without admitting any more field metadata.

This directory contains the Apache-2.0 `vortex-functions` 0.97.0
registry source. The selected-field implementation checks each declared
field as it resolves it and propagates field errors. Tests cover failed
selection and field order. Time zone and list operations borrow dtype
handles while resolving operands. The ZIP snapshot preserves its final space.

These operations moved out of the array provider. This crate keeps their
existing checks on the shared native path. The local manifest disables
publication. The registry source, license and exact file changes are
recorded in `upstream-provenance.json`.
