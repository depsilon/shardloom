# ShardLoom Vortex temporal provider

This is the Apache-2.0 `vortex-temporal` 0.97.0 registry source. The
implementation moved upstream from an existing ShardLoom provider.
The local manifest disables publication.

The date, time and timestamp display paths handle values outside the
calendar library's range without panicking. Time zone conversion and
replacement preserve the bound extension and storage. The time zone
database remains pinned for the existing native semantics.

See `upstream-provenance.json` for the registry archive, license, original
source hashes and local file changes.
