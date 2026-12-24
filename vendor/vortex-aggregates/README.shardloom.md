# ShardLoom Vortex aggregates provider

This is the Apache-2.0 `vortex-aggregates` 0.97.0 registry source. The
implementation moved upstream from an existing ShardLoom provider.
The local manifest disables publication.

The bounded minimum and maximum accumulators copy the winning text or
binary scalar into its own allocation. This keeps a short bound from
retaining the entire source buffer. The owner tests cover both small and
large buffers. The manifest uses the workspace's existing bytes provider
for those tests.

See `upstream-provenance.json` for the registry archive, license, original
source hashes and local file changes.
