# ShardLoom Arrow IPC provider controls

This is the Apache-2.0 `arrow-ipc` 59.3.2 registry provider with local decoder
controls. Original source identities and preserved license/notice files remain
recorded in `upstream-provenance.json`. The optional Zstandard dependency stays
pinned to `=0.14.3`; `publish = false` prevents publishing this local provider.
`bytes`, already in the runtime graph and formerly a provider test dependency,
is a normal dependency for safe buffer ownership. No package version changes.

`RecordBatchDecoder::with_decoder_memory` admits independently retained
decompressed buffers and required alignment copies. Already aligned input stays
shared. Credits survive output clones and slices. Controlled Zstandard requires
the caller's admitted codec workspace; it cannot silently use an unowned context.
Controlled LZ4 validates complete encoded framing, reserves the pinned decoder's
declared block/history capacities, and reads into a bounded destination. False
output lengths, partial frames and trailing input return errors. Legacy LZ4 may
end at a complete block boundary, matching the pinned codec's admitted behavior.

`read_schema_with_memory` validates logical schema shape and admits Arrow field,
type, collection, name and metadata capacity before conversion. `OwnedSchema`
retains that capacity. Callers retaining detached schema/field references must
also retain its explicit metadata owner. Controlled schema nesting is bounded at
128 fields before recursive construction. Capacity describes named structures,
not allocator bookkeeping or process RSS.

Message/block extents, field-node lengths, projected buffer exhaustion, variadic
counts, struct validity and union offsets are checked before slicing or scalar
buffer construction. Validation remains enabled by default; this patch adds no
unsafe blocks or external execution provider.

`read_owned_record_batch` admits represented array structures and construction
scratch before decoding. `OwnedRecordBatch` keeps an explicit metadata owner,
including bufferless arrays. Preflight borrows schema/message nodes and existing
dictionaries without allocating an inspection tree. Capacity includes nested
construction overlap, buffer control records and logical-null validation masks;
checked lengths reject fixed-list multiplication overflow and inconsistent
struct child lengths before upstream construction.

The fixed-list overflow regression constructs its schema inside the panic
boundary. Arrow's retained lifetime owners may hold arbitrary guard types and
do not promise `UnwindSafe`; the test does not require that unrelated promise
or add an unchecked unwind-safety assertion.

`OwnedFileDecoder` retains the admitted schema, projection and dictionary maps.
Dictionary replacement commits only after successful decode; deltas admit
concatenation output and scratch, including repeated dense-union/list children
and dictionary merge workspace. New payloads retain independent credits, and
shared view buffers retain their original owners without generation-credit
chains. Returned batches retain schema/array owners after decoder teardown.
The message APIs accept separately owned metadata and exact bodies, validating
versions and lengths; the block APIs use the same decoder.

The native demanded reader now admits physical footer, schema, block indexes
and message bytes through the shared pool and uses these owned APIs. Its
Zstandard workspace uses the existing native allocator. Owned batches survive
alignment, queues and native conversion; ordinary Arrow export remains a
separate metadata-lifetime boundary. The old row-based IPC allowance is removed.
An IPC physical record batch remains indivisible; prefix slicing reports the
full decoded row count and records no adaptive decoder completion. Broader
engine/interface acceptance remains separate.

For projected files, `OwnedFileDecoder::read_record_batch_ranges` takes the
complete encapsulated metadata for the block and a caller-owned source for
body bytes. The file adapter checks the block against the held source length.
The decoder checks the prefix, metadata extent, version, declared body length
and the extents of **all** buffers before the first body request. The existing
field traversal requests only the nonempty buffers it consumes. A repeated
projection reuses the decoded array. Short, overlong or failed reads are
errors. The callback receives the batch compression flag so a caller can
keep temporary framed bytes distinct from uncompressed array storage. The
caller retains each selected buffer's byte credit with its owner.

Contiguous and range inputs share the same record batch decoder, projection,
structural reservations, codec controls and validation. A stream still
consumes complete messages and an IPC file still processes its dictionary
index in order. The physical row count of each record batch stays fixed.
An owned batch checks every top-level field length against the record count
before requesting any buffers, even for an empty projection. Nested fields
retain their own lengths. The existing schema admission walk counts dictionary
fields at every depth. File eligibility and decoder reservations share this
count without having to walk the schema again.

The owned decoder also exposes `inspect_record_batch_directory` for
independently indexed file batches. The caller supplies an empty projection
and one byte counter per physical root. The existing checked field traversal
fills those counters from wire lengths, including descendants, variadic
buffers and compression framing. The returned zero-column batch retains
the ordinary schema and array credits. No body callback can load values.
A successful inspection proves the directory structure and row extent.
Payload validity still depends on decoding the selected buffers. The
provider tests reconcile each field total with actual range requests and
reject invalid projections, counter widths and malformed skipped buffers.

The root lock owns shipped dependencies. The separate reviewed
`.github/provider-locks/arrow-ipc.lock` fixes standalone tests at Arrow 59.3.2.
The `formats` provider CI group runs all library tests with `lz4,zstd` and strict
library/test Clippy; all fixtures are generated locally. At the initial ownership revision,
154 library tests and strict library/test Clippy pass with both codecs; the
default build passes 145 tests, without ignored tests. Seven native IPC controls
cover complete values/owners, codecs, dictionary generations, pressure,
cancellation, changed sources, framing, prefixes and small/irreducible physical
units. The broader selected source/ingestion suite passes all 287 tests, and
native Vortex/CLI all-target strict lint passes. Complete engine acceptance
remains separate.

On the current 59.3.2 standalone lock the range and directory checks are
included in 158 library tests with both codecs and 149 with default features. Both sets
passed without ignores, as did strict codec-enabled library and test Clippy.
The [native tests](../../shardloom-vortex/src/universal_format_io/demanded/ipc_tests.rs)
also check actual file ranges, projected and full memory limits, and the
stream control. These are correctness and resource checks.
