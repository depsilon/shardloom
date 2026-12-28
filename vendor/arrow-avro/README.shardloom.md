# ShardLoom Arrow Avro continuation and resource patch

This is the Apache-2.0 `arrow-avro` 60.2.0 registry source from the SHA-256
verified archive recorded in `upstream-provenance.json`. Original license and
NOTICE texts are preserved. The archive lockfile is omitted because the root
workspace lockfile owns dependency resolution; this local package cannot publish.

The November 1 integration adds synchronous OCF next-batch controls capped by
the original positive maximum. Preparing a block validates its complete framing
and exposes the remaining row count before output allocation, without restarting
the decoder or replaying input. Record builders start empty and no longer restore
an unrelated 1024-row allocation on every flush. These allocation changes also
apply to the shared record decoder used by single-object streams; their schema
switching and value semantics are unchanged.

Regression controls reproduce and correct zero-byte record loss, silently
truncated blocks and missing sync validation. Header/block sync assembly now
preserves markers split across input buffers. Count/payload mismatches fail,
including leftover bytes, and synchronous reader errors are terminal.

An optional caller-owned block reservation covers incremental encoded storage,
compressed/decompressed overlap, growth replacement overlap and retained block
buffers. It supports the engine's admitted uncompressed, Deflate and Snappy
routes. Other reserved codecs fail explicitly; ordinary unreserved codec routes
remain available to existing provider callers. Snappy checksum truncation fails
before indexing. Controlled Deflate uses the already pinned miniz_oxide 0.8.9
core with stack-owned state and the credited output as its complete history.
Growth admits encoded/output/replacement overlap; truncated streams and trailing
members fail explicitly. Reader field order frees block bytes before returning
the block credit. Reducing rows cannot split this indivisible storage.

The separate optional `DecoderMemory` factory admits each decoded payload before
allocation. Fallible value, bitmap, offset, decimal and interval builders retain
independent credits through Arrow buffers, clones, slices and reader destruction.
Replacement storage overlaps its old credit. Dictionary values and string-view
descriptors use the same factory; error propagation precedes decoding later
fields. Controlled optional run-end gather is explicitly unsupported; ordinary
uncontrolled provider behavior remains available. This named allocation scope
is not an allocator or RSS bound. Header offsets and metadata bytes now use
the same fallible, independently credited storage; header clones share their
immutable owner and retain credits after reader destruction. Fragmented header
decoder reuse resets the complete initial state, and negative metadata lengths
fail before payload growth.

OCF schema parsing now admits temporary capacity before serde constructs its
buffered forms. The estimate counts source syntax, string bytes, depth,
concrete schema/field widths, map storage and overlapping projection forms.
Retained codec, projection, skipper, decoder and Arrow schema structures use a
separate source-shaped capacity. Named references propagate checked shapes
without expanding the graph during admission; general writer/reader resolution
includes candidate-pair and nested-copy capacity. Controlled expanded depth is
limited to 128 before recursive construction, including shallow JSON containing
a deep chain of named definitions. These bounds are conservative capacities,
not minimum-memory measurements. Raw single-object schema-store parsing and
cache containers remain caller-owned boundaries.

`schema_memory_reservation()` lets callers retain the structure credit with
schemas or batch metadata that outlive the decoder. Record payload credits
remain independent and automatic. The native adapter retains discovery credits
with its file schema and reserves its actual input buffer before construction.
It omits generated reader schemas for identity physical projections. The old
fixed Avro discovery/row envelope is removed; all these owners use the same
native pool. Sixteen native source/ownership controls pass, including operation
under 384 KiB of additional headroom and complete refunds. Whole-engine and
cross-interface acceptance remain separate.

Additional literal regressions reproduce and correct dense-union offsets leaking
across batches, string-view null loss and nested empty-record flush failure.
String views now retain the validated payload without rebuilding a string list;
nested records carry their explicit row count.

The original upstream fixtures are retained under `test/data` and
`test/arrow-testing`, with their Apache license texts and exact source identities
in `upstream-provenance.json`. The original Arrow release 59.3.1 resolves to
`265760646dec646fbdca5d26e4ba9f3c03a6bd91`; its Arrow-testing submodule is
`735ae7128d571398dd798d7ff004adebeb342883`. The original record source matches
the registry archive. Set `ARROW_TEST_DATA` to this package's
`test/arrow-testing/data` when running standalone upstream tests. The admitted
`--no-default-features --features deflate,snappy` library suite passes all 427
tests with none ignored or filtered. The complete optional type-feature suite
passes 448 tests, and strict provider/native Clippy passes; these are separate
from remaining engine-wide acceptance. The
`formats` provider CI group uses the committed fixture path and reviewed lock
in `.github/provider-locks/arrow-avro.lock` for this complete suite and strict
library/test lint. Existing provider configurations retain their commands.

The November 8 migration rebases these local corrections onto 59.3.2. Its
standalone deflate/snappy library and strict lint checks pass; earlier optional
type-feature counts above remain historical observations.

A complete raw Deflate stream needs no checksum. For compatibility with
[fastavro 1.13.1](https://github.com/fastavro/fastavro/blob/1.13.1/fastavro/_write_py.py#L343-L350),
the reader also recognizes exactly three suffix bytes when they
match the high 24 bits of the decoded block's Adler-32. This exception
does not change the writer. The reader checks the existing output only for
that length and never inflates another stream. Literal block fixtures cover
a mixed file, truncation, wrong lengths and one-bit damage at each position.

Deflate and Snappy now have one decoder per codec. Supplying a block owner
adds credit checks before allocation or growth. Readers without an owner
apply the same framing and payload checks. The Snappy tests check the
four-byte CRC with both ownership modes. Three optional duration and
run-end tests now encode union tags with the existing signed Avro long
helper. An unsigned byte of 1 represents branch -1 and remains invalid.

The December 19 change groups neighboring omitted fields with the same long
or length-prefixed representation and nullable branch order. Requested fields,
different null orders and other wire types end each group. Selected and omitted
fields reject invalid boolean bytes and out-of-range two-branch union tags.
The reader exposes its admitted `HeaderInfo` with the exact consumed length.
A source holding that file generation may start a new projection at the first
block with the same header. Read-ahead does not change that offset. The source
remains responsible for generation checks, input positioning and accounting.
The existing single-pass decoder and its schema and payload owners still apply.
Literal OCF controls in ShardLoom check projection order, signed extremes,
multibyte tags, malformed values and error termination. Provider controls in
`record_semantics_tests.rs` check grouping boundaries and truncated runs.

Projected and selected 32-bit integers now apply the same width and range
checks. An integer that still has a continuation bit on byte five is invalid,
even when the remaining payload bits are zero. For runs of omitted,
non-nullable longs the cursor may skip several complete values within an
eight-byte word. It stops on a value boundary. Longer encodings, possible
overflow and short buffers use the scalar check. Tests compare both the first
error and cursor position with scalar skipping across every termination mask.

Array and map blocks with a negative item count carry a byte extent
under the [Avro binary encoding](https://avro.apache.org/docs/1.12.0/specification/#arrays).
Avro permits skipping that extent on projection. ShardLoom also checks
omitted boolean bytes, union tags and integer encodings. Both selected
and omitted items therefore use the same bounded cursor. A block must
consume exactly the declared bytes, without reading a following field.
A run of omitted zero-byte items needs only one check. For selected
items the decoder can repeat a length only after proving that the first
item consumed no bytes and every output child stores only a count.
Nulls, fixed values of size zero and records made from them preserve
their lengths across flushes. A nullable tag or a projected writer field
that consumes bytes still needs validation for each item. A null-only
field is nullable in a record, list or map. A tagged union keeps the
nullability of its enclosing field and its original branch schema.
The same checked offset limit applies to selected and skipped runs.
These item blocks are inside a record and do not change OCF scheduling
or checksums.
The array fixture with three one-byte integers now declares three payload
bytes. Its previous length of twelve was inconsistent with the encoding.

The December 19 range admission uses `HeaderInfo::block_extent` to inspect
the start of an OCF block with the existing long and Snappy size decoders.
The result is only a sizing hint for a checked file range. The synchronous
reader retains all block, sync, checksum and record validation.

For Snappy, the provider uses the existing locked `crc32fast` 1.5.0 package
(MIT OR Apache-2.0) in place of `crc` and `crc-catalog`. This shares the
workspace's CRC implementation and its CPU dispatch. Continue checking the
IEEE CRC of the entire uncompressed block before exposing a single field.
Write the same four big-endian bytes. An independent bitwise test checks
short and long blocks, tail lengths, empty input and corrupt checksums.
The original registry manifest and its digest remain in the upstream record.

The synchronous OCF decoder can pass a complete, selected row count to
fixed-width values and row-aligned offsets before the first append. The
hint is bounded by the remaining payload length and the configured batch
size. It does not set the size of strings, list children or union branches.
An optional reservation happens on the first checked append, preserving
field error order. Refusal leaves the ordinary growth rule in place.
Cancellation or a failed allocation remains terminal. The credit belongs
to the resulting buffer through slices and reader destruction. Single-object
streams and callers without optional reservations keep incremental growth.

The synchronous reader can lend a Snappy or Deflate payload from its
input buffer when it has a block reservation and the complete payload
and sync marker are available together. The shared framing decoder
handles split count and size integers. It copies a partial payload
into its credited block even when the only missing bytes belong to
the sync marker. The reader checks sync before decompression and
consumes the input only after the codec returns. The output has its
own reservation through the last batch from that block. Raw blocks,
readers without a reservation and the asynchronous reader still own
their encoded bytes.

The projection cursor can advance over an omitted string, byte array,
variable decimal or map key when a one- or two-byte nonnegative length
and the complete payload fit in the current cursor. Short inputs, wider
or negative lengths use the original byte reader from the same position.
Omitted fields still validate framing, including sized collection bounds.
Selected fields retain their value and type checks.

All local changes are original integration/correctness work. They add no execution
engine or fallback. Physical geometry and shared source
integration are exercised through the workspace's pinned provider graph.

Format reference: [Apache Avro OCF specification](https://avro.apache.org/docs/1.12.0/specification/#object-container-files).

The schema test helper checks the expected JSON fragment without including
schema metadata or the fragment in a failure message. This change only
affects test diagnostics.
