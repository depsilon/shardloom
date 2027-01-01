# Physical execution parity on independent inputs

[Integrated execution](#integrated-execution) records the final Series 4
results. [Provider limits](#what-each-provider-established) separate
tested production paths from independent adapters. [Verification](#integrated-verification)
identifies the builds and checks. The independent inputs are separate from
the [G246 comparison](../../overall-workload-2026-12-22/shared-representation-parity/README.md).

The following sections preserve the earlier control observations.
The integrated tables supersede their Q10 and Q18 join decisions and
correct missing parallel build counts.

## How to read the checks

The [installed runner](../../../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
checked 22 analytical requests and [six operator controls](../../../../benchmarks/traditional_analytics/query_surface/parity_values.py)
on Parquet, direct Vortex, ORC and IPC files. All 112 returned their
expected values. The analytical checks also required equal schemas and
ordered tables across readers. The inputs came from a separate development
corpus. None of the scored statements ran. The observations carry
`fallback_attempted=false`, `external_engine_invoked=false` and
`claim_gate_status=not_claim_grade`.

[Completed work](completed.csv) contains the 112 Series 4A–4B rows and eight
earlier rows to reproduce the two changes in eligibility. The first three
columns identify the installed binding, control and reader. An empty field
means the owner supplied no exact value. Zero is a reported count. An
incomplete structural observation is a lower bound on the structure seen.
The [observation owner](../../../../shardloom-vortex/src/native_physical_observation.rs)
defines the bit sets. They can represent multiple wrappers at once.
Projection counts are decisions. Probe counts distinguish calls, hits
and rows processed by each algorithm. Aggregate counts distinguish
contributions, ordinary updates, local groups, merges and emitted groups.
Never add matches across join stages to the final aggregate population.

For a repeatable development check use the observation-enabled release
wheel and its matching library. Pass `--observed --library FILE --out NEW_FILE`
to the runner. Add `--operators` for generated controls. For analytical
controls supply `--requests`, `--oracle`, `--parquet DIRECTORY` and
each of `--vortex`, `--orc`, `--ipc` with the corresponding directory
and independent eight-file translation receipt. The runner checks source
hashes both before and after execution and refuses a mismatched library.
Each analytical context has four lanes and 2 GiB. The installed artifacts
and development inputs are identified here by SHA-256.

| Input | SHA-256 |
| --- | --- |
| Prior observed library | `eabf69a0d2e7e8c4c0bab3ae67752398e3cc68b7255962df47dfcac5f0b28d2e` |
| 4A–4B observed library | `0dc4b559df0dae6450a49b28320bc1b86bddcedda9649c8086eab6de1163ef15` |
| Complete request set | `08044dcfeb5eba1849eae8f07af5762e7132f001091310e4b4e2b1813f56aaa9` |
| Independent answers | `702c4f71c05939b8c9e26aeed3c1add3e672ed503181b86d88cfcd69f9816506` |
| Operator generator | `36a0dcc54fc59529461f052c477dda017d137d5f5907fc004a9da3c14ddcb20f` |

## Resolved differences

On Q03 the original Vortex carried temporal field had 484 segments
including 12-bit packed storage. The unbound key prevented publication
of a direct plan. All 25,298 rows passed through ordinary joined batches.
The new bounded traversal retains the selected coordinates and underlying
owners. All four readers now deliver 144,965 intermediate matches, 25,298
direct contributions, 485,491 validated cells, 16 direct fact batches, zero
ordinary joined rows and ten final groups. A second installed
[carried-key test](../../../../python/tests/test_native_carried_key_binding.py)
checks a smaller independent population and exercises multiple batches.
The Rust `carried_domains_` tests cover nested views, repeated owners,
validity, late refusal and the charge for large underlying pages.

On Q05 the original Vortex representation excluded 386 probe ranges.
The signed 32-bit owner now supplies the same tagged hash as the wider
key. All 386 passed representation binding and declined interleaving on
the ordinary prefix's hit count. That prefix contributed once. The other
readers reach fewer index probes following their earlier restrictions.
All four produced 5,813 aggregate updates and five groups.

## Remaining differences

These are the earlier controls. See [which joins changed](#which-joins-changed)
and [which builds were counted](#which-builds-were-counted) for the final build.

All 22 shapes agree across readers on direct contributions, ordinary
joined rows, ordinary aggregate input rows and finalized groups. This
equality is specific to these controls. Intermediate work differs.

| Control | First relevant boundary and observed result |
| --- | --- |
| Q02, Q11, Q17, Q21 | A projected measure is outside the direct position contract. Q11 also has a projection refusal on a separate attempt. Q21 uses membership and witness work. Vortex recorded 3,209,351 probe matches across stages versus 186,453 elsewhere. All four produced 3,409 ordinary joined rows and 346 groups. |
| Q04, Q13 | Existing consumers contribute directly under their own contracts. A zero projected-chain count alone would miss this work. |
| Q05, Q07, Q08 | Q05 cannot lend unrestricted positions. Q07 and Q08 lack an eligible direct source. All continue through the existing native join. |
| Q09 | The projection cannot be bound to the direct grouped consumer. Each reader still completed 522,786 index probes. The rolling probe uses a qualifying prefix per range, so physical boundaries can change the pipelined population. |
| Q10 | The projected chain binds. Its fact group fails the group-key proof on 31 batches for every reader. The observed domains include dictionary keys with additional sequence storage on Vortex. The certificate does not identify a single offending dictionary entry. All 93,253 joined rows take ordinary grouping. |
| Q18 | The file chain requires unrestricted positions. Private batches can prepare the intermediate decimal, but a later build owner lacks a complete storage proof. The bounded structural record is incomplete for that owner. Each reader processes 336 ordinary joined rows and 4,881,396 aggregate value rows across the operation. |
| Q19 | The private typed reader establishes complete text validation. The large held build lacks that evidence. Filtering it before validation could suppress a failure on an unmatched row. The file keeps 166,000 build rows, the other readers 5,880. All deliver 101 joined rows. |
| Wide integer sum | The native file completes from its exact footer. ORC supplies 32 exact columns for 32,769 rows. Parquet contributes 1,048,608 original codes including 32 repeated values across four ranges. IPC supplies the typed values. None of these authorizes the same physical operation on another generation. |
| Lookup, wide Top-K | Physical region, directory and selected-row evidence differ. These are the 4A–4B reader controls before extending ranked access. All return the same one and sixteen rows respectively. |
| Duplicate joins, high-cardinality, constrained | The duplicate and constrained cases each return 13 rows. High-cardinality output has 4,096 rows. All four constrained requests stayed below the 32 MiB grant. Reservation peaks include reader and operator ownership. |

See [probe validation](../../../../shardloom-vortex/src/local_primitive_relational_join_probe.rs)
for the distinction between checked typed intake, storage facts and the
bounded text proof. Hidden keys and validation-only fields still count.
The repeated witness requires matching source, keys, operands and order.
The aggregate certificate alone cannot apportion every extra probe between
earlier predicates and witness stages. These totals do not establish that
a reader scanned the source twice.

The `encoded_integer_`, `mixed_signed_widths_`, `decimal_chain_carries_`,
`independent_key_windows_` and `retained_population_` controls exercise
the underlying kernels, declines and owner lifetimes. The independent IPC
key reader is a test adapter. Production IPC still needs its own physical
permissions. Historical G223 and G245 results and the scored decision
rule are unchanged.

## Ranked retrieval

The [fixture](../../../../benchmarks/traditional_analytics/query_surface/parity_ranked_values.py)
computes ordered winners independently, including ties, NULLs, offsets,
hidden fields and computed keys. Run the installed observation control
with `--ranked` in place of `--operators`. Each case opens a fresh session
with four lanes and 256 MiB. Each reader returned all 70 expected tables.
The [record](ranked.csv) includes each case and two earlier Parquet controls.
Zero prior column-coverage hits were allowed. Empty cells mean unavailable.

With 65,536 rows and 64 projected payload fields, four results after
offset three require seven winners. One placement clusters them together.
The other spreads them over seven groups. These counts cover the payload
phase before applying the final offset.

| Input and operation | Clustered rows | Scattered rows | Controls reaching separate payload retrieval out of 70 |
| --- | ---: | ---: | ---: |
| Parquet before short-prefix correction | 8,192 | 57,344 | 52 |
| Parquet selected positions | 7 | 7 | 54 |
| ORC selected positions within priced stripes | 7 | 7 | 32 |
| IPC whole messages with funded directory | 8,192 | 57,344 | 24 |
| Vortex native sort payload | 7 | 7 | 50 |

A small winner count alone cannot establish physical savings. ORC paid
for all projected streams in each winning stripe and for the footer reads
used to price the projections. IPC message boundaries remained indivisible.
Parquet paid for the selected chunks. Vortex reports its own payload
delivery and source reads. All four used ordinary complete projection for
the dense prefix. The selected rows above describe operator input and do
not quantify decompression work.

The earlier library was `4a2a81e79a035a8851b41825c45550934a0e325c8b45940525192b226be2d35c`.
The corrected library at `c08c0e0d9` was
`1cdebf09ac0592538d6e4dd83a91da6a81e24397f5145bba9edb2687b7931336`.
Both used generator SHA-256 `c72ae1c0e39816388be617701e0819e1386c5f440c13239d378a560a43eb760b`.
The corrected library also passed the 112 analytical and operator checks.

The subsequent [decoder checks](../../../../vendor/orc-rust/README.shardloom.md)
cover signed limits, malformed lengths, patch coordinates and discarded
high bits. The [engine regression](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_orc_ranked_tests.rs)
damages a payload run in the last stripe. Reading that field sequentially
and skipping the run before a winner produce the same explicit error.
Neither operation certifies completion. When the stripe contains no winner,
the same request with a shorter prefix reads only the other two payload
stripes and succeeds. Both grants restore the original live reservations.
The [independent message reader](../../../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/message_projection.rs)
is confined to tests. It binds a physical operation through normal preparation
and reaches the shared selection, final source verification and certificate.
A cancelled key phase and a late payload error cannot restart the reader.

## Direct Vortex scan lifecycle

[Scan observations](scans.csv) pair completed relational page tasks with
the file reader's segment, storage and encoded comparison counters. The
installed observation library from `90627bee1` had SHA-256
`62aadd24f6e85a2e116d23c88f9f89d1ec131563e5c608cd085b327eae8b4025`.
It passed the 112 analytical and operator comparisons and the 280 ranked
reads after the signed ORC guards and writer changes. The 22 direct Vortex
requests give the following totals.

| Observation | Count |
| --- | ---: |
| Relational scan preparations | 66 |
| Existing projection bindings reused | 66 |
| Projection bindings constructed in the scan | 0 |
| Existing predicate bindings reused | 21 |
| Predicate bindings constructed in the scan | 14 |
| Completed page tasks | 14,461 |
| Tasks with a predicate | 7,051 |
| Tasks returning no array | 2 |
| Requested rows | 118,054,750 |
| Delivered rows | 79,135,967 |

The two empty tasks occurred in Q11. Q03 reused three projections and
three predicates across 761 tasks. Its largest delivered batch had 4,772
rows. The largest underlying extent visible through those arrays was
8,192 rows. The `output_` columns describe maxima per returned domain
and unions of representation, type, width and validity bits. Physical
buffers hidden by an upstream decoder remain unknown. Q03's 6,193 segment
requests and 3,768 completed storage requests have different units from
the 761 page tasks.

Comparison dispatch includes 242 bit-packed calls over 1,930,428 operands
and 13,800 frame-of-reference calls over 69,552,720 operands. Several
predicates can touch the same row. Neither counter establishes a unique
population. These results show no repeated projection construction per
page that would justify changing the bounded reader lifecycle.

The last six rows cover the operator controls. Three prepared scans
completed 15 page tasks. The wide sum used metadata. Lookup and wide
Top-K used other physical access paths. Their storage reads remain visible
even though those operations issued no relational page tasks.

## Integrated execution

The installed release wheels at `41bd2d2fe` each completed 392 independent
checks. [Analytical and operator work](integrated.csv) covers 22 shapes
and six controls per reader. [Ranked work](selected.csv) adds 70 requests
per reader. The same request, answer and generator hashes apply as above.
The runner verifies the library loaded from each installation and checks
all eight source files per analytical input before and after the requests.
Both builds checked values, schemas, ordering, the three independently
counted join populations and live reservation limits. Only the diagnostic
wheel includes worker observations. Both agree on certified direct rows,
match rows, validated cells, declined batches and ranked payload populations.

| Release library | SHA-256 |
| --- | --- |
| Earlier 4D control | `62aadd24f6e85a2e116d23c88f9f89d1ec131563e5c608cd085b327eae8b4025` |
| 4E with observations | `10dc77e1b5635e7b8341d54fa708d884591c550d2ac55a71d805328525cad8b8` |
| 4E ordinary | `c0dc4c3a2757b06d89820a02451006f5e93f298f9a95a5112f00f19fb5b712df` |

In both files `binding` and `ordinary_build_binding` identify the
observed and ordinary libraries by their first 12 hex digits. The
`prior_` fields are the 4D control. The `ordinary_build_`
fields come from the current ordinary library. They describe a build,
whereas `counts.ordinary_join_rows` counts rows assembled by the native
join. The latter is available only in the diagnostic wheel. Blank stage
pairs mean no input or output was reported for that depth. A zero output
alongside positive input denotes a stage that emitted nothing. Other
empty cells mean the responsible owner supplied no exact quantity.

### Which joins changed

The independent [population calculation](../../../../benchmarks/traditional_analytics/query_surface/parity_join_rows.py)
reads base rows outside execution. It accounts for key multiplicity,
filters and the single membership decision per order. It establishes the
pre-group population separately from the final ordered answer. The
[decision record](../../../architecture/universal-physical-execution-parity-2027-01-01.md#4e-integrated-refusal-review)
describes the physical proofs and the failure controls.

| Shape | 4D direct | 4D assembled | 4E direct | 4E assembled | Output rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q03 | 25,298 | 0 | 25,298 | 0 | 10 |
| Q10 | 0 | 93,253 | 93,253 | 0 | 20 |
| Q18 | 0 | 336 | 336 | 0 | 48 |

Each row applies separately to all four readers. No admitted fact batch
declined and no ordinary join stage processed rows on these three shapes.
Q03 retains the filtered temporal key. On Q10 the dictionary code domain
can be larger than the local gather. All 31 fact batches used their
original coordinates. All readers processed 232,830 intermediate matches
and checked 2,049,146 cells on that shape.

On Q18 the Vortex file exposes a larger initial domain. A restriction
reduces 1,220,000 positions to 5,287. Membership leaves 48 witnesses.
The terminal consumer takes 336 decimal keys in match order, including
repeats. Across stages the file recorded 5,671 matches and 28,691
validated cells. The other three inputs reached the same contributions
from 384 matches and 2,256 validated cells. Charging all intermediate
matches to the final group would overcount this result.

### Completed work on 22 analytical shapes

| Observation | Parquet | Direct Vortex | ORC | IPC |
| --- | ---: | ---: | ---: | ---: |
| Sealed builds | 59 | 59 | 59 | 59 |
| Retained rows across builds | 10,279,709 | 12,335,956 | 10,279,709 | 10,279,709 |
| Direct contributions | 1,409,938 | 1,409,938 | 1,409,938 | 1,409,938 |
| Intermediate direct matches | 1,669,230 | 1,674,517 | 1,669,230 | 1,669,230 |
| Direct validated cells | 5,076,293 | 5,102,728 | 5,076,293 | 5,076,293 |
| Chains declined for representation | 0 | 0 | 0 | 0 |
| Declined fact batches | 0 | 0 | 0 | 0 |
| Assembled joined rows | 646,621 | 646,621 | 646,621 | 646,621 |
| Ordinary aggregate value rows | 10,674,110 | 10,674,110 | 10,674,110 | 10,674,110 |
| Finalized groups across operators | 1,496,255 | 1,496,255 | 1,496,255 | 1,496,255 |
| Equality probes | 2,940,670 | 7,049,984 | 2,940,989 | 2,940,960 |
| Projected decisions | 12 | 12 | 12 | 12 |
| Admitted projections | 3 | 3 | 3 | 3 |

Separate payload retrieval occurred on 54, 50, 32 and 24 of the 70 ranked
checks respectively. The dense cases used complete projections. The
constrained control peaked at 9,758,598 reserved bytes across the two
builds and four readers, within the 32 MiB limit.

### Which builds were counted

The earlier diagnostic build at `1cc249c87` counted direct contributions
correctly but skipped some build completions. The `before_fix_` fields
preserve its two affected counters. Library SHA-256 was
`dc1237408d44f0f805c7341835e2116664e7d64774bde3046fa22d8ec60fdc2e`.
A coordinator supplied with completed positions or ordered marks could
finish an index outside the observed serial seal. The
[common publication point](../../../architecture/universal-physical-execution-parity-2027-01-01.md#completion-of-range-built-indexes)
now records one event after successful construction. The old and corrected
observations differ on Q02, Q03, Q05, Q10 and Q18.

All four readers now agree on the number of sealed builds for **each**
analytical shape, 59 in total per reader. The retained row counter sums
table populations across those seals. It measures neither peak live
ownership nor distinct input rows. A membership summary can hold zero
payload rows. These are all the differing populations in the 22 controls.

| Shape | Builds per reader | Parquet, ORC and IPC each | Vortex | Observed boundary |
| --- | ---: | ---: | ---: | --- |
| Q02 | 8 | 103,703 | 765,259 | Two additional restrictions stay after matching on the held file. |
| Q05 | 5 | 927,272 | 933,923 | Of four restrictions considered, Vortex applied two to the build and kept one after matching. Parquet, ORC and IPC applied three to the build. |
| Q10 | 3 | 139,602 | 139,616 | The ordered range has 14 additional rows. The file keeps a post-match restriction. |
| Q18 | 3 | 4,881,108 | 6,101,060 | The file retains 1,220,000 positions where typed intake qualifies 48 before the join. |
| Q19 | 1 | 5,880 | 166,000 | Unproved text prevents a restriction from crossing the build. |
| Q21 | 4 | 593,305 | 601,259 | Unproved text leaves one build restriction after matching. |

On Q03 each reader reports two seals and 714,407 retained rows.
On Q10 the old records appeared to show an extra ORC build. The
46,324-row difference against Parquet disappears after counting the
range-built owner. None of these completed records can authorize a later
filter or change its order.

### Limits of the result

The [ordinary stages](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate_probe.rs)
report input after each stage's preceding filter and output before a
later filter. Depth zero is terminal. Depth eight combines stages with
eight or more successors. Worker counts merge by depth, so unrelated
chains at the same depth cannot be distinguished by this table alone.

The projected consumer admitted Q03, Q10 and Q18. Its other nine decisions
per reader were four unsupported measures (Q02, Q11, Q17 and Q21), two
sources (Q07 and Q08), two projections (Q09 and a second Q11 attempt) and
one later stage requiring unrestricted positions (Q05). Q04 and Q13 use
other direct consumers. An unsupported measure here still has its native
value consumer.

The stage counts locate the extra work that remains.

* On Q05 each reader produced 185,082 first-stage matches. The next stage
  produced 7,801 rows on the three private readers and 740,515 on the
  held file. The latter kept a restriction after matching because the
  complete-input proof for filtering the build was absent. All four
  chains finished with 5,813 rows.
* Q19 and Q21 require text validation on a large held build. On Q19 the
  file retains 166,000 rows compared with 5,880. Its single stage emitted
  174,578 rows before the final filter, compared with 6,150. Each reader
  supplied 101 joined rows to the consumer. On Q21 the file could move
  three restrictions to the probe against five on checked inputs. Its
  first stage reduced 3,085,049 rows to 128,816. All four reached 62,151
  positions before the terminal stage and produced 3,409 joined rows.
* [Input validation](../../../../shardloom-vortex/src/local_primitive_relational_join_probe.rs)
  distinguishes a safe field from a complete safe scan. Q02, Q07, Q10
  and Q18 record different filter permissions. A finite or decimal
  proof at an original field cannot validate every field of a joined
  input. A reported missing proof does not establish a corrupt value.
* [Membership binding](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
  lets a direct file consumer perform the exact membership check at
  the position stage. On Q04 this took 46,542 positions. The private
  batch readers passed 42,702 positions after earlier membership work.
  Every reader admitted the same 42,702 hits. On Q09 all four examined
  1,306,965 equality probes. Per-range prefixes determine which are
  suitable for interleaving.

An ordinary join still uses the shared sealed index and native operators.
A declined projected consumer is a decision before that operation starts.
Once a physical reader starts, its errors propagate through the request.
The controls prove these populations on the specified representations.
Different evidence for validation, retrieval granularity and grants can
change legal work on another source.

## What each provider established

The production checks use local fixtures. The independent adapters prove
only their test contracts. Each specialization requires the stated evidence
before commitment. Unsupported table forms fail explicitly. External catalog
execution and implicit conversions remain outside this verification.

| Input or boundary | Verified operation | Boundary or refusal |
| --- | --- | --- |
| Direct Vortex and retained arrays | [Native keys](../../../../shardloom-vortex/src/local_primitives/native_relational_match_carry.rs) retain ordered selected, temporal, dictionary and narrow decimal coordinates across joins. Ranked payloads use the native layout. | A late unsupported segment, invalid temporal storage, unproved validity or insufficient credit prevents publication of a prepared key. A selected value proves nothing about unused labels. |
| Parquet | [Exact facts, contributions and recovery](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_integer_facts_tests.rs) cover metadata, original integer IDs, mixed blocks, aliases, NULLs and generation replacement. Disjoint physical chunks can supply selected payloads. | A partial or overlapping population cannot complete an aggregate. An unfunded plan declines before opening. A late broken chunk fails the request. |
| ORC | [Ranked stripes](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_orc_ranked_tests.rs) project physical integer roots. Selected positions are available within paid streams. Exact aggregate facts require complete agreeing statistics. | The cost includes full projected streams, a directory and framing. Unsupported mappings and unpriced projections decline. A malformed skipped run in a winning stripe still fails. |
| Indexed IPC file | [Directory controls](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_indexed_tests.rs) verify paid row coordinates, ordered replay, complete-message payloads and transfer under a live lease. | Message addresses alone cannot prove extent. A prefix, dictionary-bearing file or missing credit can rule out the independent directory. Production IPC declines staged filtering. |
| Independent adapters | The [test message reader](../../../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/message_projection.rs) passes physical binding, cost admission, actual key and payload opening, validation and certification. The integer adapter supplies repeated values over held regions. | Test-only. Neither adapter authorizes original-code reduction for a production IPC or ORC decoder. Cancellation after the second window and late payload failure leave a subsequent independent request usable. |
| IPC stream, Avro | The [complete reader](../../../../shardloom-vortex/src/universal_format_io/demanded/complete_tests.rs) checks framing, admitted header reuse and bounded sequential access. [Avro blocks](../../../../shardloom-vortex/src/universal_format_io/demanded/avro_block_tests.rs) keep the held range and decoder credit. | No implicit message directory for a stream. Framing alone grants neither row selection nor independent payload pricing. |
| CSV, TSV, JSON and JSON Lines | [Text controls](../../../../python/tests/native_text_projection_cases.py) exercise discovery, hidden keys, projection and malformed records across entry points. Complete held discovery can supply extent independently of addressing. | A count hint or provisional framing does not qualify. Invalid discarded fields keep their original validation obligations. |
| Iceberg, Delta and Hudi | [Table tests](../../../../python/tests/test_native_table_binding.py) bind local historical and current snapshots on five surfaces, with partition mapping, visibility, deletes where supported and explicit refusals. | Hudi coverage is copy-on-write. Merge-on-read, unsupported Delta features and unproved snapshot state remain outside the admitted contract. These fixtures do not certify external catalogs. |
| In-memory Arrow and external batches | [Explicit replay](../../../../shardloom-vortex/src/local_primitive_relational_batch_unary_pressure_tests.rs) starts a declared producer once. [Buffer tests](../../../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/retained.rs) verify admission, validity, release and retention through the last slice. | Unknown allocations require a credited copy. A prepared resident view cannot erase one-shot effects. Late undeclared reuse fails without a second producer. |

### Entry points and ownership

The [asymmetric matrix](../../../../python/tests/native_adaptive_resource_cases.py)
used DataFrame, SQL, typed requests, embedded workflows and CLI SQL with
16 MiB and one lane, then 128 MiB and two lanes. For each grant, ten
input representations ran a single-source read, union and join on every
surface. That gives 300 reads. The mixed counterpart has 389 rows and
a disjoint tail against 257 left rows. The 65 common keys retain both
payloads. NULL patterns, physical boundaries and order differ. The SQL
controls substitute either input, exchange the inputs and omit each side.
They compare the actual wrong results to independently constructed rows
and require them to differ from the intended union. The Vortex checks compare source counts
and exact extents. For batch-backed sources the matrix checks file and
source counts plus read bytes or completed field coverage when a
projection is reused.

The mixed Parquet and IPC result went through eight single destinations
per surface and grant, giving 80 writes and reopens. Ten additional
fanouts each produced the result once for Vortex and IPC, adding 20 files.
TSV participates in reads only in this matrix. Independent IPC reopen checks complete
values. Native reopen checks every destination. The matrix's native
session reports zero reserved bytes after release.

The [two-group test](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_selection_tests.rs)
uses two 1,048,576-row dictionary groups. Keeping the key and omitting
it from the output have separate obligations. The
[per-lane test](../../../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/retained.rs)
finds the one-byte admission boundary for a direct consumer and an
ordered consumer, then holds both grants before consuming keys.
[Coverage](../../../../shardloom-vortex/src/universal_format_io/demanded/coverage_tests.rs)
cannot promote a subset to a complete region. A changed generation or
failed operation supplies no reusable proof.

[Requested delivery](../../../../python/tests/test_native_output_window_binding.py)
also runs through SQL, DataFrame, typed and workflow projections.
The producer and actual transport must support the two-credit protocol.
The [observation tests](../../../../python/tests/test_native_output_window_observation.py)
cover a full window, cancellation, deadline, late failure and reuse.
A FIFO acknowledgment releases logical capacity. A retained Arrow alias
continues to hold physical credit. Ordinary collection and a one-shot
producer keep ordinary delivery. The CLI matrix exercises reads and
writes and makes no claim about a new CLI overlap protocol.

## Integrated verification

The [verification procedure](../../../architecture/universal-physical-execution-parity-2027-01-01.md#19-verification-gate--continuous-and-4e)
ran on `41bd2d2fe2cea4aae7b29279349a90f414f48e5e`. The Rust commands
used the lockfile and offline dependency cache. Formatting, workspace and
feature-enabled Clippy, reader-only Clippy and the observation build's
lint checks passed. Test threads were bounded to four or fewer.

| Check | Passed | Scope |
| --- | ---: | --- |
| Workspace, all targets | 3,453 | No failures or ignored tests |
| Native library, `ci-native` | 5,957 | 42 ignored by the test manifest, excluded from the pass count |
| Feature-enabled CLI | 1,452 | Library, binary, preparation, memory, workflow, worker and discovery targets |
| Diagnostic Rust controls | 61 | Worker aggregation, files, output credits and serial and parallel join publication |
| Native diagnostic Python | 173 | Matched library and CLI, required observations and eight suites including table snapshots |
| Streaming observations | 14 | All required cases discovered, none skipped |
| Installed diagnostic wheel | 1 | RETAIL carried keys on all four inputs |
| Installed ordinary wheel | 119 | Five invocations with disjoint selectors, including ordering, joins and external inputs |
| Independent executions per wheel | 392 | 88 analytical, 24 operator and 280 ranked checks, outside scored inputs |
| Offline workload harness | 97 | The original 95 plus two checks for the integrated evidence and supplemental scorecard |
| Repository checks | 37 | All discovered checks passed |
| Licensing and packaging | 8 and 33 | Contribution governance also passed |

The separate writer check used a 64 MiB grant. Six 65,537-row decimal
distributions exercised ordinary dictionary encoding and eligible
byte-stream splitting with Snappy. Independent Parquet reads checked
schema, physical types, codes and complete values. Five edge populations
also exercised native reopen. Output choices remain conditional on the
evidence and grant. The [writer pressure checks](../../../architecture/universal-physical-execution-parity-2027-01-01.md#credited-writer-handoff)
inspect the actual encodings under full, partial and denied grants.

The ordinary wheel delivered 65,539-row projections with each of three
physical sources, two request settings and two IPC output modes. On each
input, ordinary and requested delivery agreed byte for byte within each
mode. Parquet and ORC used two credits on request. Address-only IPC
kept ordinary delivery. Closing the session preserved an exported slice
until the final alias was released. Writer, preparation and delivery
checks were untimed.

| Artifact | Observed SHA-256 | Ordinary SHA-256 |
| --- | --- | --- |
| CLI | `274d3e7c63eb3d55dd7dc4cbd85aa9b73b6279e9e746c220a3a0fa8638851be6` | `c6c36fd9cee6b41696d355358151e770b39166dc7961f32a5e76c256e4377311` |
| Wheel | `d40dd507a044ce9d915e50ef64fc6176d194b6294b717b39cf31c8625620f292` | `2577d22afb1be87bf115d51b3b3314d56f1777fb0db39bd3e9834a273eb5d479` |

The installed native libraries and packaged CLI executables matched
their respective build receipts. The ordinary process rejected the
presence of diagnostic work. No wheel was published.
