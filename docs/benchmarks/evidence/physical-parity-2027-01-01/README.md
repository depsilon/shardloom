# Physical execution parity on independent inputs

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
