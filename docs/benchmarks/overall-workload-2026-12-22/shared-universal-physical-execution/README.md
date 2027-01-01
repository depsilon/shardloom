# Universal physical execution across providers

[Workflow clocks](timings.md) · [444 paired observations](pairs.csv) ·
[Distribution and regressions](comparison.md) · [Per-query results](cases.csv) ·
[Build and inputs](environment.json) · [Resource checks](paired_resources.json)

**Held for review.** All 444 answers passed. On the 111 Parquet statements,
SQL through Arrow changed by +214.981 ms (+4.95%) against G223. The ordinary
decision rule recorded `drop` because this total increased. Under the
[December 31 instruction](../../../architecture/phased-execution-plan.md#series-3--physical-representation-and-throughput),
the integrated changes stay available for review. G223 remains the accepted
reference for this comparison. This was the first integration. The
[follow-up](../shared-provider-inheritance/README.md) covers the remaining work.
Neither comparison isolates an individual change or establishes repeatability.

## Elapsed seconds on the same 111 statements per input

| Group | Calls | G223 engine | Build engine | Change | G223 SQL through Arrow | Build SQL through Arrow | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 3.943040 | 4.044075 | +2.56% | 4.341663 | 4.556643 | +4.95% |
| Direct Vortex | 111 | 6.920638 | 7.276182 | +5.14% | 7.437812 | 7.927550 | +6.58% |
| ORC | 111 | 5.356318 | 5.526531 | +3.18% | 5.742514 | 6.040271 | +5.19% |
| Arrow IPC | 111 | 3.400636 | 3.951939 | +16.21% | 3.787801 | 4.453151 | +17.57% |
| All four inputs | 444 | 19.620632 | 20.798728 | +6.00% | 21.309789 | 22.977615 | +7.83% |

The four-input sum describes separate executions. Only the Parquet SQL
through Arrow column enters the decision. On Parquet the engine changed
by +101.035 ms. The complete Parquet workflow including six session
setups was 4.760514 s. The engine clock is inside collection.
Setup includes registration, context creation and imports. File preparation and
streaming output are outside the replay.

### Parquet by query family

| Group | Calls | G223 engine | Build engine | Change | G223 SQL through Arrow | Build SQL through Arrow | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1.506967 | 1.560674 | +3.56% | 1.584897 | 1.659671 | +4.72% |
| Joins | 24 | 0.778502 | 0.802900 | +3.13% | 0.797415 | 0.857380 | +7.52% |
| Grouping | 25 | 0.720451 | 0.758140 | +5.23% | 0.791651 | 0.841932 | +6.35% |
| Top-K | 9 | 0.313676 | 0.326767 | +4.17% | 0.321553 | 0.335101 | +4.21% |
| Wide scans | 4 | 0.299402 | 0.248886 | -16.87% | 0.352007 | 0.315966 | -10.24% |
| Filters | 10 | 0.127425 | 0.133254 | +4.57% | 0.134854 | 0.141478 | +4.91% |
| Lookups | 9 | 0.077309 | 0.092309 | +19.40% | 0.234348 | 0.277951 | +18.61% |
| Distinct | 5 | 0.057969 | 0.058679 | +1.22% | 0.061380 | 0.062359 | +1.59% |
| Sets | 2 | 0.049592 | 0.050382 | +1.59% | 0.051092 | 0.051964 | +1.71% |
| Windows | 1 | 0.011746 | 0.012082 | +2.86% | 0.012466 | 0.012841 | +3.01% |

Wide scans were the only Parquet family to improve in aggregate. The
32- and 16-measure workflows saved 32.945 and 19.968 ms. TPC-H added
74.773 ms, joins 59.965 ms and grouping 50.281 ms. Lookups had the
largest relative increase at 18.61%. Only 14 of 111 Parquet workflows
improved. On Arrow IPC those same two wide scans added 60.589 and
67.587 ms. Across all inputs, 76 of 444 workflows improved.

The Parquet increase splits into 101.035 ms in the engine, 45.254 ms
elsewhere in collection, 5.051 ms in declaration and 63.641 ms in
Arrow export. Increases outside the engine account for 53.0% of this
difference. The pass does not isolate a cause. The largest native
reservations on this build were 372,878,963 bytes under the 2 GiB grant
and 58,954,210 bytes under 256 MiB. These count live grants and exclude
untracked process memory.

Each statement contributes once per table. The comparison preserves the
largest individual losses, wins, medians, p95, maximum and geometric mean
by family. Those results describe whole queries. The paired observations
are ordered from the largest workflow increase to the largest decrease.

## Implementation and controls

The [decision map](../../../architecture/architectural-performance-review-2026-12-30.md#universal-execution-contract)
and [completion ledger](../../../architecture/phased-execution-completed-ledger.md#recent-completed-session-ledger)
record the individual proofs and declines. Query semantics stay with the
shared Rust operators. The following controls use generated sources outside
the timing population.

- **Integer execution.** Exact metadata takes precedence. Transient
  dictionary codes and live Vortex arrays use the same checked integer
  state. The mixed cursor control covered 4 labels, 1,028 valid codes
  including 1,025 repetitions, one transition to plain and one plain
  value. It ignored unused extrema and padding and finished at 7,188.
  Each active decoder budgets its own 1,024-index tile and reader
  workspace. A shared 1,024-level buffer is separate from page bytes.
  One native test used 1,043 rows, including two NULL domains, a
  dictionary change and constants. It needed zero additional value
  preparations across compatible bounds and totals, down from four.
- **Input ownership.** All 376 signed-integer controls matched
  at one and four workers. On 94 Parquet calls, dense
  batches fell from 1909 to 337.
  68 calls needed none. On these repeated projections,
  reader-reported data bytes changed from 197987757
  to 165644208 with reuse of held compressed
  regions. Eliminating value expansion alone cannot explain fewer reads.
  Rows marked decoded changed from 12137172
  to 12401732. Peak native reservations
  decreased on 101 controls and increased
  on 37. The largest Parquet reservation
  changed from 64175322 to 65603429
  bytes. All grants held, including the 24 MiB control.
- **Join probes.** A fully sealed, unique general directory with at
  least 1,024 entries can interleave 16 independent signed probes after
  at least 56 of the first 64 real probes match. All three tested ring
  sizes preserved ordering and late errors. Only one of nine renamed
  join controls reached this policy. It interleaved 222,929 of 261,393
  probes. Other cases kept the existing lookup. These counts came
  from a separate development build. No timing here selects a ring size.
- **Scheduling and delivery.** Ordered handoff can trade one pending
  batch for an additional independent region. A single transferable
  reader can overlap a blocking operator when the grant covers the
  blocked sender, pending and consumer owners. An explicit window can
  admit exact held projections on Vortex, Parquet and ORC. The IPC
  control lacked the required directory. Slow sinks, early exit, late
  replacement, incomplete rows and retained slices exercised separate
  acknowledgment, certification and physical release. Ordinary demand
  and the window produced identical bytes for plain and compressed
  consumers. No inference about streaming speed follows from collection.
- **Arithmetic.** Validated operands whose original precisions sum
  to at most 38 can use the full product without narrowing or repeating
  a general overflow check. Both operands are validated, even beside a
  NULL. Other domains keep checked arithmetic. All 384
  independent decimal controls matched the original answers and schemas.
  Peak tracked bytes changed from 6601107
  to 6601107. The release
  extension's arm64 product loop contains one `umulh`, two `madd`
  and one `mul` after the two operand reads. The output magnitude
  check remains. The entire decimal function grew from 942 to 1,444
  static instructions relative to the intermediate G242 build. The
  literal operation still contains 855. These are code sizes and
  instruction choices, without a measured per-row saving.

## Managed storage controls

Each generated file contains 65,537 rows. The writer bound one Snappy
plan from the already admitted first batch. The price field alone
could select byte-stream splitting. The eleven-value discount kept a
dictionary. Both PyArrow and ShardLoom reopened every file. Dense and
filtered totals and counts matched the exact input values.

| Price distribution | Split groups | G223 bytes | Build bytes | Change | G223 read peak, bytes | Build read peak, bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Diverse prices | 3 of 3 | 419981 | 97457 | -76.79% | 10518894 | 10434974 |
| Eleven prices | 0 of 3 | 8056 | 8056 | 0.00% | 10518894 | 10546542 |
| Sparse validity | 0 of 3 | 51804 | 51804 | 0.00% | 10518894 | 10546542 |
| Wide coefficients | 0 of 3 | 544847 | 544847 | 0.00% | 10518894 | 10546542 |
| Diverse, then repetitive | 3 of 3 | 25235 | 31811 | 26.06% | 10518894 | 10434974 |
| Repetitive, then diverse | 0 of 3 | 408977 | 408977 | 0.00% | 10532158 | 10533278 |

The diverse prefix followed by repetition is an adverse case. A fixed
plan cannot predict the later change. No encoding was applied to any
frozen file. These measurements describe size and native reservations.
They establish neither ingest speed nor a break-even number of reads.

## Reproduction and scope

Tested source `3651e9713faf4c71e2653e2a19b6dece73b26a2c` against
[G223](../shared-sealed-dimension-matches/README.md). Use the
[original replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)
and the recorded executable identities. This was one serialized pass,
four workers, unchanged 2 GiB and 256 MiB grants, five seconds per call,
no warmup, retry, or new competitor or CPU study. All four inputs in
the table use the same extension and CLI. The verified truncating
cast is included in all 111 ShardLoom calls per input. The saved rival
comparison has 109 common answers, excluding that cast and Q01. The
capped comparison excludes uncapped Polars.

Formatting, workspace Clippy and 3,453 workspace tests passed. The feature
build passed 2,128 Rust tests, including all 39 new Vortex crate tests.
The CLI passed 66 focused unit tests and two public writer checks.
The installed wheel passed 72 public checks and 26 focused join checks.
All 94 harness tests passed. The 22 separate TPC-H controls completed on
each of four inputs with all no-fallback and reservation checks intact.
The reader-only build and 37 documentation checks passed. Regenerating
the index after the Rust checks changed only the public source hashes.

The two sets of Rust checks overlap. Seven explicitly ignored measurement
tests stayed disabled. Independent replay verified the receipts, source
and input identities, exact answer digests, clocks and native reservations.
`fallback_attempted=false`, `external_engine_invoked=false` and
`claim_gate_status=not_claim_grade`. These are local observations.
