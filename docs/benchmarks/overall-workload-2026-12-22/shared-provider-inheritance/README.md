# G244 shared execution across providers

[111 statements per input](timings.md) · [444 paired calls](pairs.csv) ·
[Family comparisons and regressions](comparison.md) · [Per-query results](cases.csv) ·
[Inputs and build](environment.json) · [Paired reservations](paired_resources.json)

**Stopped for review.** The final build passed all 444 answer checks.
Against [G223](../shared-sealed-dimension-matches/README.md), the summed
Parquet SQL-through-Arrow time changed by +250.116 ms (+5.76%). The recorded
decision is `drop`. G223 remains the accepted performance reference.
The [December 31 decision](../../../architecture/phased-execution-plan.md#series-3--physical-representation-and-throughput)
preserves the integrated implementation for review regardless of speed.
The [first integration](../shared-universal-physical-execution/README.md)
has its own observations. No individual change has an isolated timing here.

## Same-build results in seconds

| Group | Calls | G223 engine | Build engine | Change | G223 SQL through Arrow | Build SQL through Arrow | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 3.943040 | 4.050079 | +2.71% | 4.341663 | 4.591778 | +5.76% |
| Direct Vortex | 111 | 6.920638 | 7.346934 | +6.16% | 7.437812 | 8.001454 | +7.58% |
| ORC | 111 | 5.356318 | 5.211194 | -2.71% | 5.742514 | 5.740419 | -0.04% |
| Arrow IPC | 111 | 3.400636 | 4.193663 | +23.32% | 3.787801 | 4.737479 | +25.07% |
| All four inputs | 444 | 19.620632 | 20.801870 | +6.02% | 21.309789 | 23.071129 | +8.27% |

Only the Parquet workflow determines the performance decision. Collection
includes engine execution. The engine change was +107.039 ms, the rest
of collection +66.866 ms, declaration +4.742 ms and
Arrow export +71.468 ms. The six session setups bring the
Parquet total to 4.793387 s outside the decision. The four-input total
adds separate executions. No query ran four formats concurrently.

| Input | TPC-H engine, 22 | Other engine, 89 | Faster engine vs G223 out of 111 | Faster workflow vs G223 out of 111 | Engine change vs G243, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 1.599283 | 2.450796 | 25 | 17 | +6.004 |
| Direct Vortex | 2.860213 | 4.486721 | 27 | 22 | +70.752 |
| ORC | 1.988432 | 3.222762 | 83 | 70 | -315.337 |
| Arrow IPC | 1.573162 | 2.620501 | 16 | 15 | +241.724 |

Across the four inputs, 151 engine measurements and
124 complete workflows were lower than G223. The G243 column
shows the change since the first integration on the identical set of
statements. It cannot separate code changes from run-to-run variation.
Maximum native reservations were 372,970,411 bytes under 2 GiB and
58,920,231 bytes under 256 MiB. These are tracked allocations.

### Parquet by family

| Group | Calls | G223 engine | Build engine | Change | G223 SQL through Arrow | Build SQL through Arrow | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1.506967 | 1.599283 | +6.13% | 1.584897 | 1.723716 | +8.76% |
| Joins | 24 | 0.778502 | 0.794221 | +2.02% | 0.797415 | 0.844488 | +5.90% |
| Grouping | 25 | 0.720451 | 0.745842 | +3.52% | 0.791651 | 0.828607 | +4.67% |
| Top-K | 9 | 0.313676 | 0.324460 | +3.44% | 0.321553 | 0.332569 | +3.43% |
| Wide scans | 4 | 0.299402 | 0.243762 | -18.58% | 0.352007 | 0.311770 | -11.43% |
| Filters | 10 | 0.127425 | 0.131871 | +3.49% | 0.134854 | 0.139693 | +3.59% |
| Lookups | 9 | 0.077309 | 0.091692 | +18.60% | 0.234348 | 0.286068 | +22.07% |
| Distinct | 5 | 0.057969 | 0.058063 | +0.16% | 0.061380 | 0.061643 | +0.43% |
| Sets | 2 | 0.049592 | 0.048926 | -1.34% | 0.051092 | 0.050485 | -1.19% |
| Windows | 1 | 0.011746 | 0.011959 | +1.82% | 0.012466 | 0.012739 | +2.19% |

The four wide Parquet scans saved 55.641 ms of engine time. TPC-H
added 92.316 ms. On ORC the other 89 statements saved 154.657 ms while
TPC-H added 9.533 ms. On IPC, TPC-H added 351.828 ms and the other
89 added 441.198 ms, including 161.170 ms across the four wide scans.
All 22 TPC-H statements took longer on IPC. Across all inputs, 290.627 ms
of the 291.787 ms increase in Arrow export occurred in the 24 first
calls. The single pass cannot establish the cause of that difference.

The largest Parquet engine changes in either direction were
`scan_32` (wide, 2,048 MiB, -34.051 ms) and `q18` (tpch, 2,048 MiB, +10.438 ms). For complete workflows
the extremes were `scan_32` (wide, 2,048 MiB, -34.021 ms) and
`q01` (tpch, 2,048 MiB, +19.590 ms). These are whole requests. A request can
include several stages with different eligibility.

## Where inputs still differ

The [decision record](../../../architecture/architectural-performance-review-2026-12-30.md#decisions-for-the-integrated-build)
traces each change to an existing owner and explains when the engine
declines it. [Control data](controls.json) comes from independent fixtures
and static inspection. No control contributed a timing to the tables above.

On independently generated data, all 22 renamed analytical cases used
the same native relational pipeline on each provider. Each case returned
the same number of rows across the four inputs.
Eleven of 22 cases delivered the same scan population across all four
inputs, unchanged from G243. Two examples show why equal semantics can
still entail different physical work.

- Q16 on Parquet examined 830,000 key rows, then decoded payloads for
  257,737 selected positions. All scans combined delivered 266,037 rows
  on Parquet and 831,653 on each of the other inputs.
- Q09 delivered 6,782,270 rows on each input. Compatibility readers
  reported 6,782,245 decoded rows on Parquet and 6,939,385 on ORC and
  IPC. ORC transferred 394,852,567 payload bytes at intake on this case.
  These counters describe different boundaries and cannot be added
  together or converted into elapsed time.

| Provider | G243 rows delivered | G244 rows delivered | G243 copied bytes | G244 copied bytes | G244 transferred bytes | G244 backing bytes | G244 peak bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 77,411,917 | 77,411,917 | 103,004,591 | 103,004,591 | 3,818,276,799 | 3,818,278,351 | 368,811,896 |
| Direct Vortex | 80,376,005 | 80,376,005 | — | — | — | — | 203,963,644 |
| ORC | 80,472,401 | 80,472,401 | 4,362,253,723 | 0 | 4,362,253,723 | 4,362,253,723 | 342,213,349 |
| Arrow IPC | 80,472,401 | 80,472,401 | 2,731,100 | 2,731,100 | 4,359,506,679 | 4,359,506,679 | 335,274,925 |

The ORC decoder kept its existing leases for all 55,738 buffer regions.
This removed 4,362,253,723 bytes of copying at intake in this fixture.
Movement counts the compatibility-to-native boundary. Direct Vortex
bypasses that conversion. Transferred bytes describe visible data.
Backing bytes include padding. Both totals count handoffs and can
include repeated visits. Peak is the maximum live reservation across
the 22 cases per provider. Each used a 2 GiB grant. The arrays in
`delivered_rows` in the control data use the same order as this table.

### Integer blocks, levels and runs

The [mixed-page test](../../../../shardloom-vortex/src/universal_format_io/demanded/coverage_tests/integer_mixed.rs)
cancelled in the second group after one tile. Neither staged input nor
partial results escaped. Repeating the operation with a new token read
exactly two chunks and matched count, sum and referenced extrema.
Both cases used Snappy. Measurements after the retry are in bytes for
the last four columns.

| Page version | Rows | Valid | Labels | Codes | Of which repeated | Plain | Transitions | Read | Scratch | Workspace | Peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| V1 | 8,198 | 7,232 | 128 | 2,052 | 1,926 | 5,180 | 2 | 22,974 | 10,768 | 118,611 | 158,569 |
| V2 | 8,198 | 7,232 | 128 | 2,052 | 1,926 | 5,180 | 2 | 24,494 | 10,768 | 119,409 | 160,127 |

The 2,052 codes contributed without dense value expansion.
Repeated positions are already included in that figure. Plain values
used the same reducer after each transition. The independent native
run-end test used four runs covering 40,000,001 rows under 1 MiB.
The 20,000,000 valid signed values summed to −10,000,000. Retained
aggregate credit stayed constant. Integrity tests also covered bad IDs,
missing or duplicate dictionaries, truncation and unused entries.

All 376 generated integer cases agreed with the retained build at
one and four workers. The 94 Parquet calls included widening projections,
dictionary, mixed, plain, ordered, skewed, all-NULL and restricted-memory
inputs. Dense input batches changed from 1,909 to 337.
68 calls delivered none. Reader-reported data bytes changed from
197,987,757 to 165,751,780 and rows marked decoded from
12,137,172 to 12,443,649. Reusing held compressed chunks
can affect bytes read. Direct code reduction alone avoids value expansion.
Maximum Parquet reservation changed from 64,175,322 to 64,864,994
bytes. Across all 376 calls 102 peaks fell and 39 rose.

### Join and scheduling controls

Earlier, separately instrumented development builds exercised Q03,
Q05, Q07, Q08, Q09, Q10, Q12, Q18 and Q21 on renamed data. Only Q09 used
interleaving. The sealed two-key index retained 35,540 rows. Of
261,393 exact probes, 38,464 ran as ordinary prefixes and
222,929 were interleaved across 601 groups. The index and probe
implementation stayed unchanged from G243. These counts describe the
independent fixture. Scored executions carry no new per-row counters.

The [join controls](../../../../shardloom-vortex/src/local_primitives/native_relational_join_pipeline_tests.rs)
covered skew, a dense prefix followed by misses, invalid late data,
cancellation, retry, duplicate keys, residuals, direct and run indexes.
Forced collisions checked the same order and values with 8, 16 and
32 pending probes. The 16-entry choice has no timing advantage
established here.

The [range controls](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_orc_range_tests.rs)
admitted four ordered tasks under 24 MiB and kept the same projected
scan sequential under 8 MiB. The same bytes yielded the same 32,772
ordered values. Other controls exercised one and two pending batches,
reduction assistance, blocked consumers and cancellation. A separate
[lease test](../../../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/retained.rs)
held one eight-byte slice of a 512-byte payload after intake. The full
payload stayed charged until the last slice was released.

## Newly written data

[Writer checks](writer.py) used 65,537 rows per distribution with the
same 64 MiB grant. The profile used actual decimal coefficients. The
physical decision used the first admitted values and the translated leaf.
Both builds kept Snappy. PyArrow checked the output schema, each physical
encoding, row counts, values and NULLs. ShardLoom reopened the files and
checked dense and filtered sums and counts against generated values.

| Price distribution | G244 split groups | G223 bytes | G244 bytes | Size change | G223 write peak, bytes | G244 write peak, bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Diverse prices | 3 of 3 | 419,981 | 97,457 | -76.79% | 10,518,894 | 10,421,070 |
| Eleven prices | 0 of 3 | 8,056 | 8,056 | 0.00% | 10,518,894 | 10,532,638 |
| Sparse validity | 0 of 3 | 51,804 | 51,804 | 0.00% | 10,532,158 | 10,532,638 |
| Wide coefficients | 0 of 3 | 544,847 | 544,847 | 0.00% | 10,518,894 | 10,519,374 |
| Diverse then repetitive | 3 of 3 | 25,235 | 31,811 | 26.06% | 10,532,158 | 10,421,070 |
| Repetitive then diverse | 0 of 3 | 408,977 | 408,977 | 0.00% | 10,518,894 | 10,519,374 |

The file decision persisted when the distribution changed after row
2,048. The diverse prefix followed by repetition produced a larger file.
Eleven-value discounts retained dictionary encoding throughout. Five
additional fixtures covered empty, one-row and all-NULL inputs and
precision 9 and 19. Both the Parquet and Vortex outputs reopened with
their original values. The [writer tests](../../../../shardloom-vortex/src/local_primitive_columnar_compat_design_tests.rs)
also checked grants, slices, nested leaves and multiple row groups.
The original analytical inputs stayed unchanged. File sizes and peak
reservations do not establish a lifecycle speedup or a break-even read count.

## Delivery through final acknowledgment

[Delivery checks](delivery.py) used 65,539 rows and three projected
columns. Each consumer requested either ordinary delivery or a 4 MiB
window. Plain and LZ4-compressed IPC streams matched byte for byte
between policies for each input and codec. Each reopened result
matched the expected table. A retained slice survived session close.
The final alias release returned the reservation to zero.

| Source | Batches per stream | With explicit request |
| --- | ---: | --- |
| source.arrow | 33 | `ordinary_ineligible` |
| source.orc | 65 | `two_batch_window` |
| source.parquet | 43 | `two_batch_window` |

The IPC file in this fixture did not provide complete bound coordinates.
The [installed binding test](../../../../python/tests/test_native_output_window_binding.py)
also exercised direct Vortex and Zstandard output. A separate width
control requested 1, 64 and 65 outputs. Error tests covered early close,
refusal, deadline expiry with a full window, cancellation with both
slots occupied and subsequent reuse.
On a corrupt last Parquet group, both ordinary and windowed delivery
returned the same prefix and failed before certification. Delivery
and storage checks were untimed by request.

## What the optimized binary does

[Static arm64 inspection](arm64.py) checked 14 symbol ranges in both
release extensions on Apple M5. Thin LTO and one code-generation unit
were already enabled. The recorded instruction counts, selected
opcodes, conditional branches, stack accesses and call-site counts
were identical in the corresponding ranges. The validity pattern
matched six symbols. The script reports the first by address. Counts
describe the selected code only. They cannot identify a hot path or
distinguish a spill from another stack access.

The function for binary decimal operations has 1,444 instructions. In its
bounded product loop, calls at offsets `+0xc7c` and `+0xc9c` read the
operands. The full product uses `umulh`, two `madd` instructions and
`mul` at `+0xcc0` through `+0xccc`. The magnitude comparison follows.
Neither extension exposed a `muloti4` symbol. The literal function had
855 instructions. The sampled dictionary loops had 76 instructions
without extrema and 93 with extrema. A wider SIMD rewrite or a second
decimal specialization would need new evidence of end-to-end benefit.
All 384 decimal controls matched the previous answers and schemas.
Maximum tracked memory remained 6,601,107 bytes.

## Reproduction and scope

The source is `6898b02ed8b56f30091b80241a7cb6da323b7409`. The
[original replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)
used the same inputs, four workers, 2 GiB or 256 MiB, and five seconds
per call. Each input ran 111 statements once in isolation with the
same release CLI and extension. There was no warmup, retry, new
competitor run or worker profiling. Each total includes the verified
truncating cast in `monthly_like`. The 109 answers comparable with
saved rivals exclude that cast and Q01. Existing comparisons under
the memory cap exclude uncapped results.

Formatting, workspace Clippy, 3,453 workspace tests, the
reader build and 37 documentation checks passed. The native library
with release features passed 5,882 tests with 42 ignored. The debug
test linker warned about compact unwind table size. The release
build succeeded. Other checks passed in overlapping groups.

- 31 optimized tests with overflow checks and debug assertions.
- 67 CLI unit checks, 2 public checks and 33 input checks.
- 52 output-window Rust checks and all 14 package observation tests.
- 72 installed-package tests, 26 join tests, 5 additional
  provider tests and 94 harness tests. The separate
  [ordered-input test](../../../../python/tests/test_native_ordered_input_binding.py)
  covered 32 cases on three inputs across the DataFrame, typed relation,
  Python SQL, embedded workflow and CLI SQL entry points, 480 cases in all.

The following independent checks need Python 3.13, PyArrow 26.0.1,
an appropriate installed wheel and a guarded local scratch directory.
Run with assertions enabled. Use the parent wheel for the first
command and the G244 wheel for the next two. The last command needs
the arm64 extension and the Xcode command line tools.

```sh
"$G223_PYTHON" -IB writer.py parent
"$G244_PYTHON" -IB writer.py candidate
"$G244_PYTHON" -IB delivery.py
"$G244_PYTHON" -IB arm64.py "$G244_LIBRARY"
```

The parent writer check used the retained G223 extension in isolation
during development. The executable hashes, generated input hashes,
per-operation peaks and encoded stream digests are recorded in the
control data. The writer hashes cover IPC serialization, which can
differ for logically equal arrays with unused NULL slots. The checks
compare the values and schemas directly.

The [mixed-page test](../../../../shardloom-vortex/src/universal_format_io/demanded/coverage_tests/integer_mixed.rs)
prints its counters with this command from the checkout.

```sh
cargo test --locked -p shardloom-vortex --features release-user-surfaces --lib -- integer_pages_cancel_mid_group_then_retry_mixed_versions_and_resets --nocapture
```

`fallback_attempted=false`, `external_engine_invoked=false` and
`claim_gate_status=not_claim_grade`. The local comparison establishes
neither repeatability nor a public ranking.
