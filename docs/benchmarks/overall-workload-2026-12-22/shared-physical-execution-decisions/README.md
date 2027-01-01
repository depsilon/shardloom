# G245 shared physical execution decisions

[Execution results](timings.md) · [All 444 pairs](pairs.csv) ·
[Regressions](comparison.md) · [Cases](cases.csv) ·
[Build and inputs](environment.json) · [Reservations](paired_resources.json) ·
[Untimed controls](controls.json)

**Stopped for review.** All 444 results passed independent verification.
The 111 Parquet SQL-through-Arrow workflows changed by +91.585 ms (+2.11%)
against [G223](../shared-sealed-dimension-matches/README.md).
The recorded performance decision is `drop`. G223 stays the accepted performance reference.
The [architectural decision](../../../architecture/architectural-performance-review-2026-12-30.md#architectural-acceptance)
preserves the integrated implementation for review. [G243](../shared-universal-physical-execution/README.md)
and [G244](../shared-provider-inheritance/README.md) keep their own results.

## Same-build comparison in seconds

| Group | Calls | G223 engine | Build engine | Change | G223 SQL through Arrow | Build SQL through Arrow | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 3.943040 | 4.008301 | +1.66% | 4.341663 | 4.433248 | +2.11% |
| Direct Vortex | 111 | 6.920638 | 7.053283 | +1.92% | 7.437812 | 7.608514 | +2.30% |
| ORC | 111 | 5.356318 | 5.152693 | -3.80% | 5.742514 | 5.557423 | -3.22% |
| Arrow IPC | 111 | 3.400636 | 3.572493 | +5.05% | 3.787801 | 3.993258 | +5.42% |
| All four inputs | 444 | 19.620632 | 19.786770 | +0.85% | 21.309789 | 21.592443 | +1.33% |

The engine is part of collection. For Parquet, the changes in milliseconds
were +65.261 in the engine, +7.454 elsewhere in collection,
+3.164 in declaration and +15.706 in export.
Setup is outside the decision. Each input ran separately.

| Input | TPC-H engine, 22 calls, s | Lower engine, of 111 | Lower workflow, of 111 | Peak bytes at 256 MiB | Peak bytes at 2 GiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 1.552614 | 5 | 4 | 58,935,111 | 387,665,147 |
| Direct Vortex | 2.759714 | 13 | 13 | 16,539,386 | 205,770,696 |
| ORC | 1.943414 | 95 | 88 | 34,221,233 | 347,961,129 |
| Arrow IPC | 1.260746 | 10 | 8 | 32,321,676 | 339,299,036 |

### Parquet by family

| Group | Calls | G223 engine | Build engine | Change | G223 SQL through Arrow | Build SQL through Arrow | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1.506967 | 1.552614 | +3.03% | 1.584897 | 1.635572 | +3.20% |
| Joins | 24 | 0.778502 | 0.811319 | +4.22% | 0.797415 | 0.832325 | +4.38% |
| Grouping | 25 | 0.720451 | 0.750159 | +4.12% | 0.791651 | 0.823265 | +3.99% |
| Top-K | 9 | 0.313676 | 0.325814 | +3.87% | 0.321553 | 0.334536 | +4.04% |
| Wide scans | 4 | 0.299402 | 0.230104 | -23.15% | 0.352007 | 0.284882 | -19.07% |
| Filters | 10 | 0.127425 | 0.132810 | +4.23% | 0.134854 | 0.141178 | +4.69% |
| Lookups | 9 | 0.077309 | 0.081309 | +5.17% | 0.234348 | 0.251115 | +7.15% |
| Distinct | 5 | 0.057969 | 0.060857 | +4.98% | 0.061380 | 0.064550 | +5.16% |
| Sets | 2 | 0.049592 | 0.051317 | +3.48% | 0.051092 | 0.053054 | +3.84% |
| Windows | 1 | 0.011746 | 0.011999 | +2.16% | 0.012466 | 0.012771 | +2.45% |

TPC-H accounted for the largest workflow increase (+50.674 ms).
Wide scans were the only family with a lower workflow total (−67.125 ms).
Only the summed Parquet workflow determines retention. One observation
per call cannot isolate the effect of an individual mechanism.

## What the providers supplied

The [production matrix](../../../architecture/architectural-performance-review-2026-12-30.md#production-entry-points-and-providers)
identifies physical access, validation and ownership. The same operators
can receive different amounts of data. On the independent 22-query
fixtures, 11 queries delivered the same number of input rows across
all four representations. The following totals describe those controls.
They have no clocks. Direct Vortex has no compatibility handoff.

| Input | Rows delivered | Bytes copied | Bytes transferred | Backing bytes | Peak reserved bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 77,411,917 | 103,004,591 | 3,820,292,031 | 3,820,293,583 | 368,795,360 |
| Direct Vortex | 80,376,005 | — | — | — | 203,840,412 |
| ORC | 80,472,401 | 0 | 4,362,253,723 | 4,362,253,723 | 342,576,581 |
| Arrow IPC | 80,472,401 | 2,731,100 | 4,359,506,679 | 4,359,506,679 | 335,983,805 |

The row arrays in `controls.json` follow this table's order. Transfer
counts visible bytes. Backing counts include padding. Both can count
repeated visits. Peak is the largest reservation in a single case.
A ranked IPC file can supply a winning message. A sequential stream
supplies batches. The [independent adapters](../../../architecture/architectural-performance-review-2026-12-30.md#independent-provider-controls)
exercise additional contributions without giving production ORC or
IPC readers original-code access.

A separate generated grouping check verified all 128 decimal results,
return types and execution flags. Its historical assertion of identical
input counts failed on four ORC calls. The [original counts and new
counts](controls.json) show why. A 65-row key column was entirely NULL.
Another input held only two keys, both 42, absent from the qualifying set.
Each left input occupied a single stripe. The new ORC reader excluded
exactly 65 rows in the first case (295 to 230) and two in the second
(244 to 242). Both groupings by key and by bucket saw those reductions.
The new counts match Parquet and Vortex exactly. The other 124 counts
were unchanged. The independent check used the generated keys and the
saved receipts. No scored call was used to resolve this difference.

All 376 generated integer controls matched their prior values. Across
94 Parquet controls, 68 delivered no dense input batch. Reader counters
recorded 337 batches, 12,401,732 rows marked decoded and
165,644,208 data bytes read. Optional metadata and held chunk reuse
can change these counters. Consuming a code directly saves expansion
without proving a reduction in compressed reads. Across all integer
controls, 149 peaks fell and 31 rose. The [mixed-page controls](../../../../shardloom-vortex/src/universal_format_io/demanded/coverage_tests/integer_mixed.rs)
exercise both page versions, cancellation, restart in a fresh request and
dictionary resets. [Join and range controls](../shared-provider-inheritance/README.md#join-and-scheduling-controls)
document the earlier eligibility observations. No new worker profiling ran.

## Untimed writing and delivery

[Generated prices](../shared-provider-inheritance/writer.py) used 65,537
rows per distribution, a 64 MiB grant and Snappy. The [G223 controls](../shared-provider-inheritance/controls.json)
supply the retained writer results. PyArrow checked the physical leaves,
full schema and values. Dense and selective sums and counts agreed.

| Price sample | G245 split groups | G223 bytes | G245 bytes | G223 write peak, bytes | G245 write peak, bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Diverse | 3 of 3 | 419,981 | 97,457 | 10,518,894 | 10,432,742 |
| Eleven values | 0 of 3 | 8,056 | 8,056 | 10,518,894 | 10,517,782 |
| Sparse validity | 0 of 3 | 51,804 | 51,804 | 10,532,158 | 10,517,782 |
| Wide coefficients | 0 of 3 | 544,847 | 544,847 | 10,518,894 | 10,545,430 |
| Diverse then repetitive | 3 of 3 | 25,235 | 31,811 | 10,532,158 | 10,419,478 |
| Repetitive then diverse | 0 of 3 | 408,977 | 408,977 | 10,518,894 | 10,531,046 |

A diverse prefix followed by repeats produced a larger file. The prefix
does not guarantee the later distribution. Five small fixtures checked
empty, single-row, all-NULL and precision 9 and 19 outputs in both Vortex
and Parquet. The [large native and fanout checks](../../../architecture/architectural-performance-review-2026-12-30.md#numeric-writer-evidence-and-one-output-replay)
exercise ingestion and query export separately. Serialized digests can
differ in unused NULL slots. Values and schemas were compared directly.

[Delivery](../shared-provider-inheritance/delivery.py) checked 65,539 rows
for each of six source and compression pairs. Ordinary demand and explicit
requests produced identical streams within each pair. The requests used
two credits on Parquet and ORC. The IPC file supplied addresses alone and
kept ordinary demand. Separate [consumer tests](../../../architecture/architectural-performance-review-2026-12-30.md#producer-and-consumer-delivery)
cover funded directories, text discovery, final acknowledgments and retained
aliases. These checks establish correctness and memory use. The timed workflow
ends at Arrow export. It excludes file writing and streaming delivery.

## Verification

The [frozen procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)
used source `aa01c9dd32e71e1d4bf2621948fb71c8a0df490b` and the
same installed extension and CLI on all four inputs. Each input kept six
sessions, four workers, 2 GiB or 256 MiB, five seconds per call and one
execution of each statement. No warmup, retry, competitor run or profiling.
Each input passed 110 ordinary checks and the exact `monthly_like`
truncating cast check. The saved 109-answer competitor comparison excludes
that cast and Q01. Scored source files and hashes stayed unchanged.

- Formatting, workspace and feature Clippy, 3,453 default workspace
  tests and 37 documentation checks passed.
- The release-feature native library passed 5,905 tests with 42 ignored.
  The debug test linker warned about compact unwind table size.
  The release build succeeded.
- The CLI passed 67 selected unit tests and 2 public workflow tests.
  Window observations passed 57 Rust checks and 14 Python checks.
- The installed package passed 80 binding and workflow tests, 26 join
  tests, five focused checks and one ordered-input matrix. The groups
  overlap. The benchmark harness passed 94 tests.
  These groups include independent correctness fixtures outside the score.

[Static arm64 inspection](../shared-provider-inheritance/arm64.py)
examined the actual release extension. The binary inspection found no `muloti4` symbol.
The decimal function contained 1,444 instructions, including
25 `mul`, 5 `smulh` and 14 `umulh`. The dictionary ranges had
76 instructions without extrema and 93 with them. Static counts cannot establish
execution frequency. All 384 decimal controls matched their
previous results and schemas. No additional arithmetic kernel was justified.

To reproduce the independent checks, use Python 3.13, PyArrow 26.0.1,
the installed builds, a guarded scratch directory and the Xcode command
line tools. From this directory run the following with assertions enabled.

```sh
tools=../shared-provider-inheritance
"$G223_PYTHON" -IB "$tools/writer.py" parent
"$G245_PYTHON" -IB "$tools/writer.py" candidate
"$G245_PYTHON" -IB "$tools/delivery.py"
"$G245_PYTHON" -IB "$tools/arm64.py" "$G245_LIBRARY"
```

`fallback_attempted=false`, `external_engine_invoked=false` and
`claim_gate_status=not_claim_grade`. No public ranking follows.
