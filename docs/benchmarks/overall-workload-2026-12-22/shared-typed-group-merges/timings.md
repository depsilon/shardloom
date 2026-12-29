## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.016921 | 0.014585 | 0.014710 | 0.014585 |
| Context creation | 0.158480 | 0.157307 | 0.157543 | 0.157017 |
| Registration | 0.000916 | 0.000900 | 0.000891 | 0.000910 |
| Session setup | 0.176317 | 0.172792 | 0.173144 | 0.172512 |
| SQL declaration | 0.043898 | 0.045141 | 0.043719 | 0.043256 |
| Engine execution | 4.703826 | 8.006738 | 6.597202 | 4.095933 |
| Other work inside `collect()` | 0.085002 | 0.206727 | 0.075895 | 0.069487 |
| Public `collect()` | 4.788828 | 8.213465 | 6.673097 | 4.165420 |
| Arrow export | 0.279496 | 0.280167 | 0.281345 | 0.285529 |
| Execution through Arrow | 5.068325 | 8.493633 | 6.954442 | 4.450948 |
| **SQL through Arrow** | 5.112223 | 8.538774 | 6.998162 | 4.494205 |
| **With session setup** | 5.288540 | 8.711566 | 7.171305 | 4.666717 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078801 | 0.476779 | 0.320026 | 0.194129 |
| Filters | 10 | 0.130195 | 0.270469 | 0.160693 | 0.081947 |
| Grouping | 25 | 0.727161 | 1.162492 | 1.042758 | 0.688444 |
| Distinct | 5 | 0.058022 | 0.088222 | 0.062531 | 0.038690 |
| Top-K | 9 | 0.310890 | 0.576232 | 0.809226 | 0.298609 |
| Joins | 24 | 0.938621 | 2.090508 | 1.126271 | 0.833862 |
| Sets | 2 | 0.051207 | 0.056127 | 0.048084 | 0.028961 |
| Windows | 1 | 0.012025 | 0.043175 | 0.013701 | 0.013970 |
| Wide scans | 4 | 0.299769 | 0.000716 | 0.455556 | 0.126169 |
| TPC-H | 22 | 2.097135 | 3.242019 | 2.558356 | 1.791152 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.244325 | 0.652733 | 0.479798 | 0.358806 |
| Filters | 10 | 0.137790 | 0.285259 | 0.167598 | 0.088597 |
| Grouping | 25 | 0.795795 | 1.250422 | 1.111082 | 0.758351 |
| Distinct | 5 | 0.061540 | 0.095340 | 0.065667 | 0.041673 |
| Top-K | 9 | 0.318973 | 0.601376 | 0.816133 | 0.304746 |
| Joins | 24 | 0.957857 | 2.126832 | 1.143829 | 0.850561 |
| Sets | 2 | 0.052837 | 0.059098 | 0.049478 | 0.030808 |
| Windows | 1 | 0.012771 | 0.044656 | 0.014392 | 0.014601 |
| Wide scans | 4 | 0.353104 | 0.069725 | 0.510634 | 0.177709 |
| TPC-H | 22 | 2.177230 | 3.353335 | 2.639550 | 1.868352 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.016921 | 0.014585 | 0.014710 | 0.014585 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158480 | 0.157307 | 0.157543 | 0.157017 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000916 | 0.000900 | 0.000891 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176317 | 0.172792 | 0.173144 | 0.172512 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039097 | 0.040303 | 0.038867 | 0.038476 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.320726 | 7.482792 | 6.135045 | 3.729969 | — | — | — |
| Other work inside `collect()` | 0.081899 | 0.201284 | 0.073006 | 0.066691 | — | — | — |
| Public `collect()` | 4.402625 | 7.684077 | 6.208052 | 3.796660 | 2.318495 | — | — |
| Arrow export | 0.231986 | 0.231599 | 0.231706 | 0.237440 | 0.214507 | — | — |
| Execution through Arrow | 4.634611 | 7.915675 | 6.439757 | 4.034100 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.673709 | 7.955979 | 6.478625 | 4.072577 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.850026 | 8.128771 | 6.651768 | 4.245089 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.016921 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158480 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000916 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176317 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039097 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.320726 | — | — | — |
| Other work inside `collect()` | 0.081899 | — | — | — |
| Public `collect()` | 4.402625 | 2.318495 | — | — |
| Arrow export | 0.231986 | 0.214507 | — | — |
| Execution through Arrow | 4.634611 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.673709 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.850026 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## Where to investigate first

Each common answer contributes one Parquet workflow. The reference is the fastest
eligible local rival on that request. The 256 MiB cases compare with DuckDB and
DataFusion only. Negative gaps count toward the net total. These are whole-query
differences, so a large gap calls for investigation and does not predict the gain.

| Shared work to investigate | Calls | ShardLoom, s | Reference, s | Net gap, s | Share of gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| Selective joins and late payloads | 11 | 1.195828 | 0.332927 | 0.862901 | 36.3% |
| Repeated inputs and subqueries | 9 | 0.522888 | 0.192092 | 0.330796 | 13.9% |
| Direct joins, outer joins and fanout | 22 | 0.757409 | 0.429731 | 0.327678 | 13.8% |
| Grouping and DISTINCT | 30 | 0.870008 | 0.638792 | 0.231217 | 9.7% |
| Lookups and filters | 19 | 0.382115 | 0.158682 | 0.223433 | 9.4% |
| Decimal and conditional reductions | 2 | 0.207775 | 0.032820 | 0.174956 | 7.4% |
| Wide scans | 4 | 0.353104 | 0.204993 | 0.148111 | 6.2% |
| Top-K | 9 | 0.318973 | 0.263112 | 0.055862 | 2.3% |
| Sets | 2 | 0.052837 | 0.036130 | 0.016707 | 0.7% |
| Windows | 1 | 0.012771 | 0.004359 | 0.008412 | 0.4% |
| **All common answers** | 109 | 4.673709 | 2.293637 | 2.380071 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.46% | 0.004120 | 1.748250 | 0.019413 | 0.001894 | 1.773677 |
| Joins | 24 | 21.72% | 0.003371 | 0.938621 | 0.014311 | 0.001554 | 0.957857 |
| Grouping | 24 | 16.04% | 0.007755 | 0.692946 | 0.014793 | 0.045340 | 0.760834 |
| Top-K | 9 | 7.20% | 0.001113 | 0.310890 | 0.006222 | 0.000747 | 0.318973 |
| Wide scans | 4 | 6.94% | 0.005122 | 0.299769 | 0.005489 | 0.042724 | 0.353104 |
| Filters | 10 | 3.01% | 0.001478 | 0.130195 | 0.005501 | 0.000616 | 0.137790 |
| Lookups | 9 | 1.82% | 0.015061 | 0.078801 | 0.011848 | 0.138615 | 0.244325 |
| Distinct | 5 | 1.34% | 0.000627 | 0.058022 | 0.002576 | 0.000316 | 0.061540 |
| Sets | 2 | 1.19% | 0.000302 | 0.051207 | 0.001200 | 0.000128 | 0.052837 |
| Windows | 1 | 0.28% | 0.000149 | 0.012025 | 0.000545 | 0.000052 | 0.012771 |
| **All common answers** | 109 | 100.00% | 0.039097 | 4.320726 | 0.081899 | 0.231986 | 4.673709 |

## Coverage on all 111 cases

| Status | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| pass | 110 | 110 | 110 | 109 |
| semantics | 1 | 1 | 1 | 1 |
| mismatch | 0 | 0 | 0 | 1 |
| error | 0 | 0 | 0 | 0 |
| timeout | 0 | 0 | 0 | 0 |

## Workloads on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 2.580174 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.773677 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.319858 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.773677 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.957857 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.760834 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353104 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.318973 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.244325 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137790 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061540 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052837 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012771 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.773677 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.856355 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.729125 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520726 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.319858 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263300 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.210668 | 0.098949 | 0.128492 | 0.108228 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |

## ShardLoom decision on all 111 verified calls

SQL through Arrow includes the independently checked truncating cast. The cross-engine table above excludes different answers.

| Clock in seconds | Parent | Candidate | Change |
| --- | ---: | ---: | ---: |
| SQL through Arrow | 5.071260 | 5.112223 | 0.040963 |
| Including session setup | 5.241894 | 5.288540 | 0.046647 |

**Drop** on the SQL-through-Arrow total.
