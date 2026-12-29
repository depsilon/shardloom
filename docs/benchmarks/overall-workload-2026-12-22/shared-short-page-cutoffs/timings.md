## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014630 | 0.014457 | 0.014549 | 0.014644 |
| Context creation | 0.154745 | 0.157087 | 0.157044 | 0.158190 |
| Registration | 0.000880 | 0.000890 | 0.000893 | 0.000895 |
| Session setup | 0.170254 | 0.172435 | 0.172485 | 0.173729 |
| SQL declaration | 0.042643 | 0.044525 | 0.043085 | 0.043413 |
| Engine execution | 4.507986 | 7.838324 | 6.394191 | 3.952632 |
| Other work inside `collect()` | 0.082879 | 0.205386 | 0.074295 | 0.068669 |
| Public `collect()` | 4.590865 | 8.043710 | 6.468485 | 4.021301 |
| Arrow export | 0.268890 | 0.270533 | 0.273135 | 0.282592 |
| Execution through Arrow | 4.859755 | 8.314242 | 6.741620 | 4.303893 |
| **SQL through Arrow** | 4.902397 | 8.358767 | 6.784705 | 4.347306 |
| **With session setup** | 5.072651 | 8.531203 | 6.957191 | 4.521035 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076960 | 0.493210 | 0.321126 | 0.209423 |
| Filters | 10 | 0.126492 | 0.270063 | 0.158355 | 0.081408 |
| Grouping | 25 | 0.710440 | 1.145799 | 1.017449 | 0.674703 |
| Distinct | 5 | 0.058025 | 0.088015 | 0.060092 | 0.038711 |
| Top-K | 9 | 0.311402 | 0.588580 | 0.807456 | 0.304661 |
| Joins | 24 | 0.913316 | 2.111293 | 1.110375 | 0.815142 |
| Sets | 2 | 0.049501 | 0.057366 | 0.048526 | 0.028731 |
| Windows | 1 | 0.011833 | 0.042487 | 0.013596 | 0.014045 |
| Wide scans | 4 | 0.294108 | 0.000727 | 0.449112 | 0.137674 |
| TPC-H | 22 | 1.955910 | 3.040786 | 2.408103 | 1.648133 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.231116 | 0.665733 | 0.477482 | 0.372005 |
| Filters | 10 | 0.133986 | 0.285047 | 0.165075 | 0.087933 |
| Grouping | 25 | 0.779878 | 1.232592 | 1.085933 | 0.743665 |
| Distinct | 5 | 0.061450 | 0.095112 | 0.063130 | 0.041650 |
| Top-K | 9 | 0.319232 | 0.613796 | 0.814195 | 0.310625 |
| Joins | 24 | 0.932249 | 2.146959 | 1.127465 | 0.831406 |
| Sets | 2 | 0.050963 | 0.060335 | 0.049885 | 0.030535 |
| Windows | 1 | 0.012582 | 0.043931 | 0.014249 | 0.014665 |
| Wide scans | 4 | 0.346708 | 0.066595 | 0.501069 | 0.189395 |
| TPC-H | 22 | 2.034233 | 3.148666 | 2.486222 | 1.725427 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014630 | 0.014457 | 0.014549 | 0.014644 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154745 | 0.157087 | 0.157044 | 0.158190 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000880 | 0.000890 | 0.000893 | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170254 | 0.172435 | 0.172485 | 0.173729 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037845 | 0.039693 | 0.038267 | 0.038477 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.204605 | 7.395553 | 6.017337 | 3.663964 | — | — | — |
| Other work inside `collect()` | 0.079770 | 0.199968 | 0.071303 | 0.065793 | — | — | — |
| Public `collect()` | 4.284375 | 7.595522 | 6.088640 | 3.729757 | 2.318495 | — | — |
| Arrow export | 0.222320 | 0.224563 | 0.226098 | 0.234470 | 0.214507 | — | — |
| Execution through Arrow | 4.506696 | 7.820085 | 6.314738 | 3.964226 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.544540 | 7.859778 | 6.353006 | 4.002703 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.714794 | 8.032213 | 6.525491 | 4.176431 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014630 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154745 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000880 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170254 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037845 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.204605 | — | — | — |
| Other work inside `collect()` | 0.079770 | — | — | — |
| Public `collect()` | 4.284375 | 2.318495 | — | — |
| Arrow export | 0.222320 | 0.214507 | — | — |
| Execution through Arrow | 4.506696 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.544540 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.714794 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.183122 | 0.332927 | 0.850195 | 37.8% |
| Repeated inputs and subqueries | 9 | 0.514753 | 0.192092 | 0.322661 | 14.3% |
| Direct joins, outer joins and fanout | 22 | 0.737921 | 0.429731 | 0.308190 | 13.7% |
| Grouping and DISTINCT | 30 | 0.854923 | 0.638792 | 0.216132 | 9.6% |
| Lookups and filters | 19 | 0.365103 | 0.158682 | 0.206421 | 9.2% |
| Wide scans | 4 | 0.346708 | 0.204993 | 0.141715 | 6.3% |
| Decimal and conditional reductions | 2 | 0.159234 | 0.032820 | 0.126414 | 5.6% |
| Top-K | 9 | 0.319232 | 0.263112 | 0.056120 | 2.5% |
| Sets | 2 | 0.050963 | 0.036130 | 0.014832 | 0.7% |
| Windows | 1 | 0.012582 | 0.004359 | 0.008223 | 0.4% |
| **All common answers** | 109 | 4.544540 | 2.293637 | 2.250903 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.09% | 0.003965 | 1.685746 | 0.018803 | 0.001804 | 1.710317 |
| Joins | 24 | 21.72% | 0.003314 | 0.913316 | 0.014086 | 0.001533 | 0.932249 |
| Grouping | 24 | 16.11% | 0.007675 | 0.677223 | 0.014418 | 0.046621 | 0.745937 |
| Top-K | 9 | 7.41% | 0.001085 | 0.311402 | 0.005997 | 0.000747 | 0.319232 |
| Wide scans | 4 | 6.99% | 0.004958 | 0.294108 | 0.005418 | 0.042224 | 0.346708 |
| Filters | 10 | 3.01% | 0.001474 | 0.126492 | 0.005416 | 0.000604 | 0.133986 |
| Lookups | 9 | 1.83% | 0.014347 | 0.076960 | 0.011480 | 0.128330 | 0.231116 |
| Distinct | 5 | 1.38% | 0.000602 | 0.058025 | 0.002524 | 0.000298 | 0.061450 |
| Sets | 2 | 1.18% | 0.000277 | 0.049501 | 0.001078 | 0.000107 | 0.050963 |
| Windows | 1 | 0.28% | 0.000148 | 0.011833 | 0.000550 | 0.000052 | 0.012582 |
| **All common answers** | 109 | 100.00% | 0.037845 | 4.204605 | 0.079770 | 0.222320 | 4.544540 |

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
| Standard (80) | 2.519512 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.710317 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.314711 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.710317 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.932249 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.745937 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.346708 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.319232 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.231116 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.133986 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061450 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.050963 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012582 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.710317 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.832052 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.709569 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.511071 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.314711 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.256273 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.210547 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.914316 | 4.902397 | -0.011919 |
| Including session setup | 5.084745 | 5.072651 | -0.012094 |

**Retain** on the SQL-through-Arrow total.
