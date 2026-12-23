## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014611 | 0.014570 | 0.014528 | 0.014600 |
| Context creation | 0.154756 | 0.155282 | 0.155490 | 0.154920 |
| Registration | 0.000901 | 0.000901 | 0.000896 | 0.000905 |
| Session setup | 0.170269 | 0.170753 | 0.170914 | 0.170426 |
| SQL declaration | 0.042542 | 0.044473 | 0.042665 | 0.042700 |
| Engine execution | 16.286722 | 23.002066 | 20.218958 | 15.278282 |
| Other work inside `collect()` | 0.077674 | 0.194161 | 0.067889 | 0.062368 |
| Public `collect()` | 16.364396 | 23.196227 | 20.286847 | 15.340649 |
| Arrow export | 0.269774 | 0.264703 | 0.267725 | 0.272834 |
| Execution through Arrow | 16.634170 | 23.460931 | 20.554572 | 15.613483 |
| **SQL through Arrow** | 16.676712 | 23.505404 | 20.597237 | 15.656183 |
| **With session setup** | 16.846980 | 23.676157 | 20.768151 | 15.826608 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.095360 | 0.551766 | 0.648162 | 0.246632 |
| Filters | 10 | 0.132105 | 0.241373 | 0.186602 | 0.085597 |
| Grouping | 25 | 2.001998 | 2.976159 | 2.729816 | 2.042286 |
| Distinct | 5 | 0.542304 | 0.180377 | 0.664610 | 0.533127 |
| Top-K | 9 | 1.108476 | 1.407864 | 1.798775 | 0.814594 |
| Joins | 24 | 2.411692 | 5.034523 | 2.827140 | 2.479143 |
| Sets | 2 | 0.355288 | 0.156561 | 0.337003 | 0.281453 |
| Windows | 1 | 0.039228 | 0.094425 | 0.040687 | 0.042229 |
| Wide scans | 4 | 0.594033 | 0.001091 | 0.768105 | 0.432867 |
| TPC-H | 22 | 9.006236 | 12.357928 | 10.218056 | 8.320354 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.246550 | 0.717239 | 0.796773 | 0.399348 |
| Filters | 10 | 0.139623 | 0.256442 | 0.193331 | 0.092230 |
| Grouping | 25 | 2.068608 | 3.059016 | 2.793772 | 2.105868 |
| Distinct | 5 | 0.545872 | 0.187784 | 0.667748 | 0.536202 |
| Top-K | 9 | 1.116556 | 1.431362 | 1.805511 | 0.820678 |
| Joins | 24 | 2.430516 | 5.070549 | 2.843996 | 2.495578 |
| Sets | 2 | 0.356776 | 0.159430 | 0.338413 | 0.282785 |
| Windows | 1 | 0.039964 | 0.095827 | 0.041324 | 0.042895 |
| Wide scans | 4 | 0.649074 | 0.064890 | 0.822141 | 0.486346 |
| TPC-H | 22 | 9.083170 | 12.462865 | 10.294227 | 8.394252 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014611 | 0.014570 | 0.014528 | 0.014600 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154756 | 0.155282 | 0.155490 | 0.154920 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000901 | 0.000901 | 0.000896 | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170269 | 0.170753 | 0.170914 | 0.170426 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037801 | 0.039838 | 0.038016 | 0.038080 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 15.481368 | 22.054181 | 19.318217 | 14.455007 | — | — | — |
| Other work inside `collect()` | 0.075524 | 0.189873 | 0.065981 | 0.060579 | — | — | — |
| Public `collect()` | 15.556892 | 22.244054 | 19.384198 | 14.515585 | 2.318495 | — | — |
| Arrow export | 0.223989 | 0.219879 | 0.221506 | 0.226792 | 0.214507 | — | — |
| Execution through Arrow | 15.780881 | 22.463933 | 19.605704 | 14.742378 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 15.818682 | 22.503771 | 19.643720 | 14.780457 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 15.988951 | 22.674525 | 19.814634 | 14.950883 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014611 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154756 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170269 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037801 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 15.481368 | — | — | — |
| Other work inside `collect()` | 0.075524 | — | — | — |
| Public `collect()` | 15.556892 | 2.318495 | — | — |
| Arrow export | 0.223989 | 0.214507 | — | — |
| Execution through Arrow | 15.780881 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 15.818682 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 15.988951 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 53.19% | 0.004158 | 8.233970 | 0.019025 | 0.001811 | 8.258963 |
| Joins | 24 | 15.58% | 0.003361 | 2.411692 | 0.013977 | 0.001487 | 2.430516 |
| Grouping | 24 | 12.72% | 0.007620 | 1.968911 | 0.013474 | 0.044781 | 2.034786 |
| Top-K | 9 | 7.16% | 0.001194 | 1.108476 | 0.006168 | 0.000718 | 1.116556 |
| Wide scans | 4 | 3.84% | 0.004954 | 0.594033 | 0.004452 | 0.045635 | 0.649074 |
| Distinct | 5 | 3.50% | 0.000618 | 0.542304 | 0.002608 | 0.000342 | 0.545872 |
| Sets | 2 | 2.29% | 0.000273 | 0.355288 | 0.001087 | 0.000128 | 0.356776 |
| Filters | 10 | 0.85% | 0.001513 | 0.132105 | 0.005386 | 0.000619 | 0.139623 |
| Lookups | 9 | 0.62% | 0.013968 | 0.095360 | 0.008807 | 0.128415 | 0.246550 |
| Windows | 1 | 0.25% | 0.000142 | 0.039228 | 0.000540 | 0.000055 | 0.039964 |
| **All common answers** | 109 | 100.00% | 0.037801 | 15.481368 | 0.075524 | 0.223989 | 15.818682 |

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
| TPC-H (21) | 8.258963 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 6.754628 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.805091 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 8.258963 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 2.430516 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.034786 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.116556 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.649074 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.545872 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.356776 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.246550 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139623 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039964 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 8.258963 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 2.198639 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 2.174196 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 1.502031 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.805091 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.440110 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.439652 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 17.942030 | 16.676712 | -1.265318 |
| Including session setup | 18.112845 | 16.846980 | -1.265865 |

**Retain** on the SQL-through-Arrow total.
