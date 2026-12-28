## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014946 | 0.014759 | 0.014715 | 0.014871 |
| Context creation | 0.159202 | 0.158073 | 0.156426 | 0.160332 |
| Registration | 0.000918 | 0.000890 | 0.000894 | 0.000921 |
| Session setup | 0.175066 | 0.173722 | 0.172035 | 0.176124 |
| SQL declaration | 0.042648 | 0.044227 | 0.042490 | 0.042611 |
| Engine execution | 5.454265 | 10.056423 | 7.748206 | 5.036280 |
| Other work inside `collect()` | 0.078734 | 0.194086 | 0.068735 | 0.063335 |
| Public `collect()` | 5.532999 | 10.250509 | 7.816941 | 5.099615 |
| Arrow export | 0.279572 | 0.275698 | 0.281091 | 0.285443 |
| Execution through Arrow | 5.812571 | 10.526206 | 8.098032 | 5.385058 |
| **SQL through Arrow** | 5.855220 | 10.570433 | 8.140522 | 5.427668 |
| **With session setup** | 6.030285 | 10.744155 | 8.312557 | 5.603793 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079195 | 0.442808 | 0.321769 | 0.205103 |
| Filters | 10 | 0.139877 | 0.244462 | 0.170609 | 0.086705 |
| Grouping | 25 | 0.753036 | 1.399866 | 1.157558 | 0.751331 |
| Distinct | 5 | 0.056261 | 0.120917 | 0.059489 | 0.036453 |
| Top-K | 9 | 0.327633 | 1.064329 | 1.056988 | 0.534209 |
| Joins | 24 | 1.282393 | 3.199281 | 1.525407 | 1.168029 |
| Sets | 2 | 0.050636 | 0.073255 | 0.050558 | 0.029915 |
| Windows | 1 | 0.012739 | 0.067948 | 0.013684 | 0.015006 |
| Wide scans | 4 | 0.516732 | 0.000719 | 0.693359 | 0.332674 |
| TPC-H | 22 | 2.235764 | 3.442838 | 2.698784 | 1.876855 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233692 | 0.608314 | 0.474517 | 0.362142 |
| Filters | 10 | 0.147413 | 0.259454 | 0.177377 | 0.093147 |
| Grouping | 25 | 0.823222 | 1.485162 | 1.224149 | 0.819707 |
| Distinct | 5 | 0.059724 | 0.127871 | 0.062509 | 0.039430 |
| Top-K | 9 | 0.335747 | 1.087830 | 1.063664 | 0.540193 |
| Joins | 24 | 1.301619 | 3.235148 | 1.542582 | 1.184454 |
| Sets | 2 | 0.052145 | 0.076050 | 0.051889 | 0.031781 |
| Windows | 1 | 0.013514 | 0.069329 | 0.014323 | 0.015667 |
| Wide scans | 4 | 0.573357 | 0.064900 | 0.748098 | 0.387676 |
| TPC-H | 22 | 2.314788 | 3.556374 | 2.781415 | 1.953471 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014946 | 0.014759 | 0.014715 | 0.014871 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159202 | 0.158073 | 0.156426 | 0.160332 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000918 | 0.000890 | 0.000894 | 0.000921 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175066 | 0.173722 | 0.172035 | 0.176124 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037599 | 0.039477 | 0.037779 | 0.037665 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.067433 | 9.549018 | 7.273278 | 4.666570 | — | — | — |
| Other work inside `collect()` | 0.076565 | 0.189712 | 0.066789 | 0.061428 | — | — | — |
| Public `collect()` | 5.143998 | 9.738730 | 7.340067 | 4.727998 | 2.318495 | — | — |
| Arrow export | 0.231981 | 0.223015 | 0.228770 | 0.237231 | 0.214507 | — | — |
| Execution through Arrow | 5.375980 | 9.961746 | 7.568837 | 4.965229 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.413579 | 10.001222 | 7.606616 | 5.002894 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.588645 | 10.174944 | 7.778651 | 5.179018 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014946 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159202 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000918 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175066 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037599 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.067433 | — | — | — |
| Other work inside `collect()` | 0.076565 | — | — | — |
| Public `collect()` | 5.143998 | 2.318495 | — | — |
| Arrow export | 0.231981 | 0.214507 | — | — |
| Execution through Arrow | 5.375980 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.413579 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.588645 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.357612 | 0.332927 | 1.024685 | 32.8% |
| Direct joins, outer joins and fanout | 22 | 0.990069 | 0.429731 | 0.560338 | 18.0% |
| Repeated inputs and subqueries | 9 | 0.580644 | 0.192092 | 0.388552 | 12.5% |
| Wide scans | 4 | 0.573357 | 0.204993 | 0.368364 | 11.8% |
| Grouping and DISTINCT | 30 | 0.918008 | 0.638792 | 0.279216 | 8.9% |
| Lookups and filters | 19 | 0.381105 | 0.158682 | 0.222423 | 7.1% |
| Decimal and conditional reductions | 2 | 0.211379 | 0.032820 | 0.178560 | 5.7% |
| Top-K | 9 | 0.335747 | 0.263112 | 0.072636 | 2.3% |
| Sets | 2 | 0.052145 | 0.036130 | 0.016015 | 0.5% |
| Windows | 1 | 0.013514 | 0.004359 | 0.009155 | 0.3% |
| **All common answers** | 109 | 5.413579 | 2.293637 | 3.119942 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.14% | 0.003981 | 1.882068 | 0.019164 | 0.001792 | 1.907005 |
| Joins | 24 | 25.31% | 0.003307 | 1.282393 | 0.014397 | 0.001521 | 1.301619 |
| Grouping | 24 | 14.21% | 0.007553 | 0.719900 | 0.013630 | 0.048282 | 0.789364 |
| Wide scans | 4 | 10.20% | 0.004876 | 0.516732 | 0.004512 | 0.047237 | 0.573357 |
| Top-K | 9 | 6.47% | 0.001128 | 0.327633 | 0.006228 | 0.000758 | 0.335747 |
| Filters | 10 | 2.76% | 0.001481 | 0.139877 | 0.005431 | 0.000624 | 0.147413 |
| Lookups | 9 | 1.56% | 0.014254 | 0.079195 | 0.008965 | 0.131279 | 0.233692 |
| Distinct | 5 | 1.11% | 0.000595 | 0.056261 | 0.002557 | 0.000311 | 0.059724 |
| Sets | 2 | 1.00% | 0.000270 | 0.050636 | 0.001117 | 0.000121 | 0.052145 |
| Windows | 1 | 0.25% | 0.000155 | 0.012739 | 0.000564 | 0.000056 | 0.013514 |
| **All common answers** | 109 | 100.00% | 0.037599 | 5.067433 | 0.076565 | 0.231981 | 5.413579 |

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
| Standard (80) | 3.163304 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.907005 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.343271 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.907005 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.301619 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.789364 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.573357 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.335747 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233692 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147413 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.059724 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052145 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013514 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.907005 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.045351 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.889273 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.747997 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.343271 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262171 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218512 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.814554 | 5.855220 | 0.040666 |
| Including session setup | 5.989284 | 6.030285 | 0.041001 |

**Drop** on the SQL-through-Arrow total.
