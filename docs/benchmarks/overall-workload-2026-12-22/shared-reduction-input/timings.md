## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014752 | 0.015014 | 0.014628 | 0.014768 |
| Context creation | 0.157380 | 0.159729 | 0.156829 | 0.159533 |
| Registration | 0.000906 | 0.000927 | 0.000897 | 0.000896 |
| Session setup | 0.173039 | 0.175670 | 0.172353 | 0.175197 |
| SQL declaration | 0.042954 | 0.044438 | 0.042625 | 0.042589 |
| Engine execution | 5.514863 | 10.199104 | 7.815980 | 5.118533 |
| Other work inside `collect()` | 0.078813 | 0.194268 | 0.068043 | 0.063038 |
| Public `collect()` | 5.593676 | 10.393372 | 7.884023 | 5.181571 |
| Arrow export | 0.283363 | 0.281416 | 0.279302 | 0.283366 |
| Execution through Arrow | 5.877039 | 10.674788 | 8.163325 | 5.464937 |
| **SQL through Arrow** | 5.919993 | 10.719226 | 8.205950 | 5.507526 |
| **With session setup** | 6.093032 | 10.894896 | 8.378303 | 5.682723 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078211 | 0.453880 | 0.318886 | 0.213143 |
| Filters | 10 | 0.139272 | 0.241162 | 0.170773 | 0.086319 |
| Grouping | 25 | 0.765753 | 1.430060 | 1.183245 | 0.770056 |
| Distinct | 5 | 0.056895 | 0.122283 | 0.061128 | 0.037413 |
| Top-K | 9 | 0.333973 | 1.071601 | 1.058556 | 0.527682 |
| Joins | 24 | 1.266632 | 3.251304 | 1.506030 | 1.170510 |
| Sets | 2 | 0.050685 | 0.075730 | 0.050089 | 0.030511 |
| Windows | 1 | 0.011974 | 0.067402 | 0.013615 | 0.014896 |
| Wide scans | 4 | 0.518962 | 0.000731 | 0.692236 | 0.342525 |
| TPC-H | 22 | 2.292506 | 3.484952 | 2.761423 | 1.925478 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234683 | 0.626838 | 0.470055 | 0.369767 |
| Filters | 10 | 0.146815 | 0.256174 | 0.177471 | 0.092841 |
| Grouping | 25 | 0.836474 | 1.514148 | 1.252219 | 0.838319 |
| Distinct | 5 | 0.060424 | 0.129171 | 0.064140 | 0.040322 |
| Top-K | 9 | 0.342235 | 1.095316 | 1.065310 | 0.533761 |
| Joins | 24 | 1.285832 | 3.287287 | 1.523065 | 1.186796 |
| Sets | 2 | 0.052227 | 0.078574 | 0.051379 | 0.032382 |
| Windows | 1 | 0.012676 | 0.068752 | 0.014261 | 0.015522 |
| Wide scans | 4 | 0.574392 | 0.067760 | 0.747029 | 0.395807 |
| TPC-H | 22 | 2.374234 | 3.595206 | 2.841021 | 2.002011 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014752 | 0.015014 | 0.014628 | 0.014768 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157380 | 0.159729 | 0.156829 | 0.159533 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000927 | 0.000897 | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173039 | 0.175670 | 0.172353 | 0.175197 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037977 | 0.039783 | 0.037913 | 0.037631 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.125679 | 9.693895 | 7.347699 | 4.739965 | — | — | — |
| Other work inside `collect()` | 0.076693 | 0.190087 | 0.066110 | 0.061201 | — | — | — |
| Public `collect()` | 5.202372 | 9.883982 | 7.413809 | 4.801166 | 2.318495 | — | — |
| Arrow export | 0.233201 | 0.231353 | 0.229624 | 0.234951 | 0.214507 | — | — |
| Execution through Arrow | 5.435573 | 10.115335 | 7.643433 | 5.036117 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.473550 | 10.155118 | 7.681347 | 5.073748 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.646589 | 10.330788 | 7.853700 | 5.248945 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014752 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157380 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173039 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037977 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.125679 | — | — | — |
| Other work inside `collect()` | 0.076693 | — | — | — |
| Public `collect()` | 5.202372 | 2.318495 | — | — |
| Arrow export | 0.233201 | 0.214507 | — | — |
| Execution through Arrow | 5.435573 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.473550 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.646589 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.363288 | 0.332927 | 1.030362 | 32.4% |
| Direct joins, outer joins and fanout | 22 | 0.989911 | 0.429731 | 0.560180 | 17.6% |
| Repeated inputs and subqueries | 9 | 0.613969 | 0.192092 | 0.421877 | 13.3% |
| Wide scans | 4 | 0.574392 | 0.204993 | 0.369399 | 11.6% |
| Grouping and DISTINCT | 30 | 0.932289 | 0.638792 | 0.293498 | 9.2% |
| Lookups and filters | 19 | 0.381498 | 0.158682 | 0.222816 | 7.0% |
| Decimal and conditional reductions | 2 | 0.211063 | 0.032820 | 0.178244 | 5.6% |
| Top-K | 9 | 0.342235 | 0.263112 | 0.079123 | 2.5% |
| Sets | 2 | 0.052227 | 0.036130 | 0.016097 | 0.5% |
| Windows | 1 | 0.012676 | 0.004359 | 0.008317 | 0.3% |
| **All common answers** | 109 | 5.473550 | 2.293637 | 3.179913 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.82% | 0.003995 | 1.938320 | 0.019400 | 0.001811 | 1.963525 |
| Joins | 24 | 24.71% | 0.003339 | 1.266632 | 0.014309 | 0.001552 | 1.285832 |
| Grouping | 24 | 14.26% | 0.007692 | 0.730755 | 0.013739 | 0.048554 | 0.800740 |
| Wide scans | 4 | 10.12% | 0.005071 | 0.518962 | 0.004480 | 0.045879 | 0.574392 |
| Top-K | 9 | 6.52% | 0.001144 | 0.333973 | 0.006362 | 0.000756 | 0.342235 |
| Filters | 10 | 2.72% | 0.001518 | 0.139272 | 0.005404 | 0.000621 | 0.146815 |
| Lookups | 9 | 1.53% | 0.014170 | 0.078211 | 0.008756 | 0.133545 | 0.234683 |
| Distinct | 5 | 1.11% | 0.000628 | 0.056895 | 0.002593 | 0.000308 | 0.060424 |
| Sets | 2 | 0.99% | 0.000285 | 0.050685 | 0.001133 | 0.000123 | 0.052227 |
| Windows | 1 | 0.23% | 0.000135 | 0.011974 | 0.000515 | 0.000052 | 0.012676 |
| **All common answers** | 109 | 100.00% | 0.037977 | 5.125679 | 0.076693 | 0.233201 | 5.473550 |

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
| Standard (80) | 3.164792 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.963525 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.345233 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.963525 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.285832 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.800740 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.574392 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.342235 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234683 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146815 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060424 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052227 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012676 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.963525 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.029297 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.901946 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.753799 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.345233 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260686 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.219063 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.132712 | 5.919993 | -0.212719 |
| Including session setup | 6.310590 | 6.093032 | -0.217558 |

**Retain** on the SQL-through-Arrow total.
