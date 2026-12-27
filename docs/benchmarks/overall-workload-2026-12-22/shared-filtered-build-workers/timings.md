## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014720 | 0.014702 | 0.014689 | 0.014833 |
| Context creation | 0.158169 | 0.157104 | 0.156443 | 0.159028 |
| Registration | 0.000906 | 0.000897 | 0.000896 | 0.000914 |
| Session setup | 0.173796 | 0.172702 | 0.172029 | 0.174775 |
| SQL declaration | 0.042598 | 0.043708 | 0.042586 | 0.042351 |
| Engine execution | 6.281238 | 10.950680 | 9.164938 | 5.821711 |
| Other work inside `collect()` | 0.077653 | 0.193036 | 0.067867 | 0.062575 |
| Public `collect()` | 6.358891 | 11.143716 | 9.232804 | 5.884285 |
| Arrow export | 0.278772 | 0.272398 | 0.273251 | 0.279083 |
| Execution through Arrow | 6.637663 | 11.416113 | 9.506055 | 6.163369 |
| **SQL through Arrow** | 6.680262 | 11.459821 | 9.548642 | 6.205719 |
| **With session setup** | 6.854057 | 11.632524 | 9.720670 | 6.380495 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077649 | 0.449126 | 0.321336 | 0.202401 |
| Filters | 10 | 0.134928 | 0.245308 | 0.187550 | 0.087387 |
| Grouping | 25 | 0.908192 | 1.689614 | 1.463685 | 0.932109 |
| Distinct | 5 | 0.169929 | 0.183441 | 0.204789 | 0.155285 |
| Top-K | 9 | 0.352041 | 1.214121 | 1.139532 | 0.632641 |
| Joins | 24 | 1.325712 | 3.271155 | 1.834985 | 1.247791 |
| Sets | 2 | 0.153412 | 0.154807 | 0.139096 | 0.091684 |
| Windows | 1 | 0.041526 | 0.097368 | 0.040598 | 0.043604 |
| Wide scans | 4 | 0.595874 | 0.000744 | 0.786066 | 0.432058 |
| TPC-H | 22 | 2.521977 | 3.644995 | 3.047300 | 1.996750 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.232007 | 0.617542 | 0.472482 | 0.359752 |
| Filters | 10 | 0.142292 | 0.259977 | 0.194340 | 0.093859 |
| Grouping | 25 | 0.977050 | 1.772165 | 1.527917 | 0.996075 |
| Distinct | 5 | 0.173426 | 0.190642 | 0.207890 | 0.158313 |
| Top-K | 9 | 0.359940 | 1.237523 | 1.146255 | 0.638582 |
| Joins | 24 | 1.344689 | 3.306657 | 1.851874 | 1.264307 |
| Sets | 2 | 0.154929 | 0.157601 | 0.140436 | 0.093008 |
| Windows | 1 | 0.042270 | 0.098728 | 0.041254 | 0.044244 |
| Wide scans | 4 | 0.650918 | 0.066194 | 0.839314 | 0.485047 |
| TPC-H | 22 | 2.602740 | 3.752793 | 3.126878 | 2.072533 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014720 | 0.014702 | 0.014689 | 0.014833 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158169 | 0.157104 | 0.156443 | 0.159028 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000897 | 0.000896 | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173796 | 0.172702 | 0.172029 | 0.174775 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037550 | 0.039012 | 0.037787 | 0.037372 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.874244 | 10.426133 | 8.681031 | 5.419339 | — | — | — |
| Other work inside `collect()` | 0.075539 | 0.188792 | 0.065988 | 0.060707 | — | — | — |
| Public `collect()` | 5.949784 | 10.614925 | 8.747019 | 5.480045 | 2.318495 | — | — |
| Arrow export | 0.229186 | 0.225201 | 0.223679 | 0.231248 | 0.214507 | — | — |
| Execution through Arrow | 6.178970 | 10.840126 | 8.970698 | 5.711293 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.216520 | 10.879139 | 9.008485 | 5.748666 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.390316 | 11.051841 | 9.180514 | 5.923441 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014720 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158169 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173796 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037550 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.874244 | — | — | — |
| Other work inside `collect()` | 0.075539 | — | — | — |
| Public `collect()` | 5.949784 | 2.318495 | — | — |
| Arrow export | 0.229186 | 0.214507 | — | — |
| Execution through Arrow | 6.178970 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.216520 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.390316 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.522580 | 0.332927 | 1.189654 | 30.3% |
| Direct joins, outer joins and fanout | 22 | 1.002801 | 0.429731 | 0.573070 | 14.6% |
| Grouping and DISTINCT | 30 | 1.200530 | 0.638792 | 0.561738 | 14.3% |
| Repeated inputs and subqueries | 9 | 0.698702 | 0.192092 | 0.506610 | 12.9% |
| Wide scans | 4 | 0.650918 | 0.204993 | 0.445925 | 11.4% |
| Lookups and filters | 19 | 0.374299 | 0.158682 | 0.215617 | 5.5% |
| Decimal and conditional reductions | 2 | 0.209551 | 0.032820 | 0.176732 | 4.5% |
| Sets | 2 | 0.154929 | 0.036130 | 0.118799 | 3.0% |
| Top-K | 9 | 0.359940 | 0.263112 | 0.096828 | 2.5% |
| Windows | 1 | 0.042270 | 0.004359 | 0.037911 | 1.0% |
| **All common answers** | 109 | 6.216520 | 2.293637 | 3.922883 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.56% | 0.003940 | 2.147527 | 0.019037 | 0.001742 | 2.172247 |
| Joins | 24 | 22.57% | 0.003321 | 1.325712 | 0.014151 | 0.001505 | 1.344689 |
| Grouping | 24 | 14.91% | 0.007670 | 0.875648 | 0.013523 | 0.046961 | 0.943803 |
| Wide scans | 4 | 10.14% | 0.005057 | 0.595874 | 0.004429 | 0.045559 | 0.650918 |
| Top-K | 9 | 5.99% | 0.001067 | 0.352041 | 0.006097 | 0.000735 | 0.359940 |
| Distinct | 5 | 2.89% | 0.000608 | 0.169929 | 0.002568 | 0.000321 | 0.173426 |
| Sets | 2 | 2.61% | 0.000282 | 0.153412 | 0.001108 | 0.000127 | 0.154929 |
| Filters | 10 | 2.30% | 0.001426 | 0.134928 | 0.005346 | 0.000593 | 0.142292 |
| Lookups | 9 | 1.32% | 0.014041 | 0.077649 | 0.008736 | 0.131582 | 0.232007 |
| Windows | 1 | 0.71% | 0.000139 | 0.041526 | 0.000544 | 0.000061 | 0.042270 |
| **All common answers** | 109 | 100.00% | 0.037550 | 5.874244 | 0.075539 | 0.229186 | 6.216520 |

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
| Standard (80) | 3.647053 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.172247 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.397220 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.172247 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.344689 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.943803 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.650918 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.359940 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.232007 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173426 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.154929 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142292 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042270 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.172247 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.090113 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.060456 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.827160 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.397220 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.347538 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.321787 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.681169 | 6.680262 | -0.000907 |
| Including session setup | 6.856189 | 6.854057 | -0.002132 |

**Retain** on the SQL-through-Arrow total.
