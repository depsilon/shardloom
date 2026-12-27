## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014552 | 0.014398 | 0.014585 | 0.014648 |
| Context creation | 0.156423 | 0.156110 | 0.156939 | 0.156934 |
| Registration | 0.000900 | 0.000888 | 0.000894 | 0.000898 |
| Session setup | 0.171874 | 0.171396 | 0.172417 | 0.172479 |
| SQL declaration | 0.042540 | 0.043955 | 0.042354 | 0.042255 |
| Engine execution | 6.436335 | 11.252457 | 9.294545 | 6.019422 |
| Other work inside `collect()` | 0.078459 | 0.193583 | 0.068450 | 0.062129 |
| Public `collect()` | 6.514793 | 11.446039 | 9.362996 | 6.081551 |
| Arrow export | 0.277726 | 0.273053 | 0.271675 | 0.273791 |
| Execution through Arrow | 6.792519 | 11.719092 | 9.634671 | 6.355342 |
| **SQL through Arrow** | 6.835060 | 11.763047 | 9.677026 | 6.397596 |
| **With session setup** | 7.006934 | 11.934443 | 9.849443 | 6.570076 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078614 | 0.445515 | 0.321140 | 0.206070 |
| Filters | 10 | 0.134669 | 0.241077 | 0.186681 | 0.087266 |
| Grouping | 25 | 0.911515 | 1.683223 | 1.455278 | 0.927788 |
| Distinct | 5 | 0.168484 | 0.181778 | 0.201726 | 0.153507 |
| Top-K | 9 | 0.352469 | 1.200255 | 1.128250 | 0.635758 |
| Joins | 24 | 1.330221 | 3.306430 | 1.811295 | 1.250996 |
| Sets | 2 | 0.139725 | 0.155292 | 0.137874 | 0.091243 |
| Windows | 1 | 0.039106 | 0.094784 | 0.040757 | 0.041276 |
| Wide scans | 4 | 0.598235 | 0.000735 | 0.780134 | 0.432452 |
| TPC-H | 22 | 2.683296 | 3.943366 | 3.231410 | 2.193066 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235534 | 0.613660 | 0.474594 | 0.359838 |
| Filters | 10 | 0.142182 | 0.256039 | 0.193440 | 0.093632 |
| Grouping | 25 | 0.978687 | 1.766116 | 1.518946 | 0.991145 |
| Distinct | 5 | 0.172029 | 0.189006 | 0.204821 | 0.156466 |
| Top-K | 9 | 0.360591 | 1.223752 | 1.134984 | 0.641662 |
| Joins | 24 | 1.349524 | 3.342673 | 1.828500 | 1.267392 |
| Sets | 2 | 0.141240 | 0.158147 | 0.139263 | 0.092539 |
| Windows | 1 | 0.039829 | 0.096219 | 0.041428 | 0.041923 |
| Wide scans | 4 | 0.653067 | 0.065030 | 0.832555 | 0.484722 |
| TPC-H | 22 | 2.762376 | 4.052406 | 3.308494 | 2.268278 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014552 | 0.014398 | 0.014585 | 0.014648 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156423 | 0.156110 | 0.156939 | 0.156934 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000888 | 0.000894 | 0.000898 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171874 | 0.171396 | 0.172417 | 0.172479 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037857 | 0.039286 | 0.037667 | 0.037580 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.037144 | 10.722202 | 8.807623 | 5.613514 | — | — | — |
| Other work inside `collect()` | 0.076380 | 0.189301 | 0.066541 | 0.060369 | — | — | — |
| Public `collect()` | 6.113524 | 10.911503 | 8.874164 | 5.673883 | 2.318495 | — | — |
| Arrow export | 0.229679 | 0.223633 | 0.224360 | 0.226218 | 0.214507 | — | — |
| Execution through Arrow | 6.343203 | 11.135137 | 9.098524 | 5.900101 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.381060 | 11.174423 | 9.136191 | 5.937681 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.552934 | 11.345819 | 9.308608 | 6.110161 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014552 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156423 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171874 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037857 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.037144 | — | — | — |
| Other work inside `collect()` | 0.076380 | — | — | — |
| Public `collect()` | 6.113524 | 2.318495 | — | — |
| Arrow export | 0.229679 | 0.214507 | — | — |
| Execution through Arrow | 6.343203 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.381060 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.552934 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.600646 | 0.332927 | 1.267720 | 31.0% |
| Direct joins, outer joins and fanout | 22 | 1.034599 | 0.429731 | 0.604868 | 14.8% |
| Repeated inputs and subqueries | 9 | 0.766941 | 0.192092 | 0.574849 | 14.1% |
| Grouping and DISTINCT | 30 | 1.198481 | 0.638792 | 0.559689 | 13.7% |
| Wide scans | 4 | 0.653067 | 0.204993 | 0.448074 | 11.0% |
| Lookups and filters | 19 | 0.377716 | 0.158682 | 0.219034 | 5.4% |
| Decimal and conditional reductions | 2 | 0.207949 | 0.032820 | 0.175130 | 4.3% |
| Sets | 2 | 0.141240 | 0.036130 | 0.105109 | 2.6% |
| Top-K | 9 | 0.360591 | 0.263112 | 0.097479 | 2.4% |
| Windows | 1 | 0.039829 | 0.004359 | 0.035470 | 0.9% |
| **All common answers** | 109 | 6.381060 | 2.293637 | 4.087422 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.39% | 0.003970 | 2.317601 | 0.019272 | 0.001768 | 2.342611 |
| Joins | 24 | 22.03% | 0.003383 | 1.330221 | 0.014351 | 0.001570 | 1.349524 |
| Grouping | 24 | 14.54% | 0.007627 | 0.878020 | 0.013593 | 0.045212 | 0.944453 |
| Wide scans | 4 | 9.91% | 0.004968 | 0.598235 | 0.004490 | 0.045374 | 0.653067 |
| Top-K | 9 | 5.84% | 0.001143 | 0.352469 | 0.006205 | 0.000775 | 0.360591 |
| Distinct | 5 | 2.79% | 0.000627 | 0.168484 | 0.002597 | 0.000320 | 0.172029 |
| Sets | 2 | 2.31% | 0.000292 | 0.139725 | 0.001104 | 0.000118 | 0.141240 |
| Filters | 10 | 2.23% | 0.001456 | 0.134669 | 0.005438 | 0.000619 | 0.142182 |
| Lookups | 9 | 1.30% | 0.014251 | 0.078614 | 0.008799 | 0.133871 | 0.235534 |
| Windows | 1 | 0.65% | 0.000139 | 0.039106 | 0.000531 | 0.000053 | 0.039829 |
| **All common answers** | 109 | 100.00% | 0.037857 | 6.037144 | 0.076380 | 0.229679 | 6.381060 |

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
| Standard (80) | 3.647697 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.342611 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.390752 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.342611 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.349524 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.944453 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.653067 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.360591 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235534 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172029 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142182 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.141240 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.039829 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.342611 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.095301 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.067799 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.828703 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.390752 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.346129 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.309763 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.901606 | 6.835060 | -0.066546 |
| Including session setup | 7.073161 | 7.006934 | -0.066227 |

**Retain** on the SQL-through-Arrow total.
