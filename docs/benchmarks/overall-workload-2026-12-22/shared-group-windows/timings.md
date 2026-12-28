## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015064 | 0.014603 | 0.014577 | 0.014613 |
| Context creation | 0.161095 | 0.157309 | 0.156800 | 0.158625 |
| Registration | 0.000953 | 0.000904 | 0.000900 | 0.000910 |
| Session setup | 0.177112 | 0.172817 | 0.172277 | 0.174148 |
| SQL declaration | 0.044223 | 0.045325 | 0.043127 | 0.043259 |
| Engine execution | 5.407743 | 8.406386 | 7.541671 | 4.985849 |
| Other work inside `collect()` | 0.086197 | 0.208798 | 0.074625 | 0.069915 |
| Public `collect()` | 5.493940 | 8.615183 | 7.616296 | 5.055764 |
| Arrow export | 0.287560 | 0.279494 | 0.275353 | 0.290498 |
| Execution through Arrow | 5.781500 | 8.894677 | 7.891649 | 5.346262 |
| **SQL through Arrow** | 5.825723 | 8.940002 | 7.934776 | 5.389521 |
| **With session setup** | 6.002835 | 9.112819 | 8.107053 | 5.563669 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078728 | 0.478207 | 0.317977 | 0.215501 |
| Filters | 10 | 0.141059 | 0.278981 | 0.171068 | 0.092919 |
| Grouping | 25 | 0.768242 | 1.202896 | 1.158529 | 0.776376 |
| Distinct | 5 | 0.059894 | 0.088615 | 0.060889 | 0.039022 |
| Top-K | 9 | 0.330263 | 0.585285 | 0.949263 | 0.459243 |
| Joins | 24 | 1.271997 | 2.336104 | 1.519705 | 1.189451 |
| Sets | 2 | 0.051194 | 0.058012 | 0.049070 | 0.030105 |
| Windows | 1 | 0.012147 | 0.043584 | 0.013621 | 0.014531 |
| Wide scans | 4 | 0.535023 | 0.000709 | 0.694042 | 0.342088 |
| TPC-H | 22 | 2.159195 | 3.333990 | 2.607506 | 1.826612 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.241232 | 0.655366 | 0.472588 | 0.378253 |
| Filters | 10 | 0.148639 | 0.294388 | 0.177920 | 0.099562 |
| Grouping | 25 | 0.841125 | 1.291700 | 1.226694 | 0.846091 |
| Distinct | 5 | 0.063381 | 0.095923 | 0.063897 | 0.041969 |
| Top-K | 9 | 0.338323 | 0.610682 | 0.955991 | 0.465298 |
| Joins | 24 | 1.291542 | 2.372637 | 1.537013 | 1.206120 |
| Sets | 2 | 0.052752 | 0.061048 | 0.050419 | 0.032043 |
| Windows | 1 | 0.012909 | 0.045078 | 0.014285 | 0.015209 |
| Wide scans | 4 | 0.594275 | 0.067312 | 0.749135 | 0.398345 |
| TPC-H | 22 | 2.241544 | 3.445868 | 2.686834 | 1.906629 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015064 | 0.014603 | 0.014577 | 0.014613 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161095 | 0.157309 | 0.156800 | 0.158625 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000953 | 0.000904 | 0.000900 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177112 | 0.172817 | 0.172277 | 0.174148 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039273 | 0.040577 | 0.038344 | 0.038212 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.023967 | 7.876498 | 7.071823 | 4.600149 | — | — | — |
| Other work inside `collect()` | 0.083057 | 0.203360 | 0.071711 | 0.066918 | — | — | — |
| Public `collect()` | 5.107024 | 8.079858 | 7.143534 | 4.667067 | 2.318495 | — | — |
| Arrow export | 0.238021 | 0.229816 | 0.227240 | 0.240118 | 0.214507 | — | — |
| Execution through Arrow | 5.345045 | 8.309674 | 7.370774 | 4.907185 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.384318 | 8.350251 | 7.409118 | 4.945397 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.561430 | 8.523068 | 7.581395 | 5.119545 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015064 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161095 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000953 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177112 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039273 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.023967 | — | — | — |
| Other work inside `collect()` | 0.083057 | — | — | — |
| Public `collect()` | 5.107024 | 2.318495 | — | — |
| Arrow export | 0.238021 | 0.214507 | — | — |
| Execution through Arrow | 5.345045 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.384318 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.561430 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.323191 | 0.332927 | 0.990265 | 32.0% |
| Direct joins, outer joins and fanout | 22 | 0.993133 | 0.429731 | 0.563402 | 18.2% |
| Wide scans | 4 | 0.594275 | 0.204993 | 0.389282 | 12.6% |
| Repeated inputs and subqueries | 9 | 0.542611 | 0.192092 | 0.350518 | 11.3% |
| Grouping and DISTINCT | 30 | 0.928781 | 0.638792 | 0.289990 | 9.4% |
| Lookups and filters | 19 | 0.389871 | 0.158682 | 0.231189 | 7.5% |
| Decimal and conditional reductions | 2 | 0.208471 | 0.032820 | 0.175652 | 5.7% |
| Top-K | 9 | 0.338323 | 0.263112 | 0.075212 | 2.4% |
| Sets | 2 | 0.052752 | 0.036130 | 0.016622 | 0.5% |
| Windows | 1 | 0.012909 | 0.004359 | 0.008549 | 0.3% |
| **All common answers** | 109 | 5.384318 | 2.293637 | 3.090681 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.02% | 0.004036 | 1.809664 | 0.019549 | 0.001888 | 1.835137 |
| Joins | 24 | 25.32% | 0.003438 | 1.271997 | 0.014574 | 0.001533 | 1.291542 |
| Grouping | 24 | 14.61% | 0.007793 | 0.733997 | 0.014890 | 0.049447 | 0.806128 |
| Wide scans | 4 | 10.65% | 0.005488 | 0.535023 | 0.005787 | 0.047977 | 0.594275 |
| Top-K | 9 | 6.57% | 0.001108 | 0.330263 | 0.006211 | 0.000742 | 0.338323 |
| Filters | 10 | 2.81% | 0.001505 | 0.141059 | 0.005485 | 0.000591 | 0.148639 |
| Lookups | 9 | 1.57% | 0.014852 | 0.078728 | 0.012279 | 0.135373 | 0.241232 |
| Distinct | 5 | 1.19% | 0.000625 | 0.059894 | 0.002567 | 0.000295 | 0.063381 |
| Sets | 2 | 1.02% | 0.000272 | 0.051194 | 0.001163 | 0.000123 | 0.052752 |
| Windows | 1 | 0.24% | 0.000157 | 0.012147 | 0.000553 | 0.000051 | 0.012909 |
| **All common answers** | 109 | 100.00% | 0.039273 | 5.023967 | 0.083057 | 0.238021 | 5.384318 |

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
| Standard (80) | 3.199738 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.835137 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.349444 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.835137 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.291542 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.806128 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.594275 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.338323 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.241232 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148639 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063381 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052752 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012909 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.835137 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.034736 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.903798 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.771228 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.349444 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.268383 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.221593 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.668800 | 5.825723 | 0.156923 |
| Including session setup | 5.839272 | 6.002835 | 0.163564 |

**Drop** on the SQL-through-Arrow total.
