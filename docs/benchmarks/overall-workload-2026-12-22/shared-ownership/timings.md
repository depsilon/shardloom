## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015432 | 0.015687 | 0.015400 | 0.016267 |
| Context creation | 0.169268 | 0.170012 | 0.162630 | 0.187903 |
| Registration | 0.000970 | 0.000943 | 0.000978 | 0.000982 |
| Session setup | 0.185669 | 0.186642 | 0.179008 | 0.205153 |
| SQL declaration | 0.046262 | 0.046978 | 0.045043 | 0.048224 |
| Engine execution | 10.737499 | 19.334903 | 15.043819 | 11.000455 |
| Other work inside `collect()` | 0.084005 | 0.205066 | 0.072765 | 0.094890 |
| Public `collect()` | 10.821505 | 19.539969 | 15.116583 | 11.095345 |
| Arrow export | 0.289630 | 0.286064 | 0.282238 | 0.343915 |
| Execution through Arrow | 11.111135 | 19.826034 | 15.398821 | 11.439259 |
| **SQL through Arrow** | 11.157397 | 19.873012 | 15.443864 | 11.487483 |
| **With session setup** | 11.343067 | 20.059653 | 15.622872 | 11.692636 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.104298 | 0.571381 | 0.675985 | 0.590421 |
| Filters | 10 | 0.138729 | 0.246439 | 0.186354 | 0.100958 |
| Grouping | 25 | 1.214916 | 2.079088 | 1.716390 | 1.298279 |
| Distinct | 5 | 0.176810 | 0.200423 | 0.220448 | 0.174060 |
| Top-K | 9 | 0.601714 | 1.435077 | 1.864761 | 0.886431 |
| Joins | 24 | 1.376913 | 3.418722 | 1.904593 | 1.383489 |
| Sets | 2 | 0.156987 | 0.166104 | 0.142697 | 0.105377 |
| Windows | 1 | 0.042170 | 0.102047 | 0.044377 | 0.047195 |
| Wide scans | 4 | 0.635815 | 0.001067 | 0.804543 | 0.551690 |
| TPC-H | 22 | 6.289146 | 11.114556 | 7.483669 | 5.862555 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.261850 | 0.746698 | 0.828973 | 0.808600 |
| Filters | 10 | 0.146716 | 0.261719 | 0.193158 | 0.109054 |
| Grouping | 25 | 1.289478 | 2.168095 | 1.784953 | 1.370992 |
| Distinct | 5 | 0.180564 | 0.208614 | 0.223853 | 0.177546 |
| Top-K | 9 | 0.610340 | 1.459919 | 1.871906 | 0.893102 |
| Joins | 24 | 1.397794 | 3.457135 | 1.923136 | 1.412284 |
| Sets | 2 | 0.158718 | 0.169202 | 0.144222 | 0.106847 |
| Windows | 1 | 0.043043 | 0.103583 | 0.045095 | 0.047909 |
| Wide scans | 4 | 0.691893 | 0.068348 | 0.860037 | 0.607008 |
| TPC-H | 22 | 6.377001 | 11.229700 | 7.568531 | 5.954141 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015432 | 0.015687 | 0.015400 | 0.016267 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.169268 | 0.170012 | 0.162630 | 0.187903 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000970 | 0.000943 | 0.000978 | 0.000982 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.185669 | 0.186642 | 0.179008 | 0.205153 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041140 | 0.041949 | 0.039842 | 0.042951 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.090195 | 18.563481 | 14.298907 | 10.304419 | — | — | — |
| Other work inside `collect()` | 0.081680 | 0.200480 | 0.070611 | 0.090504 | — | — | — |
| Public `collect()` | 10.171875 | 18.763960 | 14.369518 | 10.394922 | 2.318495 | — | — |
| Arrow export | 0.234887 | 0.234912 | 0.229429 | 0.290978 | 0.214507 | — | — |
| Execution through Arrow | 10.406762 | 18.998872 | 14.598947 | 10.685900 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.447902 | 19.040821 | 14.638789 | 10.728851 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.633572 | 19.227462 | 14.817797 | 10.934004 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015432 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.169268 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000970 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.185669 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041140 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.090195 | — | — | — |
| Other work inside `collect()` | 0.081680 | — | — | — |
| Public `collect()` | 10.171875 | 2.318495 | — | — |
| Arrow export | 0.234887 | 0.214507 | — | — |
| Execution through Arrow | 10.406762 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.447902 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.633572 | 2.863094 | 3.470457 | 3.330499 |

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
| Repeated inputs and subqueries | 9 | 2.656192 | 0.192092 | 2.464100 | 30.2% |
| Selective joins and late payloads | 11 | 2.683999 | 0.332927 | 2.351073 | 28.8% |
| Direct joins, outer joins and fanout | 22 | 1.370913 | 0.429731 | 0.941182 | 11.5% |
| Grouping and DISTINCT | 30 | 1.520063 | 0.638792 | 0.881271 | 10.8% |
| Wide scans | 4 | 0.691893 | 0.204993 | 0.486900 | 6.0% |
| Top-K | 9 | 0.610340 | 0.263112 | 0.347228 | 4.3% |
| Decimal and conditional reductions | 2 | 0.304175 | 0.032820 | 0.271356 | 3.3% |
| Lookups and filters | 19 | 0.408566 | 0.158682 | 0.249884 | 3.1% |
| Sets | 2 | 0.158718 | 0.036130 | 0.122587 | 1.5% |
| Windows | 1 | 0.043043 | 0.004359 | 0.038684 | 0.5% |
| **All common answers** | 109 | 10.447902 | 2.293637 | 8.154265 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 56.26% | 0.004362 | 5.676432 | 0.020124 | 0.001995 | 5.702912 |
| Joins | 24 | 13.65% | 0.003686 | 1.376913 | 0.015475 | 0.001720 | 1.397794 |
| Grouping | 24 | 11.70% | 0.008405 | 1.180326 | 0.014594 | 0.050747 | 1.254073 |
| Wide scans | 4 | 6.30% | 0.005576 | 0.635815 | 0.004794 | 0.045709 | 0.691893 |
| Top-K | 9 | 5.96% | 0.001229 | 0.601714 | 0.006594 | 0.000802 | 0.610340 |
| Distinct | 5 | 1.75% | 0.000690 | 0.176810 | 0.002724 | 0.000340 | 0.180564 |
| Sets | 2 | 1.56% | 0.000304 | 0.156987 | 0.001289 | 0.000138 | 0.158718 |
| Filters | 10 | 1.37% | 0.001636 | 0.138729 | 0.005700 | 0.000651 | 0.146716 |
| Lookups | 9 | 1.03% | 0.015072 | 0.104298 | 0.009771 | 0.132709 | 0.261850 |
| Windows | 1 | 0.42% | 0.000181 | 0.042170 | 0.000616 | 0.000076 | 0.043043 |
| **All common answers** | 109 | 100.00% | 0.041140 | 10.090195 | 0.081680 | 0.234887 | 10.447902 |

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
| TPC-H (21) | 5.702912 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.226130 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.518861 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.702912 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.397794 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.254073 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.691893 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.610340 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.261850 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.180564 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.158718 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.146716 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043043 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.702912 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.354913 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.130808 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 1.029877 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.518861 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.369901 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.340631 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.555496 | 11.157397 | 0.601902 |
| Including session setup | 10.729893 | 11.343067 | 0.613174 |

**Drop** on the SQL-through-Arrow total.
