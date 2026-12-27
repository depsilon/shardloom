## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014637 | 0.014517 | 0.014559 | 0.014632 |
| Context creation | 0.156021 | 0.155572 | 0.155865 | 0.156321 |
| Registration | 0.000897 | 0.000896 | 0.000894 | 0.000891 |
| Session setup | 0.171555 | 0.170984 | 0.171317 | 0.171845 |
| SQL declaration | 0.042628 | 0.043853 | 0.041985 | 0.042114 |
| Engine execution | 6.504841 | 11.177895 | 9.412148 | 6.131203 |
| Other work inside `collect()` | 0.077959 | 0.193289 | 0.067896 | 0.062203 |
| Public `collect()` | 6.582800 | 11.371184 | 9.480044 | 6.193406 |
| Arrow export | 0.276178 | 0.272930 | 0.274008 | 0.277293 |
| Execution through Arrow | 6.858978 | 11.644114 | 9.754052 | 6.470699 |
| **SQL through Arrow** | 6.901606 | 11.687967 | 9.796037 | 6.512813 |
| **With session setup** | 7.073161 | 11.858951 | 9.967353 | 6.684658 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077910 | 0.442890 | 0.316228 | 0.205011 |
| Filters | 10 | 0.135284 | 0.242767 | 0.186278 | 0.087789 |
| Grouping | 25 | 0.909984 | 1.669381 | 1.460980 | 0.935870 |
| Distinct | 5 | 0.166747 | 0.180057 | 0.200968 | 0.153568 |
| Top-K | 9 | 0.349119 | 1.177236 | 1.126231 | 0.631519 |
| Joins | 24 | 1.323186 | 3.288946 | 1.822738 | 1.250077 |
| Sets | 2 | 0.143685 | 0.153312 | 0.138172 | 0.090626 |
| Windows | 1 | 0.039247 | 0.095062 | 0.040603 | 0.040437 |
| Wide scans | 4 | 0.598954 | 0.000738 | 0.775312 | 0.434761 |
| TPC-H | 22 | 2.760727 | 3.927506 | 3.344638 | 2.301545 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233353 | 0.611139 | 0.467090 | 0.361586 |
| Filters | 10 | 0.142878 | 0.257752 | 0.193067 | 0.094328 |
| Grouping | 25 | 0.976550 | 1.754595 | 1.525017 | 0.999250 |
| Distinct | 5 | 0.170185 | 0.187286 | 0.203995 | 0.156528 |
| Top-K | 9 | 0.357138 | 1.200832 | 1.132856 | 0.637407 |
| Joins | 24 | 1.342264 | 3.324975 | 1.839736 | 1.266485 |
| Sets | 2 | 0.145187 | 0.156184 | 0.139506 | 0.091914 |
| Windows | 1 | 0.039986 | 0.096467 | 0.041282 | 0.041073 |
| Wide scans | 4 | 0.654158 | 0.064198 | 0.829346 | 0.487662 |
| TPC-H | 22 | 2.839906 | 4.034538 | 3.424142 | 2.376580 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014637 | 0.014517 | 0.014559 | 0.014632 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156021 | 0.155572 | 0.155865 | 0.156321 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000897 | 0.000896 | 0.000894 | 0.000891 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171555 | 0.170984 | 0.171317 | 0.171845 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037871 | 0.039175 | 0.037287 | 0.037399 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.100412 | 10.648650 | 8.925000 | 5.729594 | — | — | — |
| Other work inside `collect()` | 0.075850 | 0.189010 | 0.065959 | 0.060380 | — | — | — |
| Public `collect()` | 6.176261 | 10.837660 | 8.990960 | 5.789974 | 2.318495 | — | — |
| Arrow export | 0.227781 | 0.225331 | 0.224035 | 0.229964 | 0.214507 | — | — |
| Execution through Arrow | 6.404042 | 11.062991 | 9.214994 | 6.019938 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.441913 | 11.102166 | 9.252281 | 6.057337 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.613468 | 11.273151 | 9.423598 | 6.229182 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014637 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156021 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171555 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037871 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.100412 | — | — | — |
| Other work inside `collect()` | 0.075850 | — | — | — |
| Public `collect()` | 6.176261 | 2.318495 | — | — |
| Arrow export | 0.227781 | 0.214507 | — | — |
| Execution through Arrow | 6.404042 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.441913 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.613468 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.573393 | 0.332927 | 1.240466 | 29.9% |
| Repeated inputs and subqueries | 9 | 0.843043 | 0.192092 | 0.650951 | 15.7% |
| Direct joins, outer joins and fanout | 22 | 1.051469 | 0.429731 | 0.621738 | 15.0% |
| Grouping and DISTINCT | 30 | 1.195125 | 0.638792 | 0.556333 | 13.4% |
| Wide scans | 4 | 0.654158 | 0.204993 | 0.449165 | 10.8% |
| Lookups and filters | 19 | 0.376231 | 0.158682 | 0.217548 | 5.2% |
| Decimal and conditional reductions | 2 | 0.206183 | 0.032820 | 0.173364 | 4.2% |
| Sets | 2 | 0.145187 | 0.036130 | 0.109057 | 2.6% |
| Top-K | 9 | 0.357138 | 0.263112 | 0.094026 | 2.3% |
| Windows | 1 | 0.039986 | 0.004359 | 0.035627 | 0.9% |
| **All common answers** | 109 | 6.441913 | 2.293637 | 4.148276 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.17% | 0.003964 | 2.389831 | 0.018980 | 0.001732 | 2.414507 |
| Joins | 24 | 21.69% | 0.003353 | 1.323186 | 0.014222 | 0.001503 | 1.342264 |
| Grouping | 24 | 14.37% | 0.007621 | 0.876450 | 0.013526 | 0.044660 | 0.942257 |
| Wide scans | 4 | 9.82% | 0.004962 | 0.598954 | 0.004518 | 0.045725 | 0.654158 |
| Top-K | 9 | 5.72% | 0.001119 | 0.349119 | 0.006154 | 0.000746 | 0.357138 |
| Distinct | 5 | 2.73% | 0.000616 | 0.166747 | 0.002536 | 0.000286 | 0.170185 |
| Sets | 2 | 2.36% | 0.000273 | 0.143685 | 0.001113 | 0.000116 | 0.145187 |
| Filters | 10 | 2.22% | 0.001511 | 0.135284 | 0.005464 | 0.000619 | 0.142878 |
| Lookups | 9 | 1.28% | 0.014306 | 0.077910 | 0.008795 | 0.132342 | 0.233353 |
| Windows | 1 | 0.64% | 0.000146 | 0.039247 | 0.000543 | 0.000050 | 0.039986 |
| **All common answers** | 109 | 100.00% | 0.037871 | 6.100412 | 0.075850 | 0.227781 | 6.441913 |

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
| Standard (80) | 3.633545 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.414507 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.393862 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.414507 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.342264 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.942257 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.654158 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.357138 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233353 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.170185 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.145187 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142878 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039986 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.414507 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.089837 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.058768 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.830232 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.393862 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.344833 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.309873 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.199101 | 6.901606 | -0.297495 |
| Including session setup | 7.375015 | 7.073161 | -0.301854 |

**Retain** on the SQL-through-Arrow total.
