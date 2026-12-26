## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014680 | 0.014726 | 0.014966 | 0.015147 |
| Context creation | 0.158716 | 0.157073 | 0.156673 | 0.160730 |
| Registration | 0.000906 | 0.000898 | 0.000898 | 0.000917 |
| Session setup | 0.174301 | 0.172698 | 0.172537 | 0.176795 |
| SQL declaration | 0.042730 | 0.044299 | 0.042014 | 0.042879 |
| Engine execution | 9.383148 | 16.313340 | 13.637922 | 8.874339 |
| Other work inside `collect()` | 0.077856 | 0.191789 | 0.066891 | 0.061695 |
| Public `collect()` | 9.461004 | 16.505129 | 13.704813 | 8.936033 |
| Arrow export | 0.269843 | 0.270700 | 0.271124 | 0.270084 |
| Execution through Arrow | 9.730846 | 16.775829 | 13.975937 | 9.206118 |
| **SQL through Arrow** | 9.773576 | 16.820128 | 14.017951 | 9.248997 |
| **With session setup** | 9.947878 | 16.992826 | 14.190488 | 9.425792 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099423 | 0.557032 | 0.650305 | 0.260502 |
| Filters | 10 | 0.132873 | 0.244901 | 0.185391 | 0.085966 |
| Grouping | 25 | 1.168334 | 1.968862 | 1.640191 | 1.136020 |
| Distinct | 5 | 0.168100 | 0.185088 | 0.208607 | 0.153461 |
| Top-K | 9 | 0.560641 | 1.400933 | 1.792525 | 0.803797 |
| Joins | 24 | 1.324550 | 3.284667 | 1.836713 | 1.256931 |
| Sets | 2 | 0.147338 | 0.155236 | 0.136890 | 0.090134 |
| Windows | 1 | 0.041313 | 0.096235 | 0.040826 | 0.043972 |
| Wide scans | 4 | 0.598241 | 0.001046 | 0.771229 | 0.442419 |
| TPC-H | 22 | 5.142335 | 8.419340 | 6.375245 | 4.601136 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249241 | 0.722000 | 0.798888 | 0.409430 |
| Filters | 10 | 0.140435 | 0.259452 | 0.192002 | 0.092385 |
| Grouping | 25 | 1.235309 | 2.050845 | 1.703922 | 1.199452 |
| Distinct | 5 | 0.171638 | 0.192384 | 0.211680 | 0.156488 |
| Top-K | 9 | 0.568571 | 1.424230 | 1.799019 | 0.809802 |
| Joins | 24 | 1.343676 | 3.320305 | 1.853275 | 1.273213 |
| Sets | 2 | 0.148810 | 0.158057 | 0.138210 | 0.091356 |
| Windows | 1 | 0.042043 | 0.097642 | 0.041499 | 0.044593 |
| Wide scans | 4 | 0.651915 | 0.066468 | 0.824831 | 0.495535 |
| TPC-H | 22 | 5.221939 | 8.528746 | 6.454624 | 4.676744 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014680 | 0.014726 | 0.014966 | 0.015147 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158716 | 0.157073 | 0.156673 | 0.160730 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000898 | 0.000898 | 0.000917 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174301 | 0.172698 | 0.172537 | 0.176795 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037736 | 0.039614 | 0.037351 | 0.037759 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.979186 | 15.779120 | 13.146349 | 8.466509 | — | — | — |
| Other work inside `collect()` | 0.075746 | 0.187567 | 0.065033 | 0.059799 | — | — | — |
| Public `collect()` | 9.054932 | 15.966686 | 13.211382 | 8.526308 | 2.318495 | — | — |
| Arrow export | 0.221319 | 0.221145 | 0.221471 | 0.222467 | 0.214507 | — | — |
| Execution through Arrow | 9.276252 | 16.187832 | 13.432853 | 8.748775 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.313988 | 16.227446 | 13.470204 | 8.786534 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.488289 | 16.400143 | 13.642740 | 8.963329 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014680 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158716 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174301 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037736 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.979186 | — | — | — |
| Other work inside `collect()` | 0.075746 | — | — | — |
| Public `collect()` | 9.054932 | 2.318495 | — | — |
| Arrow export | 0.221319 | 0.214507 | — | — |
| Execution through Arrow | 9.276252 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.313988 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.488289 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.499675 | 0.332927 | 2.166749 | 30.9% |
| Repeated inputs and subqueries | 9 | 2.171934 | 0.192092 | 1.979842 | 28.2% |
| Grouping and DISTINCT | 30 | 1.455947 | 0.638792 | 0.817156 | 11.6% |
| Direct joins, outer joins and fanout | 22 | 1.086375 | 0.429731 | 0.656644 | 9.4% |
| Wide scans | 4 | 0.651915 | 0.204993 | 0.446922 | 6.4% |
| Top-K | 9 | 0.568571 | 0.263112 | 0.305459 | 4.4% |
| Decimal and conditional reductions | 2 | 0.299043 | 0.032820 | 0.266223 | 3.8% |
| Lookups and filters | 19 | 0.389675 | 0.158682 | 0.230993 | 3.3% |
| Sets | 2 | 0.148810 | 0.036130 | 0.112680 | 1.6% |
| Windows | 1 | 0.042043 | 0.004359 | 0.037683 | 0.5% |
| **All common answers** | 109 | 9.313988 | 2.293637 | 7.020351 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 53.14% | 0.003962 | 4.771392 | 0.018961 | 0.001782 | 4.796097 |
| Joins | 24 | 14.75% | 0.003343 | 1.324550 | 0.014257 | 0.001526 | 1.343676 |
| Grouping | 24 | 12.64% | 0.007524 | 1.135315 | 0.013554 | 0.045169 | 1.201562 |
| Wide scans | 4 | 6.66% | 0.004953 | 0.598241 | 0.004415 | 0.044306 | 0.651915 |
| Top-K | 9 | 6.24% | 0.001122 | 0.560641 | 0.006076 | 0.000732 | 0.568571 |
| Distinct | 5 | 1.87% | 0.000620 | 0.168100 | 0.002610 | 0.000309 | 0.171638 |
| Sets | 2 | 1.64% | 0.000273 | 0.147338 | 0.001082 | 0.000118 | 0.148810 |
| Filters | 10 | 1.48% | 0.001475 | 0.132873 | 0.005462 | 0.000624 | 0.140435 |
| Lookups | 9 | 1.11% | 0.014320 | 0.099423 | 0.008794 | 0.126704 | 0.249241 |
| Windows | 1 | 0.46% | 0.000145 | 0.041313 | 0.000536 | 0.000049 | 0.042043 |
| **All common answers** | 109 | 100.00% | 0.037736 | 8.979186 | 0.075746 | 0.221319 | 9.313988 |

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
| TPC-H (21) | 4.796097 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.030159 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487731 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.796097 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.343676 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.201562 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.651915 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568571 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.249241 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171638 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.148810 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140435 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042043 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.796097 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.304104 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.087982 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.959557 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487731 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.355674 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.322842 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.957873 | 9.773576 | -0.184297 |
| Including session setup | 10.132082 | 9.947878 | -0.184204 |

**Retain** on the SQL-through-Arrow total.
