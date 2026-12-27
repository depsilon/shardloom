## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014879 | 0.014893 | 0.014811 | 0.014700 |
| Context creation | 0.157087 | 0.157811 | 0.156629 | 0.156940 |
| Registration | 0.000934 | 0.000912 | 0.000890 | 0.000891 |
| Session setup | 0.172899 | 0.173616 | 0.172329 | 0.172531 |
| SQL declaration | 0.042951 | 0.044098 | 0.042068 | 0.042297 |
| Engine execution | 5.984129 | 10.997240 | 8.936523 | 5.837249 |
| Other work inside `collect()` | 0.078572 | 0.193867 | 0.068453 | 0.063333 |
| Public `collect()` | 6.062701 | 11.191107 | 9.004976 | 5.900582 |
| Arrow export | 0.284216 | 0.278969 | 0.271701 | 0.282943 |
| Execution through Arrow | 6.346917 | 11.470076 | 9.276677 | 6.183525 |
| **SQL through Arrow** | 6.389868 | 11.514175 | 9.318745 | 6.225823 |
| **With session setup** | 6.562767 | 11.687791 | 9.491075 | 6.398353 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077867 | 0.453478 | 0.320161 | 0.212779 |
| Filters | 10 | 0.139353 | 0.242691 | 0.183211 | 0.086489 |
| Grouping | 25 | 0.918435 | 1.691795 | 1.493812 | 0.936379 |
| Distinct | 5 | 0.168689 | 0.184108 | 0.204259 | 0.155178 |
| Top-K | 9 | 0.365081 | 1.385928 | 1.252779 | 0.743049 |
| Joins | 24 | 1.344445 | 3.336007 | 1.823265 | 1.261991 |
| Sets | 2 | 0.051100 | 0.076003 | 0.055387 | 0.029794 |
| Windows | 1 | 0.011917 | 0.067931 | 0.013685 | 0.014612 |
| Wide scans | 4 | 0.604044 | 0.000738 | 0.789489 | 0.440292 |
| TPC-H | 22 | 2.303197 | 3.558562 | 2.800475 | 1.956685 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.239147 | 0.625941 | 0.471548 | 0.371257 |
| Filters | 10 | 0.146985 | 0.257481 | 0.189961 | 0.092993 |
| Grouping | 25 | 0.985345 | 1.777410 | 1.558042 | 1.003676 |
| Distinct | 5 | 0.172226 | 0.191222 | 0.207248 | 0.158159 |
| Top-K | 9 | 0.373177 | 1.409310 | 1.259543 | 0.749031 |
| Joins | 24 | 1.363632 | 3.371748 | 1.840378 | 1.278441 |
| Sets | 2 | 0.052621 | 0.078828 | 0.056708 | 0.031707 |
| Windows | 1 | 0.012653 | 0.069344 | 0.014342 | 0.015253 |
| Wide scans | 4 | 0.660211 | 0.065138 | 0.842837 | 0.492725 |
| TPC-H | 22 | 2.383872 | 3.667752 | 2.878138 | 2.032581 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014879 | 0.014893 | 0.014811 | 0.014700 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157087 | 0.157811 | 0.156629 | 0.156940 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000934 | 0.000912 | 0.000890 | 0.000891 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172899 | 0.173616 | 0.172329 | 0.172531 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038019 | 0.039409 | 0.037401 | 0.037619 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.580422 | 10.466572 | 8.441696 | 5.434592 | — | — | — |
| Other work inside `collect()` | 0.076485 | 0.189533 | 0.066513 | 0.061527 | — | — | — |
| Public `collect()` | 5.656908 | 10.656105 | 8.508209 | 5.496119 | 2.318495 | — | — |
| Arrow export | 0.234858 | 0.230809 | 0.223962 | 0.235049 | 0.214507 | — | — |
| Execution through Arrow | 5.891765 | 10.886914 | 8.732172 | 5.731168 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.929784 | 10.926323 | 8.769572 | 5.768787 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.102683 | 11.099939 | 8.941902 | 5.941317 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014879 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157087 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000934 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172899 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038019 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.580422 | — | — | — |
| Other work inside `collect()` | 0.076485 | — | — | — |
| Public `collect()` | 5.656908 | 2.318495 | — | — |
| Arrow export | 0.234858 | 0.214507 | — | — |
| Execution through Arrow | 5.891765 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.929784 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.102683 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.385500 | 0.332927 | 1.052573 | 28.9% |
| Direct joins, outer joins and fanout | 22 | 1.023701 | 0.429731 | 0.593970 | 16.3% |
| Grouping and DISTINCT | 30 | 1.199395 | 0.638792 | 0.560603 | 15.4% |
| Wide scans | 4 | 0.660211 | 0.204993 | 0.455218 | 12.5% |
| Repeated inputs and subqueries | 9 | 0.626895 | 0.192092 | 0.434803 | 12.0% |
| Lookups and filters | 19 | 0.386132 | 0.158682 | 0.227450 | 6.3% |
| Decimal and conditional reductions | 2 | 0.209501 | 0.032820 | 0.176681 | 4.9% |
| Top-K | 9 | 0.373177 | 0.263112 | 0.110065 | 3.0% |
| Sets | 2 | 0.052621 | 0.036130 | 0.016490 | 0.5% |
| Windows | 1 | 0.012653 | 0.004359 | 0.008294 | 0.2% |
| **All common answers** | 109 | 5.929784 | 2.293637 | 3.636147 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 34.63% | 0.003977 | 1.932438 | 0.019225 | 0.001802 | 1.957442 |
| Joins | 24 | 24.09% | 0.003350 | 1.344445 | 0.014278 | 0.001559 | 1.363632 |
| Grouping | 24 | 15.87% | 0.007656 | 0.885488 | 0.013718 | 0.044830 | 0.951692 |
| Wide scans | 4 | 10.82% | 0.005028 | 0.604044 | 0.004502 | 0.046637 | 0.660211 |
| Top-K | 9 | 6.54% | 0.001143 | 0.365081 | 0.006193 | 0.000759 | 0.373177 |
| Distinct | 5 | 3.02% | 0.000635 | 0.168689 | 0.002596 | 0.000305 | 0.172226 |
| Filters | 10 | 2.50% | 0.001499 | 0.139353 | 0.005500 | 0.000632 | 0.146985 |
| Lookups | 9 | 1.40% | 0.014311 | 0.077867 | 0.008808 | 0.138161 | 0.239147 |
| Sets | 2 | 0.92% | 0.000271 | 0.051100 | 0.001128 | 0.000121 | 0.052621 |
| Windows | 1 | 0.21% | 0.000149 | 0.011917 | 0.000535 | 0.000052 | 0.012653 |
| **All common answers** | 109 | 100.00% | 0.038019 | 5.580422 | 0.076485 | 0.234858 | 5.929784 |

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
| Standard (80) | 3.577214 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.957442 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.395129 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.957442 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.363632 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.951692 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.660211 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.373177 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.239147 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172226 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.146985 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.052621 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012653 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.957442 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.109479 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.077899 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.849915 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.395129 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.293193 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.246729 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.358557 | 6.389868 | 0.031311 |
| Including session setup | 6.531264 | 6.562767 | 0.031503 |

**Drop** on the SQL-through-Arrow total.
