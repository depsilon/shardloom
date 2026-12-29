## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014587 | 0.014578 | 0.014616 | 0.014746 |
| Context creation | 0.159424 | 0.156421 | 0.155369 | 0.158316 |
| Registration | 0.000914 | 0.000891 | 0.000890 | 0.000915 |
| Session setup | 0.174926 | 0.171891 | 0.170875 | 0.173976 |
| SQL declaration | 0.043303 | 0.044714 | 0.042832 | 0.042588 |
| Engine execution | 4.656423 | 8.202648 | 6.551252 | 4.158842 |
| Other work inside `collect()` | 0.083953 | 0.205189 | 0.073822 | 0.068356 |
| Public `collect()` | 4.740376 | 8.407837 | 6.625075 | 4.227198 |
| Arrow export | 0.277009 | 0.274673 | 0.275088 | 0.278633 |
| Execution through Arrow | 5.017385 | 8.682510 | 6.900163 | 4.505830 |
| **SQL through Arrow** | 5.060688 | 8.727225 | 6.942995 | 4.548418 |
| **With session setup** | 5.235614 | 8.899115 | 7.113870 | 4.722395 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076842 | 0.481406 | 0.317689 | 0.202741 |
| Filters | 10 | 0.129597 | 0.267391 | 0.158315 | 0.082612 |
| Grouping | 25 | 0.718842 | 1.158163 | 1.030318 | 0.675831 |
| Distinct | 5 | 0.057309 | 0.087812 | 0.060125 | 0.038930 |
| Top-K | 9 | 0.313790 | 0.584732 | 0.814228 | 0.304140 |
| Joins | 24 | 0.923646 | 2.117960 | 1.114370 | 0.821954 |
| Sets | 2 | 0.049683 | 0.057854 | 0.048084 | 0.029529 |
| Windows | 1 | 0.012567 | 0.042586 | 0.013638 | 0.014618 |
| Wide scans | 4 | 0.305709 | 0.000719 | 0.453197 | 0.136585 |
| TPC-H | 22 | 2.068439 | 3.404026 | 2.541290 | 1.851903 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236525 | 0.654302 | 0.472011 | 0.358682 |
| Filters | 10 | 0.137143 | 0.282478 | 0.165018 | 0.089046 |
| Grouping | 25 | 0.789304 | 1.246284 | 1.098064 | 0.745713 |
| Distinct | 5 | 0.060791 | 0.094857 | 0.063172 | 0.041773 |
| Top-K | 9 | 0.321702 | 0.609351 | 0.820889 | 0.310032 |
| Joins | 24 | 0.942583 | 2.153801 | 1.131435 | 0.838313 |
| Sets | 2 | 0.051177 | 0.060817 | 0.049377 | 0.031405 |
| Windows | 1 | 0.013295 | 0.043997 | 0.014276 | 0.015283 |
| Wide scans | 4 | 0.359171 | 0.067095 | 0.507942 | 0.187788 |
| TPC-H | 22 | 2.148999 | 3.514243 | 2.620809 | 1.930385 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014587 | 0.014578 | 0.014616 | 0.014746 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159424 | 0.156421 | 0.155369 | 0.158316 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000914 | 0.000891 | 0.000890 | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174926 | 0.171891 | 0.170875 | 0.173976 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038226 | 0.039964 | 0.037926 | 0.037516 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.273071 | 7.677755 | 6.090817 | 3.796610 | — | — | — |
| Other work inside `collect()` | 0.080764 | 0.199724 | 0.070934 | 0.065430 | — | — | — |
| Public `collect()` | 4.353835 | 7.877479 | 6.161751 | 3.862040 | 2.318495 | — | — |
| Arrow export | 0.228840 | 0.226403 | 0.226608 | 0.229320 | 0.214507 | — | — |
| Execution through Arrow | 4.582675 | 8.103883 | 6.388359 | 4.091360 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.620901 | 8.143847 | 6.426285 | 4.128876 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.795827 | 8.315737 | 6.597160 | 4.302853 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014587 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159424 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174926 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038226 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.273071 | — | — | — |
| Other work inside `collect()` | 0.080764 | — | — | — |
| Public `collect()` | 4.353835 | 2.318495 | — | — |
| Arrow export | 0.228840 | 0.214507 | — | — |
| Execution through Arrow | 4.582675 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.620901 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.795827 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.185698 | 0.332927 | 0.852771 | 36.6% |
| Repeated inputs and subqueries | 9 | 0.509584 | 0.192092 | 0.317491 | 13.6% |
| Direct joins, outer joins and fanout | 22 | 0.746371 | 0.429731 | 0.316640 | 13.6% |
| Grouping and DISTINCT | 30 | 0.863894 | 0.638792 | 0.225103 | 9.7% |
| Lookups and filters | 19 | 0.373667 | 0.158682 | 0.214985 | 9.2% |
| Decimal and conditional reductions | 2 | 0.196343 | 0.032820 | 0.163524 | 7.0% |
| Wide scans | 4 | 0.359171 | 0.204993 | 0.154178 | 6.6% |
| Top-K | 9 | 0.321702 | 0.263112 | 0.058590 | 2.5% |
| Sets | 2 | 0.051177 | 0.036130 | 0.015047 | 0.6% |
| Windows | 1 | 0.013295 | 0.004359 | 0.008935 | 0.4% |
| **All common answers** | 109 | 4.620901 | 2.293637 | 2.327264 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.21% | 0.003973 | 1.718173 | 0.019062 | 0.001799 | 1.743007 |
| Joins | 24 | 21.62% | 0.003304 | 0.923646 | 0.014182 | 0.001452 | 0.942583 |
| Grouping | 24 | 16.05% | 0.007719 | 0.685757 | 0.014630 | 0.047402 | 0.755508 |
| Top-K | 9 | 7.34% | 0.001081 | 0.313790 | 0.006115 | 0.000716 | 0.321702 |
| Wide scans | 4 | 7.15% | 0.005104 | 0.305709 | 0.005460 | 0.042898 | 0.359171 |
| Filters | 10 | 3.03% | 0.001492 | 0.129597 | 0.005437 | 0.000617 | 0.137143 |
| Lookups | 9 | 1.80% | 0.014517 | 0.076842 | 0.011676 | 0.133490 | 0.236525 |
| Distinct | 5 | 1.34% | 0.000629 | 0.057309 | 0.002557 | 0.000297 | 0.060791 |
| Sets | 2 | 1.16% | 0.000268 | 0.049683 | 0.001112 | 0.000114 | 0.051177 |
| Windows | 1 | 0.29% | 0.000140 | 0.012567 | 0.000533 | 0.000055 | 0.013295 |
| **All common answers** | 109 | 100.00% | 0.038226 | 4.273071 | 0.080764 | 0.228840 | 4.620901 |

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
| Standard (80) | 2.560188 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.743007 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.317705 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.743007 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.942583 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.755508 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.359171 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321702 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236525 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137143 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060791 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051177 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013295 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.743007 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.845245 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.716234 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.525848 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.317705 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259322 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213539 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.071260 | 5.060688 | -0.010572 |
| Including session setup | 5.241894 | 5.235614 | -0.006280 |

**Retain** on the SQL-through-Arrow total.
