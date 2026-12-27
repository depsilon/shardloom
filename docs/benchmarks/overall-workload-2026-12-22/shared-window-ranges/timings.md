## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014838 | 0.014625 | 0.014509 | 0.014743 |
| Context creation | 0.158609 | 0.156091 | 0.156967 | 0.158892 |
| Registration | 0.000927 | 0.000892 | 0.000898 | 0.000921 |
| Session setup | 0.174375 | 0.171608 | 0.172375 | 0.174555 |
| SQL declaration | 0.043387 | 0.043817 | 0.042465 | 0.042241 |
| Engine execution | 5.991949 | 10.847347 | 8.870127 | 5.740369 |
| Other work inside `collect()` | 0.077882 | 0.193208 | 0.068065 | 0.062216 |
| Public `collect()` | 6.069831 | 11.040555 | 8.938192 | 5.802585 |
| Arrow export | 0.277284 | 0.274621 | 0.275046 | 0.282604 |
| Execution through Arrow | 6.347115 | 11.315176 | 9.213238 | 6.085190 |
| **SQL through Arrow** | 6.390502 | 11.358993 | 9.255703 | 6.127430 |
| **With session setup** | 6.564877 | 11.530601 | 9.428078 | 6.301985 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077736 | 0.451904 | 0.319035 | 0.209538 |
| Filters | 10 | 0.134412 | 0.243409 | 0.181989 | 0.087462 |
| Grouping | 25 | 0.907615 | 1.681099 | 1.485040 | 0.928047 |
| Distinct | 5 | 0.168864 | 0.183022 | 0.203770 | 0.153321 |
| Top-K | 9 | 0.351586 | 1.205585 | 1.123367 | 0.635350 |
| Joins | 24 | 1.325625 | 3.291275 | 1.795367 | 1.246076 |
| Sets | 2 | 0.050425 | 0.077380 | 0.055767 | 0.029708 |
| Windows | 1 | 0.012010 | 0.067961 | 0.013685 | 0.013837 |
| Wide scans | 4 | 0.598754 | 0.000724 | 0.778602 | 0.437814 |
| TPC-H | 22 | 2.364923 | 3.644989 | 2.913504 | 1.999216 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233385 | 0.620722 | 0.467721 | 0.367135 |
| Filters | 10 | 0.141827 | 0.258508 | 0.188645 | 0.093963 |
| Grouping | 25 | 0.977869 | 1.766727 | 1.549391 | 0.994268 |
| Distinct | 5 | 0.172351 | 0.190255 | 0.206872 | 0.156176 |
| Top-K | 9 | 0.359557 | 1.228856 | 1.130071 | 0.641228 |
| Joins | 24 | 1.344652 | 3.327177 | 1.812540 | 1.262324 |
| Sets | 2 | 0.051950 | 0.080265 | 0.057041 | 0.031566 |
| Windows | 1 | 0.012744 | 0.069386 | 0.014342 | 0.014447 |
| Wide scans | 4 | 0.652439 | 0.064567 | 0.835807 | 0.491236 |
| TPC-H | 22 | 2.443727 | 3.752530 | 2.993273 | 2.075087 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014838 | 0.014625 | 0.014509 | 0.014743 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158609 | 0.156091 | 0.156967 | 0.158892 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000927 | 0.000892 | 0.000898 | 0.000921 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174375 | 0.171608 | 0.172375 | 0.174555 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038417 | 0.039135 | 0.037807 | 0.037246 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.589759 | 10.327007 | 8.383857 | 5.338587 | — | — | — |
| Other work inside `collect()` | 0.075848 | 0.188971 | 0.066140 | 0.060381 | — | — | — |
| Public `collect()` | 5.665607 | 10.515978 | 8.449997 | 5.398968 | 2.318495 | — | — |
| Arrow export | 0.229749 | 0.226490 | 0.225337 | 0.234824 | 0.214507 | — | — |
| Execution through Arrow | 5.895356 | 10.742468 | 8.675334 | 5.633792 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.933774 | 10.781603 | 8.713141 | 5.671039 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.108148 | 10.953211 | 8.885516 | 5.845594 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014838 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158609 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000927 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174375 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038417 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.589759 | — | — | — |
| Other work inside `collect()` | 0.075848 | — | — | — |
| Public `collect()` | 5.665607 | 2.318495 | — | — |
| Arrow export | 0.229749 | 0.214507 | — | — |
| Execution through Arrow | 5.895356 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.933774 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.108148 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.388015 | 0.332927 | 1.055088 | 29.0% |
| Direct joins, outer joins and fanout | 22 | 1.004918 | 0.429731 | 0.575188 | 15.8% |
| Grouping and DISTINCT | 30 | 1.199951 | 0.638792 | 0.561159 | 15.4% |
| Repeated inputs and subqueries | 9 | 0.680350 | 0.192092 | 0.488258 | 13.4% |
| Wide scans | 4 | 0.652439 | 0.204993 | 0.447446 | 12.3% |
| Lookups and filters | 19 | 0.375212 | 0.158682 | 0.216530 | 5.9% |
| Decimal and conditional reductions | 2 | 0.208637 | 0.032820 | 0.175817 | 4.8% |
| Top-K | 9 | 0.359557 | 0.263112 | 0.096446 | 2.6% |
| Sets | 2 | 0.051950 | 0.036130 | 0.015819 | 0.4% |
| Windows | 1 | 0.012744 | 0.004359 | 0.008385 | 0.2% |
| **All common answers** | 109 | 5.933774 | 2.293637 | 3.640137 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.70% | 0.003947 | 1.995366 | 0.019248 | 0.001795 | 2.020356 |
| Joins | 24 | 23.72% | 0.003314 | 1.325625 | 0.014206 | 0.001508 | 1.344652 |
| Grouping | 24 | 15.65% | 0.007939 | 0.874982 | 0.013545 | 0.048045 | 0.944512 |
| Wide scans | 4 | 10.71% | 0.005170 | 0.598754 | 0.004541 | 0.043975 | 0.652439 |
| Top-K | 9 | 6.29% | 0.001112 | 0.351586 | 0.006117 | 0.000743 | 0.359557 |
| Distinct | 5 | 3.02% | 0.000632 | 0.168864 | 0.002549 | 0.000306 | 0.172351 |
| Filters | 10 | 2.40% | 0.001444 | 0.134412 | 0.005341 | 0.000630 | 0.141827 |
| Lookups | 9 | 1.39% | 0.014429 | 0.077736 | 0.008645 | 0.132576 | 0.233385 |
| Sets | 2 | 0.90% | 0.000279 | 0.050425 | 0.001123 | 0.000123 | 0.051950 |
| Windows | 1 | 0.21% | 0.000152 | 0.012010 | 0.000532 | 0.000049 | 0.012744 |
| **All common answers** | 109 | 100.00% | 0.038417 | 5.589759 | 0.075848 | 0.229749 | 5.933774 |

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
| Standard (80) | 3.511013 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.020356 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.402404 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.020356 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.344652 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.944512 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.652439 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.359557 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233385 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172351 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141827 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051950 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012744 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.020356 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.089960 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.055900 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.828091 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.402404 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.292913 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.244148 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.429349 | 6.390502 | -0.038847 |
| Including session setup | 6.603194 | 6.564877 | -0.038318 |

**Retain** on the SQL-through-Arrow total.
