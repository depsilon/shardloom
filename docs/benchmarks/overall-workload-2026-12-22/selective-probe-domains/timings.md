## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014681 | 0.014583 | 0.014681 | 0.014770 |
| Context creation | 0.156182 | 0.155885 | 0.155800 | 0.158376 |
| Registration | 0.000889 | 0.000901 | 0.000885 | 0.000908 |
| Session setup | 0.171753 | 0.171369 | 0.171367 | 0.174054 |
| SQL declaration | 0.042265 | 0.043936 | 0.042411 | 0.042617 |
| Engine execution | 8.318309 | 13.910539 | 12.744874 | 7.809311 |
| Other work inside `collect()` | 0.076906 | 0.191951 | 0.067750 | 0.062046 |
| Public `collect()` | 8.395215 | 14.102489 | 12.812625 | 7.871356 |
| Arrow export | 0.271278 | 0.266237 | 0.272420 | 0.272535 |
| Execution through Arrow | 8.666493 | 14.368726 | 13.085045 | 8.143892 |
| **SQL through Arrow** | 8.708758 | 14.412661 | 13.127455 | 8.186509 |
| **With session setup** | 8.880510 | 14.584031 | 13.298822 | 8.360563 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096975 | 0.554088 | 0.652390 | 0.258399 |
| Filters | 10 | 0.133485 | 0.241835 | 0.185009 | 0.087155 |
| Grouping | 25 | 1.167100 | 1.953434 | 1.632339 | 1.159711 |
| Distinct | 5 | 0.166253 | 0.182317 | 0.205253 | 0.153944 |
| Top-K | 9 | 0.559161 | 1.389988 | 1.798663 | 0.791579 |
| Joins | 24 | 1.326060 | 3.336566 | 1.834830 | 1.266973 |
| Sets | 2 | 0.147598 | 0.155268 | 0.136931 | 0.090632 |
| Windows | 1 | 0.039647 | 0.093683 | 0.040501 | 0.042542 |
| Wide scans | 4 | 0.599933 | 0.001076 | 0.784987 | 0.437840 |
| TPC-H | 22 | 4.082100 | 6.002284 | 5.473970 | 3.520535 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.247223 | 0.718573 | 0.800805 | 0.409003 |
| Filters | 10 | 0.140932 | 0.256533 | 0.191692 | 0.093523 |
| Grouping | 25 | 1.233627 | 2.035939 | 1.695949 | 1.224511 |
| Distinct | 5 | 0.169731 | 0.189624 | 0.208392 | 0.157004 |
| Top-K | 9 | 0.566979 | 1.413245 | 1.805299 | 0.797513 |
| Joins | 24 | 1.345013 | 3.372022 | 1.851751 | 1.283666 |
| Sets | 2 | 0.149055 | 0.158087 | 0.138278 | 0.091908 |
| Windows | 1 | 0.040372 | 0.095073 | 0.041131 | 0.043195 |
| Wide scans | 4 | 0.655099 | 0.064928 | 0.839250 | 0.490208 |
| TPC-H | 22 | 4.160727 | 6.108639 | 5.554907 | 3.595976 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014681 | 0.014583 | 0.014681 | 0.014770 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156182 | 0.155885 | 0.155800 | 0.158376 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000889 | 0.000901 | 0.000885 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171753 | 0.171369 | 0.171367 | 0.174054 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037468 | 0.039317 | 0.037756 | 0.037854 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.913201 | 13.381451 | 12.187750 | 7.402910 | — | — | — |
| Other work inside `collect()` | 0.074866 | 0.187668 | 0.065844 | 0.060233 | — | — | — |
| Public `collect()` | 7.988067 | 13.569119 | 12.253594 | 7.463143 | 2.318495 | — | — |
| Arrow export | 0.223422 | 0.220150 | 0.221602 | 0.224769 | 0.214507 | — | — |
| Execution through Arrow | 8.211489 | 13.789269 | 12.475196 | 7.687912 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.248957 | 13.828586 | 12.512952 | 7.725766 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.420709 | 13.999955 | 12.684319 | 7.899820 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014681 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156182 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000889 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171753 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037468 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.913201 | — | — | — |
| Other work inside `collect()` | 0.074866 | — | — | — |
| Public `collect()` | 7.988067 | 2.318495 | — | — |
| Arrow export | 0.223422 | 0.214507 | — | — |
| Execution through Arrow | 8.211489 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.248957 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.420709 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.269494 | 0.332927 | 1.936567 | 32.5% |
| Repeated inputs and subqueries | 9 | 1.339100 | 0.192092 | 1.147008 | 19.3% |
| Grouping and DISTINCT | 30 | 1.452310 | 0.638792 | 0.813518 | 13.7% |
| Direct joins, outer joins and fanout | 22 | 1.093992 | 0.429731 | 0.664261 | 11.2% |
| Wide scans | 4 | 0.655099 | 0.204993 | 0.450106 | 7.6% |
| Top-K | 9 | 0.566979 | 0.263112 | 0.303868 | 5.1% |
| Decimal and conditional reductions | 2 | 0.294400 | 0.032820 | 0.261581 | 4.4% |
| Lookups and filters | 19 | 0.388154 | 0.158682 | 0.229472 | 3.9% |
| Sets | 2 | 0.149055 | 0.036130 | 0.112925 | 1.9% |
| Windows | 1 | 0.040372 | 0.004359 | 0.036013 | 0.6% |
| **All common answers** | 109 | 8.248957 | 2.293637 | 5.955320 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 46.89% | 0.003971 | 3.710571 | 0.018881 | 0.001795 | 3.735218 |
| Joins | 24 | 16.76% | 0.003322 | 1.326060 | 0.014138 | 0.001493 | 1.345013 |
| Grouping | 24 | 14.32% | 0.007509 | 1.133519 | 0.013408 | 0.044898 | 1.199335 |
| Wide scans | 4 | 7.58% | 0.005165 | 0.599933 | 0.004434 | 0.045568 | 0.655099 |
| Top-K | 9 | 7.07% | 0.001094 | 0.559161 | 0.005993 | 0.000732 | 0.566979 |
| Distinct | 5 | 2.10% | 0.000633 | 0.166253 | 0.002545 | 0.000300 | 0.169731 |
| Sets | 2 | 1.87% | 0.000274 | 0.147598 | 0.001066 | 0.000117 | 0.149055 |
| Filters | 10 | 1.69% | 0.001452 | 0.133485 | 0.005355 | 0.000640 | 0.140932 |
| Lookups | 9 | 1.23% | 0.013902 | 0.096975 | 0.008516 | 0.127830 | 0.247223 |
| Windows | 1 | 0.50% | 0.000147 | 0.039647 | 0.000529 | 0.000049 | 0.040372 |
| **All common answers** | 109 | 100.00% | 0.037468 | 7.913201 | 0.074866 | 0.223422 | 8.248957 |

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
| Standard (80) | 4.027582 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 3.735218 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.486157 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 3.735218 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.345013 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.199335 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.655099 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566979 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.247223 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.169731 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149055 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140932 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040372 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 3.735218 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.299499 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.089643 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.960707 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.486157 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.353056 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.324675 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.008318 | 8.708758 | -0.299560 |
| Including session setup | 9.182647 | 8.880510 | -0.302137 |

**Retain** on the SQL-through-Arrow total.
