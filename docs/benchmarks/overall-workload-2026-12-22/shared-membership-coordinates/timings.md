## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014596 | 0.014608 | 0.014588 | 0.014611 |
| Context creation | 0.156443 | 0.156553 | 0.156985 | 0.156763 |
| Registration | 0.000889 | 0.000890 | 0.000893 | 0.000912 |
| Session setup | 0.171928 | 0.172051 | 0.172466 | 0.172285 |
| SQL declaration | 0.043470 | 0.044904 | 0.043317 | 0.043155 |
| Engine execution | 4.576318 | 7.924988 | 6.444203 | 3.939332 |
| Other work inside `collect()` | 0.084783 | 0.206138 | 0.075529 | 0.069541 |
| Public `collect()` | 4.661101 | 8.131127 | 6.519733 | 4.008872 |
| Arrow export | 0.278692 | 0.273259 | 0.276152 | 0.284788 |
| Execution through Arrow | 4.939793 | 8.404386 | 6.795884 | 4.293660 |
| **SQL through Arrow** | 4.983263 | 8.449290 | 6.839201 | 4.336815 |
| **With session setup** | 5.155190 | 8.621341 | 7.011668 | 4.509100 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078403 | 0.486258 | 0.320169 | 0.197231 |
| Filters | 10 | 0.130604 | 0.269317 | 0.159792 | 0.082201 |
| Grouping | 25 | 0.725580 | 1.163489 | 1.031222 | 0.681924 |
| Distinct | 5 | 0.058736 | 0.089950 | 0.061733 | 0.038712 |
| Top-K | 9 | 0.315911 | 0.586503 | 0.808508 | 0.300384 |
| Joins | 24 | 0.936057 | 2.121243 | 1.121496 | 0.821341 |
| Sets | 2 | 0.048096 | 0.056635 | 0.047102 | 0.027289 |
| Windows | 1 | 0.011858 | 0.043778 | 0.013636 | 0.013961 |
| Wide scans | 4 | 0.298545 | 0.000732 | 0.457041 | 0.134767 |
| TPC-H | 22 | 1.972528 | 3.107082 | 2.423506 | 1.641522 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235826 | 0.661005 | 0.477534 | 0.358023 |
| Filters | 10 | 0.138169 | 0.284421 | 0.166655 | 0.088731 |
| Grouping | 25 | 0.797206 | 1.250414 | 1.099895 | 0.753945 |
| Distinct | 5 | 0.062215 | 0.097145 | 0.064809 | 0.041657 |
| Top-K | 9 | 0.323964 | 0.611458 | 0.815225 | 0.306398 |
| Joins | 24 | 0.955361 | 2.157328 | 1.138843 | 0.837851 |
| Sets | 2 | 0.049604 | 0.059652 | 0.048454 | 0.029175 |
| Windows | 1 | 0.012565 | 0.045232 | 0.014303 | 0.014605 |
| Wide scans | 4 | 0.355197 | 0.066798 | 0.510338 | 0.186768 |
| TPC-H | 22 | 2.053157 | 3.215838 | 2.503145 | 1.719661 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014596 | 0.014608 | 0.014588 | 0.014611 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156443 | 0.156553 | 0.156985 | 0.156763 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000889 | 0.000890 | 0.000893 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171928 | 0.172051 | 0.172466 | 0.172285 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038650 | 0.040119 | 0.038486 | 0.038318 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.263837 | 7.479177 | 6.062853 | 3.650873 | — | — | — |
| Other work inside `collect()` | 0.081676 | 0.200630 | 0.072538 | 0.066715 | — | — | — |
| Public `collect()` | 4.345513 | 7.679806 | 6.135391 | 3.717588 | 2.318495 | — | — |
| Arrow export | 0.230367 | 0.226369 | 0.228096 | 0.236007 | 0.214507 | — | — |
| Execution through Arrow | 4.575880 | 7.906175 | 6.363487 | 3.953595 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.614531 | 7.946294 | 6.401973 | 3.991913 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.786458 | 8.118345 | 6.574440 | 4.164198 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014596 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156443 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000889 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171928 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038650 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.263837 | — | — | — |
| Other work inside `collect()` | 0.081676 | — | — | — |
| Public `collect()` | 4.345513 | 2.318495 | — | — |
| Arrow export | 0.230367 | 0.214507 | — | — |
| Execution through Arrow | 4.575880 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.614531 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.786458 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.191080 | 0.332927 | 0.858153 | 37.0% |
| Repeated inputs and subqueries | 9 | 0.519696 | 0.192092 | 0.327603 | 14.1% |
| Direct joins, outer joins and fanout | 22 | 0.756162 | 0.429731 | 0.326431 | 14.1% |
| Grouping and DISTINCT | 30 | 0.873295 | 0.638792 | 0.234503 | 10.1% |
| Lookups and filters | 19 | 0.373994 | 0.158682 | 0.215312 | 9.3% |
| Wide scans | 4 | 0.355197 | 0.204993 | 0.150204 | 6.5% |
| Decimal and conditional reductions | 2 | 0.158974 | 0.032820 | 0.126155 | 5.4% |
| Top-K | 9 | 0.323964 | 0.263112 | 0.060853 | 2.6% |
| Sets | 2 | 0.049604 | 0.036130 | 0.013473 | 0.6% |
| Windows | 1 | 0.012565 | 0.004359 | 0.008206 | 0.4% |
| **All common answers** | 109 | 4.614531 | 2.293637 | 2.320894 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.73% | 0.004002 | 1.693957 | 0.019281 | 0.001844 | 1.719083 |
| Joins | 24 | 21.95% | 0.003364 | 0.936057 | 0.014415 | 0.001525 | 0.955361 |
| Grouping | 24 | 16.22% | 0.007798 | 0.691672 | 0.014746 | 0.048332 | 0.762548 |
| Top-K | 9 | 7.41% | 0.001100 | 0.315911 | 0.006206 | 0.000747 | 0.323964 |
| Wide scans | 4 | 7.00% | 0.005066 | 0.298545 | 0.005556 | 0.046030 | 0.355197 |
| Filters | 10 | 3.06% | 0.001475 | 0.130604 | 0.005475 | 0.000615 | 0.138169 |
| Lookups | 9 | 1.84% | 0.014809 | 0.078403 | 0.011824 | 0.130789 | 0.235826 |
| Distinct | 5 | 1.38% | 0.000619 | 0.058736 | 0.002555 | 0.000304 | 0.062215 |
| Sets | 2 | 1.13% | 0.000280 | 0.048096 | 0.001105 | 0.000122 | 0.049604 |
| Windows | 1 | 0.28% | 0.000138 | 0.011858 | 0.000511 | 0.000058 | 0.012565 |
| **All common answers** | 109 | 100.00% | 0.038650 | 4.263837 | 0.081676 | 0.230367 | 4.614531 |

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
| Standard (80) | 2.576024 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.719083 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.319424 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.719083 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.955361 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.762548 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.355197 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323964 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235826 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138169 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062215 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.049604 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012565 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.719083 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.851331 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.729042 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.521151 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.319424 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259659 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214842 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.983263 | 0.080865 |
| Including session setup | 5.072651 | 5.155190 | 0.082539 |

**Drop** on the SQL-through-Arrow total.
