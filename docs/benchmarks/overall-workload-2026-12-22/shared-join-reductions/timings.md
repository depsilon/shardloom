## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014755 | 0.014590 | 0.014577 | 0.014710 |
| Context creation | 0.159308 | 0.156755 | 0.156756 | 0.159325 |
| Registration | 0.000909 | 0.000899 | 0.000908 | 0.000901 |
| Session setup | 0.174971 | 0.172244 | 0.172240 | 0.174936 |
| SQL declaration | 0.043145 | 0.044249 | 0.042319 | 0.042525 |
| Engine execution | 7.580511 | 13.094047 | 11.523649 | 7.086374 |
| Other work inside `collect()` | 0.078241 | 0.193388 | 0.067783 | 0.062877 |
| Public `collect()` | 7.658752 | 13.287434 | 11.591432 | 7.149250 |
| Arrow export | 0.275067 | 0.270784 | 0.274383 | 0.275710 |
| Execution through Arrow | 7.933819 | 13.558218 | 11.865816 | 7.424960 |
| **SQL through Arrow** | 7.976965 | 13.602466 | 11.908135 | 7.467485 |
| **With session setup** | 8.151936 | 13.774710 | 12.080375 | 7.642421 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097612 | 0.556450 | 0.650561 | 0.263767 |
| Filters | 10 | 0.134632 | 0.248284 | 0.184963 | 0.089396 |
| Grouping | 25 | 1.181552 | 1.979366 | 1.645900 | 1.153258 |
| Distinct | 5 | 0.169418 | 0.182953 | 0.204748 | 0.156065 |
| Top-K | 9 | 0.559938 | 1.402948 | 1.812529 | 0.794291 |
| Joins | 24 | 1.335782 | 3.381304 | 1.841177 | 1.272336 |
| Sets | 2 | 0.144069 | 0.155377 | 0.138290 | 0.091208 |
| Windows | 1 | 0.039476 | 0.094044 | 0.041406 | 0.044614 |
| Wide scans | 4 | 0.612429 | 0.001063 | 0.776987 | 0.432301 |
| TPC-H | 22 | 3.305601 | 5.092257 | 4.227088 | 2.789136 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251265 | 0.722004 | 0.799878 | 0.417080 |
| Filters | 10 | 0.142191 | 0.263145 | 0.191659 | 0.095857 |
| Grouping | 25 | 1.248869 | 2.062621 | 1.710460 | 1.217234 |
| Distinct | 5 | 0.172929 | 0.190272 | 0.207849 | 0.159083 |
| Top-K | 9 | 0.567907 | 1.426577 | 1.819174 | 0.800219 |
| Joins | 24 | 1.354800 | 3.417015 | 1.857829 | 1.288937 |
| Sets | 2 | 0.145576 | 0.158170 | 0.139653 | 0.092478 |
| Windows | 1 | 0.040222 | 0.095376 | 0.042064 | 0.045278 |
| Wide scans | 4 | 0.668002 | 0.067331 | 0.832979 | 0.485803 |
| TPC-H | 22 | 3.385203 | 5.199954 | 4.306589 | 2.865518 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014755 | 0.014590 | 0.014577 | 0.014710 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159308 | 0.156755 | 0.156756 | 0.159325 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000909 | 0.000899 | 0.000908 | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174971 | 0.172244 | 0.172240 | 0.174936 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038114 | 0.039438 | 0.037643 | 0.037554 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.176611 | 12.560630 | 11.028864 | 6.684970 | — | — | — |
| Other work inside `collect()` | 0.076052 | 0.189136 | 0.065856 | 0.061008 | — | — | — |
| Public `collect()` | 7.252663 | 12.749766 | 11.094720 | 6.745978 | 2.318495 | — | — |
| Arrow export | 0.226895 | 0.223522 | 0.224587 | 0.227469 | 0.214507 | — | — |
| Execution through Arrow | 7.479558 | 12.973288 | 11.319307 | 6.973446 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.517672 | 13.012725 | 11.356950 | 7.011000 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.692643 | 13.184969 | 11.529191 | 7.185937 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014755 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159308 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174971 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038114 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.176611 | — | — | — |
| Other work inside `collect()` | 0.076052 | — | — | — |
| Public `collect()` | 7.252663 | 2.318495 | — | — |
| Arrow export | 0.226895 | 0.214507 | — | — |
| Execution through Arrow | 7.479558 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.517672 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.692643 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.986938 | 0.332927 | 1.654012 | 31.7% |
| Grouping and DISTINCT | 30 | 1.472073 | 0.638792 | 0.833281 | 16.0% |
| Repeated inputs and subqueries | 9 | 0.960063 | 0.192092 | 0.767971 | 14.7% |
| Direct joins, outer joins and fanout | 22 | 1.059415 | 0.429731 | 0.629684 | 12.1% |
| Wide scans | 4 | 0.668002 | 0.204993 | 0.463009 | 8.9% |
| Top-K | 9 | 0.567907 | 0.263112 | 0.304796 | 5.8% |
| Lookups and filters | 19 | 0.393456 | 0.158682 | 0.234774 | 4.5% |
| Decimal and conditional reductions | 2 | 0.224019 | 0.032820 | 0.191200 | 3.7% |
| Sets | 2 | 0.145576 | 0.036130 | 0.109446 | 2.1% |
| Windows | 1 | 0.040222 | 0.004359 | 0.035863 | 0.7% |
| **All common answers** | 109 | 7.517672 | 2.293637 | 5.224035 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.89% | 0.003981 | 2.934867 | 0.019184 | 0.001780 | 2.959812 |
| Joins | 24 | 18.61% | 0.003325 | 1.335782 | 0.014177 | 0.001516 | 1.354800 |
| Grouping | 24 | 16.00% | 0.007841 | 1.148387 | 0.013670 | 0.045070 | 1.214968 |
| Wide scans | 4 | 8.53% | 0.004964 | 0.612429 | 0.004524 | 0.046084 | 0.668002 |
| Top-K | 9 | 7.80% | 0.001133 | 0.559938 | 0.006089 | 0.000747 | 0.567907 |
| Distinct | 5 | 2.36% | 0.000624 | 0.169418 | 0.002577 | 0.000310 | 0.172929 |
| Sets | 2 | 2.01% | 0.000282 | 0.144069 | 0.001101 | 0.000125 | 0.145576 |
| Filters | 10 | 1.88% | 0.001487 | 0.134632 | 0.005447 | 0.000624 | 0.142191 |
| Lookups | 9 | 1.36% | 0.014329 | 0.097612 | 0.008742 | 0.130582 | 0.251265 |
| Windows | 1 | 0.55% | 0.000147 | 0.039476 | 0.000542 | 0.000057 | 0.040222 |
| **All common answers** | 109 | 100.00% | 0.038114 | 7.176611 | 0.076052 | 0.226895 | 7.517672 |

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
| Standard (80) | 4.066994 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.959812 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.490866 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.959812 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.354800 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.214968 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.668002 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.567907 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.251265 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172929 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.145576 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142191 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040222 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.959812 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.316768 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.098840 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.975235 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.490866 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.355167 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.320984 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 8.290313 | 7.976965 | -0.313349 |
| Including session setup | 8.464882 | 8.151936 | -0.312946 |

**Retain** on the SQL-through-Arrow total.
