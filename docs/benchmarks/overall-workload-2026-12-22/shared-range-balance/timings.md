## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014461 | 0.014760 | 0.014843 | 0.014628 |
| Context creation | 0.153930 | 0.155473 | 0.156472 | 0.156729 |
| Registration | 0.000881 | 0.000891 | 0.000895 | 0.000894 |
| Session setup | 0.169272 | 0.171124 | 0.172210 | 0.172252 |
| SQL declaration | 0.042064 | 0.043897 | 0.042629 | 0.042183 |
| Engine execution | 6.148731 | 10.707772 | 9.051074 | 5.805862 |
| Other work inside `collect()` | 0.076965 | 0.192394 | 0.068036 | 0.062472 |
| Public `collect()` | 6.225696 | 10.900166 | 9.119111 | 5.868334 |
| Arrow export | 0.269213 | 0.268534 | 0.269048 | 0.276325 |
| Execution through Arrow | 6.494909 | 11.168700 | 9.388158 | 6.144659 |
| **SQL through Arrow** | 6.536973 | 11.212597 | 9.430787 | 6.186842 |
| **With session setup** | 6.706245 | 11.383721 | 9.602997 | 6.359094 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076335 | 0.444779 | 0.322028 | 0.212107 |
| Filters | 10 | 0.132443 | 0.244440 | 0.179786 | 0.087037 |
| Grouping | 25 | 0.893895 | 1.667359 | 1.453095 | 0.923405 |
| Distinct | 5 | 0.164782 | 0.181737 | 0.201350 | 0.152988 |
| Top-K | 9 | 0.346556 | 1.190354 | 1.128442 | 0.629325 |
| Joins | 24 | 1.302810 | 3.246457 | 1.797346 | 1.245481 |
| Sets | 2 | 0.145870 | 0.155730 | 0.138471 | 0.091627 |
| Windows | 1 | 0.040023 | 0.094604 | 0.041239 | 0.041818 |
| Wide scans | 4 | 0.593861 | 0.000717 | 0.768983 | 0.436804 |
| TPC-H | 22 | 2.452157 | 3.481594 | 3.020334 | 1.985270 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.225740 | 0.611972 | 0.471071 | 0.366831 |
| Filters | 10 | 0.139883 | 0.259094 | 0.186241 | 0.093578 |
| Grouping | 25 | 0.960425 | 1.749856 | 1.517018 | 0.986390 |
| Distinct | 5 | 0.168198 | 0.188955 | 0.204329 | 0.155982 |
| Top-K | 9 | 0.354479 | 1.213859 | 1.135069 | 0.635309 |
| Joins | 24 | 1.321642 | 3.281829 | 1.814250 | 1.261839 |
| Sets | 2 | 0.147394 | 0.158544 | 0.139795 | 0.092928 |
| Windows | 1 | 0.040744 | 0.096029 | 0.041908 | 0.042452 |
| Wide scans | 4 | 0.648450 | 0.064476 | 0.822798 | 0.490414 |
| TPC-H | 22 | 2.530017 | 3.587982 | 3.098309 | 2.061120 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014461 | 0.014760 | 0.014843 | 0.014628 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.153930 | 0.155473 | 0.156472 | 0.156729 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000881 | 0.000891 | 0.000895 | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169272 | 0.171124 | 0.172210 | 0.172252 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037291 | 0.039163 | 0.037970 | 0.037416 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.754722 | 10.193903 | 8.566417 | 5.407095 | — | — | — |
| Other work inside `collect()` | 0.074892 | 0.188131 | 0.066077 | 0.060628 | — | — | — |
| Public `collect()` | 5.829614 | 10.382034 | 8.632494 | 5.467723 | 2.318495 | — | — |
| Arrow export | 0.221848 | 0.222379 | 0.220886 | 0.228260 | 0.214507 | — | — |
| Execution through Arrow | 6.051462 | 10.604413 | 8.853380 | 5.695982 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.088753 | 10.643576 | 8.891350 | 5.733398 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.258025 | 10.814701 | 9.063560 | 5.905650 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014461 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.153930 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000881 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169272 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037291 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.754722 | — | — | — |
| Other work inside `collect()` | 0.074892 | — | — | — |
| Public `collect()` | 5.829614 | 2.318495 | — | — |
| Arrow export | 0.221848 | 0.214507 | — | — |
| Execution through Arrow | 6.051462 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.088753 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.258025 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.481894 | 0.332927 | 1.148968 | 30.3% |
| Direct joins, outer joins and fanout | 22 | 0.985819 | 0.429731 | 0.556088 | 14.7% |
| Grouping and DISTINCT | 30 | 1.178740 | 0.638792 | 0.539949 | 14.2% |
| Repeated inputs and subqueries | 9 | 0.680107 | 0.192092 | 0.488015 | 12.9% |
| Wide scans | 4 | 0.648450 | 0.204993 | 0.443457 | 11.7% |
| Lookups and filters | 19 | 0.365623 | 0.158682 | 0.206941 | 5.5% |
| Decimal and conditional reductions | 2 | 0.205503 | 0.032820 | 0.172684 | 4.6% |
| Sets | 2 | 0.147394 | 0.036130 | 0.111263 | 2.9% |
| Top-K | 9 | 0.354479 | 0.263112 | 0.091368 | 2.4% |
| Windows | 1 | 0.040744 | 0.004359 | 0.036385 | 1.0% |
| **All common answers** | 109 | 6.088753 | 2.293637 | 3.795116 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.32% | 0.003819 | 2.090194 | 0.018793 | 0.001735 | 2.114540 |
| Joins | 24 | 22.64% | 0.003230 | 1.302810 | 0.014035 | 0.001567 | 1.321642 |
| Grouping | 24 | 14.98% | 0.007514 | 0.861849 | 0.013362 | 0.044958 | 0.927682 |
| Wide scans | 4 | 10.32% | 0.005172 | 0.593861 | 0.004479 | 0.044938 | 0.648450 |
| Top-K | 9 | 6.02% | 0.001097 | 0.346556 | 0.006066 | 0.000761 | 0.354479 |
| Distinct | 5 | 2.86% | 0.000590 | 0.164782 | 0.002507 | 0.000319 | 0.168198 |
| Sets | 2 | 2.53% | 0.000277 | 0.145870 | 0.001118 | 0.000128 | 0.147394 |
| Filters | 10 | 2.30% | 0.001482 | 0.132443 | 0.005323 | 0.000635 | 0.139883 |
| Lookups | 9 | 1.33% | 0.013964 | 0.076335 | 0.008685 | 0.126756 | 0.225740 |
| Windows | 1 | 0.70% | 0.000148 | 0.040023 | 0.000523 | 0.000049 | 0.040744 |
| **All common answers** | 109 | 100.00% | 0.037291 | 5.754722 | 0.074892 | 0.221848 | 6.088753 |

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
| Standard (80) | 3.588480 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.114540 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.385733 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.114540 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.321642 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.927682 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.648450 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.354479 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.225740 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.168198 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.147394 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.139883 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040744 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.114540 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.073559 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.040190 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.822611 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.385733 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.341017 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.311102 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.680262 | 6.536973 | -0.143289 |
| Including session setup | 6.854057 | 6.706245 | -0.147812 |

**Retain** on the SQL-through-Arrow total.
