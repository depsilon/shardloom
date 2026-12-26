## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014619 | 0.014946 | 0.014710 | 0.015746 |
| Context creation | 0.159201 | 0.159687 | 0.163396 | 0.168274 |
| Registration | 0.000891 | 0.000904 | 0.000975 | 0.000940 |
| Session setup | 0.174711 | 0.175537 | 0.179081 | 0.184960 |
| SQL declaration | 0.047273 | 0.045390 | 0.046470 | 0.046078 |
| Engine execution | 7.170469 | 12.086752 | 10.666986 | 6.985565 |
| Other work inside `collect()` | 0.085207 | 0.196680 | 0.078873 | 0.068486 |
| Public `collect()` | 7.255676 | 12.283431 | 10.745859 | 7.054051 |
| Arrow export | 0.280899 | 0.277855 | 0.280464 | 0.299364 |
| Execution through Arrow | 7.536575 | 12.561287 | 11.026324 | 7.353415 |
| **SQL through Arrow** | 7.583848 | 12.606677 | 11.072793 | 7.399493 |
| **With session setup** | 7.758559 | 12.782214 | 11.251874 | 7.584453 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.100286 | 0.563936 | 0.661973 | 0.300166 |
| Filters | 10 | 0.136661 | 0.244671 | 0.188301 | 0.091259 |
| Grouping | 25 | 1.188852 | 1.987804 | 1.633648 | 1.171015 |
| Distinct | 5 | 0.171486 | 0.183608 | 0.206041 | 0.155129 |
| Top-K | 9 | 0.436396 | 1.313047 | 1.327596 | 0.691953 |
| Joins | 24 | 1.331055 | 3.278860 | 1.824695 | 1.294757 |
| Sets | 2 | 0.146251 | 0.159041 | 0.144417 | 0.098268 |
| Windows | 1 | 0.039326 | 0.096890 | 0.041417 | 0.042431 |
| Wide scans | 4 | 0.611935 | 0.000752 | 0.828635 | 0.448697 |
| TPC-H | 22 | 3.008220 | 4.258141 | 3.810264 | 2.691890 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.264581 | 0.736026 | 0.818706 | 0.473163 |
| Filters | 10 | 0.145156 | 0.259837 | 0.195600 | 0.098329 |
| Grouping | 25 | 1.258030 | 2.073320 | 1.700776 | 1.239763 |
| Distinct | 5 | 0.175138 | 0.191074 | 0.209419 | 0.158402 |
| Top-K | 9 | 0.444656 | 1.336974 | 1.334831 | 0.698603 |
| Joins | 24 | 1.351179 | 3.315282 | 1.842982 | 1.312660 |
| Sets | 2 | 0.147837 | 0.161910 | 0.145867 | 0.099693 |
| Windows | 1 | 0.040192 | 0.098337 | 0.042417 | 0.043125 |
| Wide scans | 4 | 0.669101 | 0.066394 | 0.885725 | 0.503943 |
| TPC-H | 22 | 3.087978 | 4.367524 | 3.896471 | 2.771812 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014619 | 0.014946 | 0.014710 | 0.015746 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159201 | 0.159687 | 0.163396 | 0.168274 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000891 | 0.000904 | 0.000975 | 0.000940 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174711 | 0.175537 | 0.179081 | 0.184960 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042508 | 0.040544 | 0.041628 | 0.041194 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.763606 | 11.564308 | 10.167557 | 6.549528 | — | — | — |
| Other work inside `collect()` | 0.082993 | 0.192340 | 0.074619 | 0.066310 | — | — | — |
| Public `collect()` | 6.846599 | 11.756648 | 10.242176 | 6.615838 | 2.318495 | — | — |
| Arrow export | 0.232780 | 0.230109 | 0.230956 | 0.249669 | 0.214507 | — | — |
| Execution through Arrow | 7.079380 | 11.986757 | 10.473132 | 6.865506 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.121887 | 12.027301 | 10.514760 | 6.906700 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.296598 | 12.202838 | 10.693841 | 7.091660 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014619 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159201 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000891 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174711 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042508 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.763606 | — | — | — |
| Other work inside `collect()` | 0.082993 | — | — | — |
| Public `collect()` | 6.846599 | 2.318495 | — | — |
| Arrow export | 0.232780 | 0.214507 | — | — |
| Execution through Arrow | 7.079380 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.121887 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.296598 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.780336 | 0.332927 | 1.447409 | 30.0% |
| Grouping and DISTINCT | 30 | 1.482245 | 0.638792 | 0.843453 | 17.5% |
| Repeated inputs and subqueries | 9 | 0.862959 | 0.192092 | 0.670867 | 13.9% |
| Direct joins, outer joins and fanout | 22 | 1.062496 | 0.429731 | 0.632765 | 13.1% |
| Wide scans | 4 | 0.669101 | 0.204993 | 0.464108 | 9.6% |
| Lookups and filters | 19 | 0.409737 | 0.158682 | 0.251055 | 5.2% |
| Decimal and conditional reductions | 2 | 0.222328 | 0.032820 | 0.189509 | 3.9% |
| Top-K | 9 | 0.444656 | 0.263112 | 0.181545 | 3.8% |
| Sets | 2 | 0.147837 | 0.036130 | 0.111707 | 2.3% |
| Windows | 1 | 0.040192 | 0.004359 | 0.035832 | 0.7% |
| **All common answers** | 109 | 7.121887 | 2.293637 | 4.828250 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.97% | 0.004208 | 2.635487 | 0.019448 | 0.001900 | 2.661043 |
| Joins | 24 | 19.68% | 0.003609 | 1.331055 | 0.014817 | 0.001698 | 1.351179 |
| Grouping | 24 | 17.07% | 0.008143 | 1.154723 | 0.014001 | 0.046138 | 1.223005 |
| Wide scans | 4 | 9.05% | 0.005107 | 0.611935 | 0.004467 | 0.047593 | 0.669101 |
| Top-K | 9 | 6.45% | 0.001189 | 0.436396 | 0.006280 | 0.000791 | 0.444656 |
| Distinct | 5 | 2.54% | 0.000651 | 0.171486 | 0.002649 | 0.000353 | 0.175138 |
| Sets | 2 | 2.16% | 0.000306 | 0.146251 | 0.001147 | 0.000132 | 0.147837 |
| Filters | 10 | 2.02% | 0.001812 | 0.136661 | 0.005987 | 0.000696 | 0.145156 |
| Lookups | 9 | 1.48% | 0.017294 | 0.100286 | 0.013589 | 0.133411 | 0.264581 |
| Windows | 1 | 0.58% | 0.000189 | 0.039326 | 0.000609 | 0.000068 | 0.040192 |
| **All common answers** | 109 | 100.00% | 0.042508 | 6.763606 | 0.082993 | 0.232780 | 7.121887 |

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
| Standard (80) | 3.966828 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.661043 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.494017 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.661043 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.351179 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.223005 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.669101 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.444656 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.264581 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.175138 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.147837 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.145156 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040192 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.661043 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.339752 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.093796 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.847981 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.494017 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.359426 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.325874 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.473341 | 7.583848 | 0.110507 |
| Including session setup | 7.647002 | 7.758559 | 0.111557 |

**Drop** on the SQL-through-Arrow total.
