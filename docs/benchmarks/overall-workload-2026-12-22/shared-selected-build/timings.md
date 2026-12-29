## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014491 | 0.014753 | 0.014708 | 0.015194 |
| Context creation | 0.156139 | 0.157679 | 0.157325 | 0.161481 |
| Registration | 0.000896 | 0.000943 | 0.000934 | 0.000912 |
| Session setup | 0.171526 | 0.173374 | 0.172968 | 0.177587 |
| SQL declaration | 0.043089 | 0.046072 | 0.043533 | 0.043652 |
| Engine execution | 5.386224 | 8.546819 | 7.635832 | 5.014653 |
| Other work inside `collect()` | 0.084660 | 0.204865 | 0.075982 | 0.069883 |
| Public `collect()` | 5.470884 | 8.751684 | 7.711814 | 5.084536 |
| Arrow export | 0.284558 | 0.281756 | 0.285904 | 0.298697 |
| Execution through Arrow | 5.755442 | 9.033440 | 7.997718 | 5.383233 |
| **SQL through Arrow** | 5.798531 | 9.079512 | 8.041251 | 5.426885 |
| **With session setup** | 5.970058 | 9.252886 | 8.214219 | 5.604472 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077238 | 0.486792 | 0.321188 | 0.221777 |
| Filters | 10 | 0.141204 | 0.281132 | 0.173764 | 0.093123 |
| Grouping | 25 | 0.758305 | 1.202145 | 1.165993 | 0.777612 |
| Distinct | 5 | 0.057187 | 0.089377 | 0.062385 | 0.037888 |
| Top-K | 9 | 0.332139 | 0.588777 | 0.962657 | 0.459064 |
| Joins | 24 | 1.268355 | 2.382133 | 1.532271 | 1.184173 |
| Sets | 2 | 0.050935 | 0.057035 | 0.049337 | 0.029214 |
| Windows | 1 | 0.012433 | 0.043569 | 0.013670 | 0.015252 |
| Wide scans | 4 | 0.523172 | 0.000714 | 0.699754 | 0.343348 |
| TPC-H | 22 | 2.165257 | 3.415147 | 2.654813 | 1.853201 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237505 | 0.662252 | 0.477240 | 0.395778 |
| Filters | 10 | 0.148830 | 0.296371 | 0.180666 | 0.099664 |
| Grouping | 25 | 0.828449 | 1.289057 | 1.235378 | 0.846796 |
| Distinct | 5 | 0.060706 | 0.096574 | 0.065498 | 0.040851 |
| Top-K | 9 | 0.340203 | 0.612956 | 0.969637 | 0.465048 |
| Joins | 24 | 1.287652 | 2.418845 | 1.549970 | 1.201038 |
| Sets | 2 | 0.052474 | 0.060042 | 0.050740 | 0.031208 |
| Windows | 1 | 0.013199 | 0.045078 | 0.014322 | 0.015927 |
| Wide scans | 4 | 0.582082 | 0.069724 | 0.758390 | 0.399771 |
| TPC-H | 22 | 2.247431 | 3.528613 | 2.739410 | 1.930803 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014491 | 0.014753 | 0.014708 | 0.015194 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156139 | 0.157679 | 0.157325 | 0.161481 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000896 | 0.000943 | 0.000934 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171526 | 0.173374 | 0.172968 | 0.177587 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038321 | 0.041281 | 0.038727 | 0.038636 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.993610 | 8.007937 | 7.156023 | 4.641980 | — | — | — |
| Other work inside `collect()` | 0.081607 | 0.199381 | 0.073011 | 0.067020 | — | — | — |
| Public `collect()` | 5.075217 | 8.207318 | 7.229034 | 4.709000 | 2.318495 | — | — |
| Arrow export | 0.234743 | 0.230500 | 0.232807 | 0.250501 | 0.214507 | — | — |
| Execution through Arrow | 5.309960 | 8.437819 | 7.461841 | 4.959501 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.348281 | 8.479100 | 7.500568 | 4.998137 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.519807 | 8.652474 | 7.673535 | 5.175724 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014491 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156139 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171526 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038321 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.993610 | — | — | — |
| Other work inside `collect()` | 0.081607 | — | — | — |
| Public `collect()` | 5.075217 | 2.318495 | — | — |
| Arrow export | 0.234743 | 0.214507 | — | — |
| Execution through Arrow | 5.309960 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.348281 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.519807 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.323812 | 0.332927 | 0.990885 | 32.4% |
| Direct joins, outer joins and fanout | 22 | 0.987736 | 0.429731 | 0.558005 | 18.3% |
| Wide scans | 4 | 0.582082 | 0.204993 | 0.377089 | 12.3% |
| Repeated inputs and subqueries | 9 | 0.540063 | 0.192092 | 0.347971 | 11.4% |
| Grouping and DISTINCT | 30 | 0.913434 | 0.638792 | 0.274643 | 9.0% |
| Lookups and filters | 19 | 0.386335 | 0.158682 | 0.227653 | 7.5% |
| Decimal and conditional reductions | 2 | 0.208943 | 0.032820 | 0.176124 | 5.8% |
| Top-K | 9 | 0.340203 | 0.263112 | 0.077091 | 2.5% |
| Sets | 2 | 0.052474 | 0.036130 | 0.016344 | 0.5% |
| Windows | 1 | 0.013199 | 0.004359 | 0.008839 | 0.3% |
| **All common answers** | 109 | 5.348281 | 2.293637 | 3.054644 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.17% | 0.004015 | 1.806340 | 0.019352 | 0.001912 | 1.831619 |
| Joins | 24 | 25.40% | 0.003396 | 1.268355 | 0.014371 | 0.001529 | 1.287652 |
| Grouping | 24 | 14.51% | 0.007692 | 0.724608 | 0.014640 | 0.047071 | 0.794010 |
| Wide scans | 4 | 10.48% | 0.004991 | 0.523172 | 0.005494 | 0.048426 | 0.582082 |
| Top-K | 9 | 6.65% | 0.001136 | 0.332139 | 0.006181 | 0.000747 | 0.340203 |
| Filters | 10 | 2.83% | 0.001508 | 0.141204 | 0.005505 | 0.000614 | 0.148830 |
| Lookups | 9 | 1.55% | 0.014516 | 0.077238 | 0.011793 | 0.133959 | 0.237505 |
| Distinct | 5 | 1.15% | 0.000633 | 0.057187 | 0.002579 | 0.000308 | 0.060706 |
| Sets | 2 | 1.02% | 0.000280 | 0.050935 | 0.001137 | 0.000123 | 0.052474 |
| Windows | 1 | 0.25% | 0.000155 | 0.012433 | 0.000556 | 0.000054 | 0.013199 |
| **All common answers** | 109 | 100.00% | 0.038321 | 4.993610 | 0.081607 | 0.234743 | 5.348281 |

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
| Standard (80) | 3.174806 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.831619 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.341855 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.831619 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.287652 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.794010 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.582082 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.340203 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237505 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148830 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060706 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052474 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013199 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.831619 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.034420 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.902166 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.759201 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.341855 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259146 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.219874 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.019403 | 5.798531 | -0.220871 |
| Including session setup | 6.198003 | 5.970058 | -0.227945 |

**Retain** on the SQL-through-Arrow total.
