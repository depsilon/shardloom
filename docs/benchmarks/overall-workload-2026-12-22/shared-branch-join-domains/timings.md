## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014643 | 0.014688 | 0.014450 | 0.014897 |
| Context creation | 0.158572 | 0.156719 | 0.156684 | 0.158635 |
| Registration | 0.000905 | 0.000888 | 0.000892 | 0.000914 |
| Session setup | 0.174121 | 0.172295 | 0.172027 | 0.174447 |
| SQL declaration | 0.043040 | 0.044449 | 0.043086 | 0.043116 |
| Engine execution | 4.082498 | 6.992678 | 5.553704 | 3.564545 |
| Other work inside `collect()` | 0.084319 | 0.201498 | 0.074369 | 0.068709 |
| Public `collect()` | 4.166817 | 7.194176 | 5.628074 | 3.633254 |
| Arrow export | 0.275842 | 0.272715 | 0.272559 | 0.281151 |
| Execution through Arrow | 4.442658 | 7.466891 | 5.900632 | 3.914405 |
| **SQL through Arrow** | 4.485699 | 7.511340 | 5.943718 | 3.957521 |
| **With session setup** | 4.659819 | 7.683635 | 6.115745 | 4.131968 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076617 | 0.497175 | 0.319693 | 0.204659 |
| Filters | 10 | 0.128883 | 0.266811 | 0.158785 | 0.082278 |
| Grouping | 25 | 0.717304 | 1.164221 | 1.028210 | 0.683170 |
| Distinct | 5 | 0.057079 | 0.088066 | 0.061221 | 0.039424 |
| Top-K | 9 | 0.315523 | 0.579204 | 0.802372 | 0.303667 |
| Joins | 24 | 0.856540 | 1.569119 | 1.073520 | 0.796538 |
| Sets | 2 | 0.049519 | 0.058427 | 0.049251 | 0.029722 |
| Windows | 1 | 0.011837 | 0.042662 | 0.013558 | 0.014556 |
| Wide scans | 4 | 0.296513 | 0.000722 | 0.000418 | 0.131781 |
| TPC-H | 22 | 1.572684 | 2.726271 | 2.046677 | 1.278748 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233207 | 0.669495 | 0.475250 | 0.367415 |
| Filters | 10 | 0.136346 | 0.281648 | 0.165479 | 0.088773 |
| Grouping | 25 | 0.787042 | 1.251633 | 1.096243 | 0.749712 |
| Distinct | 5 | 0.060572 | 0.095263 | 0.064271 | 0.042257 |
| Top-K | 9 | 0.323536 | 0.603025 | 0.809183 | 0.309667 |
| Joins | 24 | 0.875984 | 1.604695 | 1.090720 | 0.812824 |
| Sets | 2 | 0.051064 | 0.061488 | 0.050613 | 0.031620 |
| Windows | 1 | 0.012547 | 0.044093 | 0.014216 | 0.015186 |
| Wide scans | 4 | 0.353232 | 0.065580 | 0.051983 | 0.183140 |
| TPC-H | 22 | 1.652168 | 2.834422 | 2.125761 | 1.356929 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014643 | 0.014688 | 0.014450 | 0.014897 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158572 | 0.156719 | 0.156684 | 0.158635 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000888 | 0.000892 | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174121 | 0.172295 | 0.172027 | 0.174447 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038078 | 0.039661 | 0.038255 | 0.037982 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.879114 | 6.687973 | 5.279693 | 3.372014 | — | — | — |
| Other work inside `collect()` | 0.081200 | 0.196131 | 0.071491 | 0.065771 | — | — | — |
| Public `collect()` | 3.960314 | 6.884104 | 5.351184 | 3.437785 | 2.318495 | — | — |
| Arrow export | 0.228698 | 0.226463 | 0.224623 | 0.232641 | 0.214507 | — | — |
| Execution through Arrow | 4.189013 | 7.110567 | 5.575807 | 3.670426 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.227091 | 7.150228 | 5.614062 | 3.708408 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.401212 | 7.322523 | 5.786088 | 3.882855 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014643 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158572 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174121 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038078 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.879114 | — | — | — |
| Other work inside `collect()` | 0.081200 | — | — | — |
| Public `collect()` | 3.960314 | 2.318495 | — | — |
| Arrow export | 0.228698 | 0.214507 | — | — |
| Execution through Arrow | 4.189013 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.227091 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.401212 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.907445 | 0.332927 | 0.574519 | 29.7% |
| Direct joins, outer joins and fanout | 22 | 0.728763 | 0.429731 | 0.299032 | 15.5% |
| Repeated inputs and subqueries | 9 | 0.460044 | 0.192092 | 0.267952 | 13.9% |
| Grouping and DISTINCT | 30 | 0.861851 | 0.638792 | 0.223059 | 11.5% |
| Lookups and filters | 19 | 0.369553 | 0.158682 | 0.210871 | 10.9% |
| Wide scans | 4 | 0.353232 | 0.204993 | 0.148239 | 7.7% |
| Decimal and conditional reductions | 2 | 0.159057 | 0.032820 | 0.126237 | 6.5% |
| Top-K | 9 | 0.323536 | 0.263112 | 0.060424 | 3.1% |
| Sets | 2 | 0.051064 | 0.036130 | 0.014934 | 0.8% |
| Windows | 1 | 0.012547 | 0.004359 | 0.008188 | 0.4% |
| **All common answers** | 109 | 4.227091 | 2.293637 | 1.933454 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.15% | 0.003896 | 1.402232 | 0.019242 | 0.001844 | 1.427214 |
| Joins | 24 | 22.08% | 0.003378 | 0.856540 | 0.014549 | 0.001517 | 0.875984 |
| Grouping | 24 | 17.64% | 0.007715 | 0.684372 | 0.014656 | 0.046646 | 0.753389 |
| Top-K | 9 | 8.13% | 0.001114 | 0.315523 | 0.006154 | 0.000745 | 0.323536 |
| Wide scans | 4 | 7.64% | 0.005060 | 0.296513 | 0.005447 | 0.046211 | 0.353232 |
| Filters | 10 | 3.32% | 0.001471 | 0.128883 | 0.005397 | 0.000595 | 0.136346 |
| Lookups | 9 | 1.98% | 0.014398 | 0.076617 | 0.011518 | 0.130674 | 0.233207 |
| Distinct | 5 | 1.47% | 0.000613 | 0.057079 | 0.002580 | 0.000300 | 0.060572 |
| Sets | 2 | 1.28% | 0.000290 | 0.049519 | 0.001137 | 0.000118 | 0.051064 |
| Windows | 1 | 0.31% | 0.000142 | 0.011837 | 0.000522 | 0.000047 | 0.012547 |
| **All common answers** | 109 | 100.00% | 0.038078 | 3.879114 | 0.081200 | 0.228698 | 4.227091 |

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
| Standard (80) | 2.480678 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.427214 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.319200 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.427214 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.875984 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.753389 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353232 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323536 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233207 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136346 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060572 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051064 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012547 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.427214 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.845375 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.645404 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519430 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.319200 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.255350 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.215119 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.581720 | 4.485699 | -0.096021 |
| Including session setup | 4.753994 | 4.659819 | -0.094175 |

**Retain** on the SQL-through-Arrow total.
