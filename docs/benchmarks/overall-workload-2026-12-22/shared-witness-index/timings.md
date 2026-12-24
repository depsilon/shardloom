## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014732 | 0.014611 | 0.014701 | 0.014898 |
| Context creation | 0.158693 | 0.155961 | 0.157791 | 0.161276 |
| Registration | 0.000972 | 0.000891 | 0.000908 | 0.000914 |
| Session setup | 0.174397 | 0.171463 | 0.173400 | 0.177088 |
| SQL declaration | 0.043016 | 0.044078 | 0.042475 | 0.043237 |
| Engine execution | 10.161700 | 18.798975 | 14.508988 | 9.659888 |
| Other work inside `collect()` | 0.078789 | 0.198490 | 0.069375 | 0.063069 |
| Public `collect()` | 10.240489 | 18.997464 | 14.578363 | 9.722957 |
| Arrow export | 0.271991 | 0.272186 | 0.271345 | 0.277835 |
| Execution through Arrow | 10.512480 | 19.269650 | 14.849707 | 10.000792 |
| **SQL through Arrow** | 10.555496 | 19.313728 | 14.892183 | 10.044028 |
| **With session setup** | 10.729893 | 19.485191 | 15.065583 | 10.221116 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099481 | 0.555637 | 0.657177 | 0.266645 |
| Filters | 10 | 0.134380 | 0.243022 | 0.187318 | 0.087213 |
| Grouping | 25 | 1.176577 | 1.988945 | 1.662144 | 1.153969 |
| Distinct | 5 | 0.169319 | 0.183985 | 0.202684 | 0.150968 |
| Top-K | 9 | 0.566254 | 1.407867 | 1.815133 | 0.812602 |
| Joins | 24 | 1.324288 | 3.348644 | 1.865726 | 1.301216 |
| Sets | 2 | 0.145324 | 0.155807 | 0.137455 | 0.092922 |
| Windows | 1 | 0.042506 | 0.094647 | 0.041234 | 0.046156 |
| Wide scans | 4 | 0.606740 | 0.001032 | 0.782279 | 0.433617 |
| TPC-H | 22 | 5.896831 | 10.819389 | 7.157837 | 5.314580 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251031 | 0.723506 | 0.806606 | 0.421310 |
| Filters | 10 | 0.141768 | 0.257922 | 0.193944 | 0.093665 |
| Grouping | 25 | 1.243871 | 2.072140 | 1.726840 | 1.218098 |
| Distinct | 5 | 0.172997 | 0.191460 | 0.205800 | 0.153990 |
| Top-K | 9 | 0.574322 | 1.431812 | 1.821667 | 0.818623 |
| Joins | 24 | 1.343558 | 3.384851 | 1.883789 | 1.317941 |
| Sets | 2 | 0.146832 | 0.158740 | 0.138816 | 0.094268 |
| Windows | 1 | 0.043241 | 0.096039 | 0.041921 | 0.046846 |
| Wide scans | 4 | 0.661871 | 0.065172 | 0.834934 | 0.487436 |
| TPC-H | 22 | 5.976005 | 10.932087 | 7.237866 | 5.391851 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014732 | 0.014611 | 0.014701 | 0.014898 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158693 | 0.155961 | 0.157791 | 0.161276 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000972 | 0.000891 | 0.000908 | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174397 | 0.171463 | 0.173400 | 0.177088 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037961 | 0.039460 | 0.037625 | 0.038000 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.560435 | 18.086673 | 13.794856 | 9.043971 | — | — | — |
| Other work inside `collect()` | 0.076603 | 0.194173 | 0.067327 | 0.061112 | — | — | — |
| Public `collect()` | 9.637038 | 18.280846 | 13.862183 | 9.105083 | 2.318495 | — | — |
| Arrow export | 0.224444 | 0.222731 | 0.221443 | 0.228981 | 0.214507 | — | — |
| Execution through Arrow | 9.861482 | 18.503577 | 14.083626 | 9.334064 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.899443 | 18.543037 | 14.121252 | 9.372065 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.073840 | 18.714500 | 14.294652 | 9.549153 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014732 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158693 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000972 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174397 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037961 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.560435 | — | — | — |
| Other work inside `collect()` | 0.076603 | — | — | — |
| Public `collect()` | 9.637038 | 2.318495 | — | — |
| Arrow export | 0.224444 | 0.214507 | — | — |
| Execution through Arrow | 9.861482 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.899443 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.073840 | 2.863094 | 3.470457 | 3.330499 |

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
| Repeated inputs and subqueries | 9 | 2.463003 | 0.192092 | 2.270911 | 29.9% |
| Selective joins and late payloads | 11 | 2.547285 | 0.332927 | 2.214359 | 29.1% |
| Direct joins, outer joins and fanout | 22 | 1.302312 | 0.429731 | 0.872581 | 11.5% |
| Grouping and DISTINCT | 30 | 1.466113 | 0.638792 | 0.827321 | 10.9% |
| Wide scans | 4 | 0.661871 | 0.204993 | 0.456878 | 6.0% |
| Top-K | 9 | 0.574322 | 0.263112 | 0.311210 | 4.1% |
| Decimal and conditional reductions | 2 | 0.301666 | 0.032820 | 0.268847 | 3.5% |
| Lookups and filters | 19 | 0.392798 | 0.158682 | 0.234116 | 3.1% |
| Sets | 2 | 0.146832 | 0.036130 | 0.110701 | 1.5% |
| Windows | 1 | 0.043241 | 0.004359 | 0.038882 | 0.5% |
| **All common answers** | 109 | 9.899443 | 2.293637 | 7.605806 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 55.74% | 0.004118 | 5.329137 | 0.019158 | 0.001847 | 5.354260 |
| Joins | 24 | 13.85% | 0.003311 | 1.324288 | 0.014437 | 0.001523 | 1.343558 |
| Grouping | 24 | 11.96% | 0.007739 | 1.143006 | 0.013700 | 0.045119 | 1.209564 |
| Wide scans | 4 | 6.35% | 0.004909 | 0.606740 | 0.004517 | 0.045704 | 0.661871 |
| Top-K | 9 | 5.92% | 0.001154 | 0.566254 | 0.006179 | 0.000735 | 0.574322 |
| Distinct | 5 | 1.77% | 0.000650 | 0.169319 | 0.002705 | 0.000323 | 0.172997 |
| Sets | 2 | 1.52% | 0.000291 | 0.145324 | 0.001095 | 0.000121 | 0.146832 |
| Filters | 10 | 1.41% | 0.001459 | 0.134380 | 0.005322 | 0.000607 | 0.141768 |
| Lookups | 9 | 1.04% | 0.014191 | 0.099481 | 0.008949 | 0.128410 | 0.251031 |
| Windows | 1 | 0.44% | 0.000139 | 0.042506 | 0.000540 | 0.000055 | 0.043241 |
| **All common answers** | 109 | 100.00% | 0.037961 | 9.560435 | 0.076603 | 0.224444 | 9.899443 |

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
| TPC-H (21) | 5.354260 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.059627 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.485556 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.354260 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.343558 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.209564 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.661871 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.574322 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.251031 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172997 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.146832 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141768 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043241 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.354260 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.315817 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.088362 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.975462 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.485556 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.357902 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.322085 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.656180 | 10.555496 | -0.100685 |
| Including session setup | 10.830310 | 10.729893 | -0.100417 |

**Retain** on the SQL-through-Arrow total.
