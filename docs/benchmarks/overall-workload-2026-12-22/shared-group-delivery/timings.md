## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014809 | 0.014676 | 0.014531 | 0.014702 |
| Context creation | 0.159256 | 0.158304 | 0.156905 | 0.158938 |
| Registration | 0.000918 | 0.000897 | 0.000898 | 0.000907 |
| Session setup | 0.174983 | 0.173877 | 0.172333 | 0.174546 |
| SQL declaration | 0.043335 | 0.044018 | 0.042230 | 0.042469 |
| Engine execution | 6.065731 | 10.797509 | 8.890957 | 5.789903 |
| Other work inside `collect()` | 0.078903 | 0.193217 | 0.068408 | 0.063146 |
| Public `collect()` | 6.144634 | 10.990727 | 8.959365 | 5.853049 |
| Arrow export | 0.279305 | 0.279507 | 0.272869 | 0.278534 |
| Execution through Arrow | 6.423939 | 11.270233 | 9.232234 | 6.131583 |
| **SQL through Arrow** | 6.467274 | 11.314251 | 9.274464 | 6.174052 |
| **With session setup** | 6.642257 | 11.488128 | 9.446798 | 6.348599 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077523 | 0.452220 | 0.319356 | 0.208305 |
| Filters | 10 | 0.133444 | 0.241702 | 0.181935 | 0.088122 |
| Grouping | 25 | 0.918445 | 1.680457 | 1.467309 | 0.928471 |
| Distinct | 5 | 0.167913 | 0.181310 | 0.204009 | 0.153134 |
| Top-K | 9 | 0.351569 | 1.239864 | 1.128413 | 0.633207 |
| Joins | 24 | 1.340848 | 3.197530 | 1.808713 | 1.253129 |
| Sets | 2 | 0.049433 | 0.074329 | 0.051597 | 0.029518 |
| Windows | 1 | 0.038819 | 0.094635 | 0.042125 | 0.041969 |
| Wide scans | 4 | 0.600542 | 0.000737 | 0.770535 | 0.441199 |
| TPC-H | 22 | 2.387194 | 3.634725 | 2.916967 | 2.012847 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233460 | 0.623758 | 0.468549 | 0.365064 |
| Filters | 10 | 0.140961 | 0.256724 | 0.188679 | 0.094656 |
| Grouping | 25 | 0.986244 | 1.765958 | 1.531385 | 0.991884 |
| Distinct | 5 | 0.171473 | 0.188417 | 0.207099 | 0.156137 |
| Top-K | 9 | 0.359674 | 1.263362 | 1.135095 | 0.639130 |
| Joins | 24 | 1.360259 | 3.233384 | 1.825750 | 1.269414 |
| Sets | 2 | 0.050968 | 0.077168 | 0.052929 | 0.031413 |
| Windows | 1 | 0.039557 | 0.096059 | 0.042785 | 0.042624 |
| Wide scans | 4 | 0.656340 | 0.064619 | 0.825350 | 0.494561 |
| TPC-H | 22 | 2.468337 | 3.744802 | 2.996843 | 2.089170 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014809 | 0.014676 | 0.014531 | 0.014702 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159256 | 0.158304 | 0.156905 | 0.158938 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000918 | 0.000897 | 0.000898 | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174983 | 0.173877 | 0.172333 | 0.174546 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038121 | 0.039261 | 0.037482 | 0.037451 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.663136 | 10.264804 | 8.406226 | 5.390543 | — | — | — |
| Other work inside `collect()` | 0.076698 | 0.188883 | 0.066469 | 0.061235 | — | — | — |
| Public `collect()` | 5.739834 | 10.453687 | 8.472694 | 5.451778 | 2.318495 | — | — |
| Arrow export | 0.229879 | 0.228968 | 0.223231 | 0.230350 | 0.214507 | — | — |
| Execution through Arrow | 5.969714 | 10.682655 | 8.695925 | 5.682128 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.007834 | 10.721916 | 8.733407 | 5.719580 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.182818 | 10.895793 | 8.905740 | 5.894126 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014809 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159256 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000918 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174983 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038121 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.663136 | — | — | — |
| Other work inside `collect()` | 0.076698 | — | — | — |
| Public `collect()` | 5.739834 | 2.318495 | — | — |
| Arrow export | 0.229879 | 0.214507 | — | — |
| Execution through Arrow | 5.969714 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.007834 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.182818 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.411448 | 0.332927 | 1.078521 | 29.0% |
| Direct joins, outer joins and fanout | 22 | 1.012245 | 0.429731 | 0.582514 | 15.7% |
| Grouping and DISTINCT | 30 | 1.206967 | 0.638792 | 0.568175 | 15.3% |
| Repeated inputs and subqueries | 9 | 0.687530 | 0.192092 | 0.495438 | 13.3% |
| Wide scans | 4 | 0.656340 | 0.204993 | 0.451347 | 12.2% |
| Lookups and filters | 19 | 0.374421 | 0.158682 | 0.215739 | 5.8% |
| Decimal and conditional reductions | 2 | 0.208684 | 0.032820 | 0.175864 | 4.7% |
| Top-K | 9 | 0.359674 | 0.263112 | 0.096563 | 2.6% |
| Windows | 1 | 0.039557 | 0.004359 | 0.035198 | 0.9% |
| Sets | 2 | 0.050968 | 0.036130 | 0.014838 | 0.4% |
| **All common answers** | 109 | 6.007834 | 2.293637 | 3.714197 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.63% | 0.003985 | 2.017507 | 0.019227 | 0.001793 | 2.042511 |
| Joins | 24 | 23.68% | 0.003368 | 1.340848 | 0.014507 | 0.001535 | 1.360259 |
| Grouping | 24 | 15.64% | 0.007654 | 0.885538 | 0.013655 | 0.045784 | 0.952631 |
| Wide scans | 4 | 10.60% | 0.004959 | 0.600542 | 0.004542 | 0.046297 | 0.656340 |
| Top-K | 9 | 6.21% | 0.001127 | 0.351569 | 0.006225 | 0.000753 | 0.359674 |
| Distinct | 5 | 2.97% | 0.000647 | 0.167913 | 0.002598 | 0.000314 | 0.171473 |
| Filters | 10 | 2.36% | 0.001466 | 0.133444 | 0.005436 | 0.000615 | 0.140961 |
| Lookups | 9 | 1.37% | 0.014498 | 0.077523 | 0.008837 | 0.132602 | 0.233460 |
| Sets | 2 | 0.87% | 0.000268 | 0.049433 | 0.001141 | 0.000127 | 0.050968 |
| Windows | 1 | 0.69% | 0.000149 | 0.038819 | 0.000530 | 0.000059 | 0.039557 |
| **All common answers** | 109 | 100.00% | 0.038121 | 5.663136 | 0.076698 | 0.229879 | 6.007834 |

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
| Standard (80) | 3.572412 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.042511 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.392911 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.042511 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.360259 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.952631 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.656340 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.359674 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233460 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171473 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.140961 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.050968 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.039557 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.042511 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.108096 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.069474 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.832019 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.392911 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.318676 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.244147 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.429349 | 6.467274 | 0.037925 |
| Including session setup | 6.603194 | 6.642257 | 0.039063 |

**Drop** on the SQL-through-Arrow total.
