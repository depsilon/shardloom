## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014639 | 0.014719 | 0.014551 | 0.014626 |
| Context creation | 0.157490 | 0.156994 | 0.156748 | 0.157256 |
| Registration | 0.000887 | 0.000891 | 0.000904 | 0.000897 |
| Session setup | 0.173017 | 0.172603 | 0.172203 | 0.172779 |
| SQL declaration | 0.043838 | 0.044824 | 0.043017 | 0.042769 |
| Engine execution | 4.526944 | 7.815624 | 6.391136 | 3.877433 |
| Other work inside `collect()` | 0.084547 | 0.204620 | 0.074803 | 0.068774 |
| Public `collect()` | 4.611490 | 8.020244 | 6.465938 | 3.946208 |
| Arrow export | 0.280363 | 0.270907 | 0.268075 | 0.280006 |
| Execution through Arrow | 4.891853 | 8.291151 | 6.734014 | 4.226213 |
| **SQL through Arrow** | 4.935691 | 8.335975 | 6.777030 | 4.268982 |
| **With session setup** | 5.108708 | 8.508578 | 6.949233 | 4.441760 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077669 | 0.484049 | 0.321110 | 0.199042 |
| Filters | 10 | 0.129924 | 0.265986 | 0.160001 | 0.082210 |
| Grouping | 25 | 0.677516 | 1.080314 | 0.982581 | 0.623440 |
| Distinct | 5 | 0.059102 | 0.088129 | 0.060925 | 0.038473 |
| Top-K | 9 | 0.314621 | 0.585070 | 0.804492 | 0.299051 |
| Joins | 24 | 0.926221 | 2.120855 | 1.118523 | 0.819103 |
| Sets | 2 | 0.050329 | 0.056941 | 0.048211 | 0.029395 |
| Windows | 1 | 0.011875 | 0.043621 | 0.013641 | 0.014209 |
| Wide scans | 4 | 0.297774 | 0.000704 | 0.446891 | 0.131688 |
| TPC-H | 22 | 1.981913 | 3.089955 | 2.434761 | 1.640821 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238105 | 0.654327 | 0.473837 | 0.358342 |
| Filters | 10 | 0.137530 | 0.281035 | 0.166724 | 0.088723 |
| Grouping | 25 | 0.748471 | 1.167765 | 1.048630 | 0.693339 |
| Distinct | 5 | 0.062635 | 0.095269 | 0.063987 | 0.041417 |
| Top-K | 9 | 0.322709 | 0.609900 | 0.811244 | 0.305141 |
| Joins | 24 | 0.945539 | 2.156877 | 1.135858 | 0.835538 |
| Sets | 2 | 0.051876 | 0.059999 | 0.049553 | 0.031262 |
| Windows | 1 | 0.012646 | 0.045115 | 0.014309 | 0.014843 |
| Wide scans | 4 | 0.354354 | 0.066955 | 0.499093 | 0.183112 |
| TPC-H | 22 | 2.061826 | 3.198731 | 2.513794 | 1.717265 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014639 | 0.014719 | 0.014551 | 0.014626 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157490 | 0.156994 | 0.156748 | 0.157256 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000887 | 0.000891 | 0.000904 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173017 | 0.172603 | 0.172203 | 0.172779 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038956 | 0.040028 | 0.038279 | 0.037942 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.219899 | 7.366562 | 6.013320 | 3.588337 | — | — | — |
| Other work inside `collect()` | 0.081429 | 0.199214 | 0.071893 | 0.065984 | — | — | — |
| Public `collect()` | 4.301327 | 7.565776 | 6.085213 | 3.654321 | 2.318495 | — | — |
| Arrow export | 0.232784 | 0.223497 | 0.220230 | 0.232545 | 0.214507 | — | — |
| Execution through Arrow | 4.534111 | 7.789273 | 6.305443 | 3.886866 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.573067 | 7.829301 | 6.343722 | 3.924808 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.746083 | 8.001905 | 6.515925 | 4.097587 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014639 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157490 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000887 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173017 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038956 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.219899 | — | — | — |
| Other work inside `collect()` | 0.081429 | — | — | — |
| Public `collect()` | 4.301327 | 2.318495 | — | — |
| Arrow export | 0.232784 | 0.214507 | — | — |
| Execution through Arrow | 4.534111 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.573067 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.746083 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.201173 | 0.332927 | 0.868246 | 38.1% |
| Repeated inputs and subqueries | 9 | 0.521218 | 0.192092 | 0.329126 | 14.4% |
| Direct joins, outer joins and fanout | 22 | 0.748472 | 0.429731 | 0.318741 | 14.0% |
| Lookups and filters | 19 | 0.375635 | 0.158682 | 0.216953 | 9.5% |
| Grouping and DISTINCT | 30 | 0.825263 | 0.638792 | 0.186471 | 8.2% |
| Wide scans | 4 | 0.354354 | 0.204993 | 0.149361 | 6.6% |
| Decimal and conditional reductions | 2 | 0.159721 | 0.032820 | 0.126902 | 5.6% |
| Top-K | 9 | 0.322709 | 0.263112 | 0.059598 | 2.6% |
| Sets | 2 | 0.051876 | 0.036130 | 0.015746 | 0.7% |
| Windows | 1 | 0.012646 | 0.004359 | 0.008287 | 0.4% |
| **All common answers** | 109 | 4.573067 | 2.293637 | 2.279430 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.49% | 0.003960 | 1.708517 | 0.019251 | 0.001856 | 1.733583 |
| Joins | 24 | 21.95% | 0.003335 | 0.926221 | 0.014416 | 0.001568 | 0.945539 |
| Grouping | 24 | 15.26% | 0.007866 | 0.643867 | 0.014610 | 0.047745 | 0.714089 |
| Top-K | 9 | 7.46% | 0.001108 | 0.314621 | 0.006220 | 0.000761 | 0.322709 |
| Wide scans | 4 | 7.06% | 0.005297 | 0.297774 | 0.005492 | 0.045791 | 0.354354 |
| Filters | 10 | 3.08% | 0.001496 | 0.129924 | 0.005507 | 0.000604 | 0.137530 |
| Lookups | 9 | 1.84% | 0.014814 | 0.077669 | 0.011643 | 0.133979 | 0.238105 |
| Distinct | 5 | 1.40% | 0.000634 | 0.059102 | 0.002593 | 0.000306 | 0.062635 |
| Sets | 2 | 1.19% | 0.000287 | 0.050329 | 0.001141 | 0.000120 | 0.051876 |
| Windows | 1 | 0.28% | 0.000159 | 0.011875 | 0.000557 | 0.000055 | 0.012646 |
| **All common answers** | 109 | 100.00% | 0.038956 | 4.219899 | 0.081429 | 0.232784 | 4.573067 |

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
| Standard (80) | 2.530747 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.733583 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.308736 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.733583 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.945539 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.714089 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354354 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.322709 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238105 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137530 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062635 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051876 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012646 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.733583 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.833231 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.718488 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520506 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.308736 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.243617 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214906 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.935691 | 0.033294 |
| Including session setup | 5.072651 | 5.108708 | 0.036056 |

**Drop** on the SQL-through-Arrow total.
