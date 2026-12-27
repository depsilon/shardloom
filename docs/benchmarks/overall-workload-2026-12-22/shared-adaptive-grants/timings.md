## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014619 | 0.014597 | 0.014665 | 0.014557 |
| Context creation | 0.156709 | 0.155656 | 0.156373 | 0.156460 |
| Registration | 0.000893 | 0.000889 | 0.000896 | 0.000893 |
| Session setup | 0.172221 | 0.171142 | 0.171934 | 0.171910 |
| SQL declaration | 0.042601 | 0.044033 | 0.042504 | 0.042557 |
| Engine execution | 5.924828 | 10.712728 | 8.771067 | 5.737226 |
| Other work inside `collect()` | 0.077703 | 0.192457 | 0.068288 | 0.063151 |
| Public `collect()` | 6.002531 | 10.905185 | 8.839355 | 5.800377 |
| Arrow export | 0.277094 | 0.272258 | 0.273550 | 0.281989 |
| Execution through Arrow | 6.279626 | 11.177443 | 9.112905 | 6.082366 |
| **SQL through Arrow** | 6.322227 | 11.221476 | 9.155409 | 6.124924 |
| **With session setup** | 6.494448 | 11.392618 | 9.327343 | 6.296833 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078121 | 0.449595 | 0.318967 | 0.205575 |
| Filters | 10 | 0.134468 | 0.242824 | 0.181988 | 0.087288 |
| Grouping | 25 | 0.914470 | 1.669777 | 1.490379 | 0.928928 |
| Distinct | 5 | 0.167558 | 0.182261 | 0.202541 | 0.153862 |
| Top-K | 9 | 0.351519 | 1.206330 | 1.130000 | 0.634536 |
| Joins | 24 | 1.327108 | 3.267937 | 1.824069 | 1.252281 |
| Sets | 2 | 0.049990 | 0.075259 | 0.054379 | 0.029437 |
| Windows | 1 | 0.012001 | 0.068237 | 0.013638 | 0.014286 |
| Wide scans | 4 | 0.603710 | 0.000721 | 0.775351 | 0.441781 |
| TPC-H | 22 | 2.285882 | 3.549786 | 2.779754 | 1.989252 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234841 | 0.618367 | 0.470647 | 0.361699 |
| Filters | 10 | 0.141981 | 0.257760 | 0.188710 | 0.093912 |
| Grouping | 25 | 0.981172 | 1.752477 | 1.554125 | 0.995567 |
| Distinct | 5 | 0.171033 | 0.189398 | 0.205635 | 0.156878 |
| Top-K | 9 | 0.359543 | 1.229711 | 1.136689 | 0.640539 |
| Joins | 24 | 1.346334 | 3.303739 | 1.841297 | 1.268865 |
| Sets | 2 | 0.051521 | 0.078067 | 0.055738 | 0.031325 |
| Windows | 1 | 0.012724 | 0.069624 | 0.014272 | 0.014952 |
| Wide scans | 4 | 0.657859 | 0.064866 | 0.829213 | 0.495763 |
| TPC-H | 22 | 2.365219 | 3.657467 | 2.859082 | 2.065424 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014619 | 0.014597 | 0.014665 | 0.014557 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156709 | 0.155656 | 0.156373 | 0.156460 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000893 | 0.000889 | 0.000896 | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172221 | 0.171142 | 0.171934 | 0.171910 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037881 | 0.039383 | 0.037618 | 0.037827 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.519098 | 10.189259 | 8.285696 | 5.339751 | — | — | — |
| Other work inside `collect()` | 0.075654 | 0.188176 | 0.066377 | 0.061319 | — | — | — |
| Public `collect()` | 5.594752 | 10.377434 | 8.352072 | 5.401070 | 2.318495 | — | — |
| Arrow export | 0.228500 | 0.224289 | 0.224342 | 0.233678 | 0.214507 | — | — |
| Execution through Arrow | 5.823251 | 10.601723 | 8.576415 | 5.634748 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.861133 | 10.641106 | 8.614033 | 5.672575 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.033354 | 10.812248 | 8.785967 | 5.844484 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014619 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156709 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172221 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037881 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.519098 | — | — | — |
| Other work inside `collect()` | 0.075654 | — | — | — |
| Public `collect()` | 5.594752 | 2.318495 | — | — |
| Arrow export | 0.228500 | 0.214507 | — | — |
| Execution through Arrow | 5.823251 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.861133 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.033354 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.379473 | 0.332927 | 1.046547 | 29.3% |
| Direct joins, outer joins and fanout | 22 | 1.003857 | 0.429731 | 0.574126 | 16.1% |
| Grouping and DISTINCT | 30 | 1.192090 | 0.638792 | 0.553298 | 15.5% |
| Wide scans | 4 | 0.657859 | 0.204993 | 0.452866 | 12.7% |
| Repeated inputs and subqueries | 9 | 0.620958 | 0.192092 | 0.428866 | 12.0% |
| Lookups and filters | 19 | 0.376822 | 0.158682 | 0.218140 | 6.1% |
| Decimal and conditional reductions | 2 | 0.206286 | 0.032820 | 0.173466 | 4.9% |
| Top-K | 9 | 0.359543 | 0.263112 | 0.096431 | 2.7% |
| Sets | 2 | 0.051521 | 0.036130 | 0.015391 | 0.4% |
| Windows | 1 | 0.012724 | 0.004359 | 0.008365 | 0.2% |
| **All common answers** | 109 | 5.861133 | 2.293637 | 3.567496 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 34.71% | 0.003932 | 1.915547 | 0.018964 | 0.001787 | 1.940230 |
| Joins | 24 | 24.05% | 0.003381 | 1.327108 | 0.014308 | 0.001537 | 1.346334 |
| Grouping | 24 | 15.93% | 0.007655 | 0.879075 | 0.013475 | 0.044861 | 0.945067 |
| Wide scans | 4 | 10.94% | 0.004896 | 0.603710 | 0.004480 | 0.044773 | 0.657859 |
| Top-K | 9 | 6.37% | 0.001115 | 0.351519 | 0.006159 | 0.000750 | 0.359543 |
| Distinct | 5 | 3.04% | 0.000613 | 0.167558 | 0.002556 | 0.000307 | 0.171033 |
| Filters | 10 | 2.44% | 0.001486 | 0.134468 | 0.005396 | 0.000631 | 0.141981 |
| Lookups | 9 | 1.42% | 0.014363 | 0.078121 | 0.008675 | 0.133681 | 0.234841 |
| Sets | 2 | 0.91% | 0.000288 | 0.049990 | 0.001120 | 0.000123 | 0.051521 |
| Windows | 1 | 0.22% | 0.000152 | 0.012001 | 0.000521 | 0.000049 | 0.012724 |
| **All common answers** | 109 | 100.00% | 0.037881 | 5.519098 | 0.075654 | 0.228500 | 5.861133 |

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
| Standard (80) | 3.527697 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.940230 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.393205 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.940230 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.346334 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.945067 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.657859 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.359543 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234841 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171033 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141981 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051521 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012724 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.940230 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.092387 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.060200 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.833792 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.393205 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.297238 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.244081 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.337345 | 6.322227 | -0.015118 |
| Including session setup | 6.511286 | 6.494448 | -0.016838 |

**Retain** on the SQL-through-Arrow total.
