## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014811 | 0.014665 | 0.014459 | 0.014822 |
| Context creation | 0.159779 | 0.157608 | 0.156375 | 0.158829 |
| Registration | 0.000906 | 0.000914 | 0.000905 | 0.000918 |
| Session setup | 0.175496 | 0.173188 | 0.171740 | 0.174569 |
| SQL declaration | 0.042808 | 0.044079 | 0.042393 | 0.042434 |
| Engine execution | 10.484002 | 19.044943 | 14.831529 | 9.874745 |
| Other work inside `collect()` | 0.077748 | 0.193472 | 0.068110 | 0.062791 |
| Public `collect()` | 10.561750 | 19.238414 | 14.899638 | 9.937536 |
| Arrow export | 0.279724 | 0.269779 | 0.271981 | 0.283881 |
| Execution through Arrow | 10.841474 | 19.508194 | 15.171619 | 10.221416 |
| **SQL through Arrow** | 10.884283 | 19.552272 | 15.214012 | 10.263851 |
| **With session setup** | 11.059779 | 19.725460 | 15.385752 | 10.438420 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096045 | 0.551096 | 0.651765 | 0.258739 |
| Filters | 10 | 0.134950 | 0.240061 | 0.185904 | 0.086914 |
| Grouping | 25 | 1.183391 | 1.979944 | 1.652194 | 1.160358 |
| Distinct | 5 | 0.164386 | 0.184588 | 0.196899 | 0.147824 |
| Top-K | 9 | 0.561353 | 1.396053 | 1.807475 | 0.795078 |
| Joins | 24 | 1.344627 | 3.355572 | 1.863994 | 1.276402 |
| Sets | 2 | 0.147904 | 0.155476 | 0.136586 | 0.090387 |
| Windows | 1 | 0.039434 | 0.097389 | 0.041127 | 0.040402 |
| Wide scans | 4 | 0.607996 | 0.001047 | 0.785003 | 0.433746 |
| TPC-H | 22 | 6.203918 | 11.083717 | 7.510582 | 5.584897 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249766 | 0.716326 | 0.801556 | 0.411429 |
| Filters | 10 | 0.142554 | 0.254866 | 0.192658 | 0.093554 |
| Grouping | 25 | 1.250846 | 2.062670 | 1.716648 | 1.228597 |
| Distinct | 5 | 0.167909 | 0.191993 | 0.199991 | 0.150948 |
| Top-K | 9 | 0.569298 | 1.419514 | 1.814146 | 0.801075 |
| Joins | 24 | 1.363629 | 3.391294 | 1.880984 | 1.292974 |
| Sets | 2 | 0.149410 | 0.158264 | 0.137901 | 0.091656 |
| Windows | 1 | 0.040155 | 0.098751 | 0.041779 | 0.041038 |
| Wide scans | 4 | 0.665258 | 0.064777 | 0.838428 | 0.487961 |
| TPC-H | 22 | 6.285460 | 11.193817 | 7.589923 | 5.664618 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014811 | 0.014665 | 0.014459 | 0.014822 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159779 | 0.157608 | 0.156375 | 0.158829 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000914 | 0.000905 | 0.000918 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175496 | 0.173188 | 0.171740 | 0.174569 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037909 | 0.039295 | 0.037716 | 0.037555 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.860353 | 18.190779 | 14.097774 | 9.246170 | — | — | — |
| Other work inside `collect()` | 0.075659 | 0.189045 | 0.066225 | 0.060912 | — | — | — |
| Public `collect()` | 9.936012 | 18.379824 | 14.163999 | 9.307082 | 2.318495 | — | — |
| Arrow export | 0.229311 | 0.220279 | 0.222707 | 0.232190 | 0.214507 | — | — |
| Execution through Arrow | 10.165324 | 18.600102 | 14.386705 | 9.539271 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.203232 | 18.639397 | 14.424422 | 9.576826 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.378729 | 18.812585 | 14.596161 | 9.751395 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014811 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159779 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175496 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037909 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.860353 | — | — | — |
| Other work inside `collect()` | 0.075659 | — | — | — |
| Public `collect()` | 9.936012 | 2.318495 | — | — |
| Arrow export | 0.229311 | 0.214507 | — | — |
| Execution through Arrow | 10.165324 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.203232 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.378729 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 56.95% | 0.004110 | 5.615015 | 0.018935 | 0.001815 | 5.639874 |
| Joins | 24 | 13.64% | 0.003299 | 1.344627 | 0.014162 | 0.001541 | 1.363629 |
| Grouping | 24 | 11.65% | 0.007572 | 1.148645 | 0.013575 | 0.045590 | 1.215382 |
| Wide scans | 4 | 6.17% | 0.005092 | 0.607996 | 0.004574 | 0.047596 | 0.665258 |
| Top-K | 9 | 5.69% | 0.001118 | 0.561353 | 0.006086 | 0.000742 | 0.569298 |
| Distinct | 5 | 1.67% | 0.000637 | 0.164386 | 0.002585 | 0.000301 | 0.167909 |
| Sets | 2 | 1.50% | 0.000276 | 0.147904 | 0.001115 | 0.000114 | 0.149410 |
| Filters | 10 | 1.37% | 0.001483 | 0.134950 | 0.005487 | 0.000634 | 0.142554 |
| Lookups | 9 | 0.97% | 0.014186 | 0.096045 | 0.008608 | 0.130926 | 0.249766 |
| Windows | 1 | 0.40% | 0.000136 | 0.039434 | 0.000532 | 0.000052 | 0.040155 |
| **All common answers** | 109 | 100.00% | 0.037909 | 9.860353 | 0.075659 | 0.229311 | 10.203232 |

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
| TPC-H (21) | 5.639874 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.075776 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487583 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.639874 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.363629 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.215382 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.665258 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.569298 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.249766 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.167909 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149410 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142554 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040155 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.639874 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.313201 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.107607 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.971880 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487583 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.357438 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.325650 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 11.000273 | 10.884283 | -0.115990 |
| Including session setup | 11.171805 | 11.059779 | -0.112026 |

**Retain** on the SQL-through-Arrow total.
