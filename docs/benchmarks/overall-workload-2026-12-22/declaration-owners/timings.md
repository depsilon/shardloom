## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014555 | 0.014601 | 0.014804 | 0.014252 |
| Context creation | 0.159453 | 0.156271 | 0.156598 | 0.156628 |
| Registration | 0.000895 | 0.000901 | 0.000898 | 0.000904 |
| Session setup | 0.174903 | 0.171772 | 0.172300 | 0.171784 |
| SQL declaration | 0.042844 | 0.043995 | 0.042155 | 0.042539 |
| Engine execution | 13.729307 | 19.666733 | 17.570425 | 12.642018 |
| Other work inside `collect()` | 0.078137 | 0.195931 | 0.069315 | 0.062348 |
| Public `collect()` | 13.807444 | 19.862664 | 17.639740 | 12.704366 |
| Arrow export | 0.275240 | 0.272462 | 0.270417 | 0.276662 |
| Execution through Arrow | 14.082685 | 20.135126 | 17.910157 | 12.981028 |
| **SQL through Arrow** | 14.125529 | 20.179120 | 17.952312 | 13.023567 |
| **With session setup** | 14.300432 | 20.350892 | 18.124612 | 13.195352 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097580 | 0.551772 | 0.653920 | 0.256323 |
| Filters | 10 | 0.134201 | 0.240762 | 0.185809 | 0.088092 |
| Grouping | 25 | 1.322030 | 2.138638 | 1.824683 | 1.319690 |
| Distinct | 5 | 0.547799 | 0.181855 | 0.669203 | 0.539769 |
| Top-K | 9 | 1.108512 | 1.395982 | 1.807934 | 0.817220 |
| Joins | 24 | 1.348555 | 3.318053 | 1.820866 | 1.270105 |
| Sets | 2 | 0.378006 | 0.156962 | 0.338633 | 0.286302 |
| Windows | 1 | 0.039579 | 0.095500 | 0.040466 | 0.044575 |
| Wide scans | 4 | 0.594413 | 0.001055 | 0.769179 | 0.424667 |
| TPC-H | 22 | 8.158633 | 11.586153 | 9.459731 | 7.595275 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250268 | 0.722094 | 0.803162 | 0.413170 |
| Filters | 10 | 0.141937 | 0.255657 | 0.192600 | 0.094721 |
| Grouping | 25 | 1.389982 | 2.222181 | 1.888566 | 1.383273 |
| Distinct | 5 | 0.551375 | 0.189207 | 0.673206 | 0.542810 |
| Top-K | 9 | 1.116418 | 1.420014 | 1.814689 | 0.823208 |
| Joins | 24 | 1.367554 | 3.353957 | 1.837831 | 1.286448 |
| Sets | 2 | 0.379607 | 0.159736 | 0.340010 | 0.287642 |
| Windows | 1 | 0.040344 | 0.096917 | 0.041106 | 0.045227 |
| Wide scans | 4 | 0.652329 | 0.065861 | 0.826762 | 0.479019 |
| TPC-H | 22 | 8.235715 | 11.693496 | 9.534379 | 7.668051 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014555 | 0.014601 | 0.014804 | 0.014252 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159453 | 0.156271 | 0.156598 | 0.156628 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000901 | 0.000898 | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174903 | 0.171772 | 0.172300 | 0.171784 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038185 | 0.039230 | 0.037466 | 0.037721 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.915077 | 18.734586 | 16.642354 | 11.807467 | — | — | — |
| Other work inside `collect()` | 0.076108 | 0.191579 | 0.067281 | 0.060576 | — | — | — |
| Public `collect()` | 12.991186 | 18.926165 | 16.709635 | 11.868043 | 2.318495 | — | — |
| Arrow export | 0.229062 | 0.225859 | 0.225862 | 0.232319 | 0.214507 | — | — |
| Execution through Arrow | 13.220248 | 19.152025 | 16.935497 | 12.100362 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.258433 | 19.191255 | 16.972963 | 12.138083 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.433336 | 19.363027 | 17.145263 | 12.309868 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014555 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159453 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174903 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038185 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.915077 | — | — | — |
| Other work inside `collect()` | 0.076108 | — | — | — |
| Public `collect()` | 12.991186 | 2.318495 | — | — |
| Arrow export | 0.229062 | 0.214507 | — | — |
| Execution through Arrow | 13.220248 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.258433 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.433336 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.13% | 0.004114 | 7.378287 | 0.018942 | 0.001854 | 7.403197 |
| Joins | 24 | 10.44% | 0.003309 | 1.348555 | 0.014156 | 0.001535 | 1.367554 |
| Grouping | 24 | 9.97% | 0.007718 | 1.288146 | 0.013682 | 0.045859 | 1.355405 |
| Top-K | 9 | 8.58% | 0.001091 | 1.108512 | 0.006069 | 0.000747 | 1.116418 |
| Wide scans | 4 | 4.60% | 0.004887 | 0.594413 | 0.004451 | 0.048578 | 0.652329 |
| Distinct | 5 | 4.24% | 0.000632 | 0.547799 | 0.002627 | 0.000317 | 0.551375 |
| Sets | 2 | 2.93% | 0.000287 | 0.378006 | 0.001186 | 0.000129 | 0.379607 |
| Filters | 10 | 1.04% | 0.001517 | 0.134201 | 0.005576 | 0.000643 | 0.141937 |
| Lookups | 9 | 0.76% | 0.014478 | 0.097580 | 0.008859 | 0.129352 | 0.250268 |
| Windows | 1 | 0.31% | 0.000152 | 0.039579 | 0.000561 | 0.000051 | 0.040344 |
| **All common answers** | 109 | 100.00% | 0.038185 | 12.915077 | 0.076108 | 0.229062 | 13.258433 |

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
| TPC-H (21) | 7.403197 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.217857 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.637379 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.403197 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.367554 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.355405 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.116418 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.652329 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.551375 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.379607 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.250268 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141937 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040344 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.403197 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.675201 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.506412 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.111127 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.637379 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.483667 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.441450 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 14.446875 | 14.125529 | -0.321347 |
| Including session setup | 14.618284 | 14.300432 | -0.317853 |

**Retain** on the SQL-through-Arrow total.
