## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014515 | 0.014647 | 0.014585 | 0.014545 |
| Context creation | 0.155070 | 0.156814 | 0.156693 | 0.157367 |
| Registration | 0.000886 | 0.000891 | 0.000889 | 0.000903 |
| Session setup | 0.170471 | 0.172353 | 0.172166 | 0.172815 |
| SQL declaration | 0.042603 | 0.044684 | 0.043106 | 0.043375 |
| Engine execution | 5.265977 | 8.334435 | 7.467555 | 4.960082 |
| Other work inside `collect()` | 0.083040 | 0.202983 | 0.074532 | 0.068825 |
| Public `collect()` | 5.349017 | 8.537418 | 7.542087 | 5.028907 |
| Arrow export | 0.277180 | 0.275693 | 0.277384 | 0.283042 |
| Execution through Arrow | 5.626197 | 8.813111 | 7.819471 | 5.311949 |
| **SQL through Arrow** | 5.668800 | 8.857795 | 7.862577 | 5.355324 |
| **With session setup** | 5.839272 | 9.030147 | 8.034743 | 5.528140 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076504 | 0.481509 | 0.318842 | 0.215517 |
| Filters | 10 | 0.137583 | 0.275034 | 0.170445 | 0.091379 |
| Grouping | 25 | 0.753313 | 1.192729 | 1.137942 | 0.769316 |
| Distinct | 5 | 0.057951 | 0.088720 | 0.061268 | 0.038164 |
| Top-K | 9 | 0.326802 | 0.588524 | 0.938339 | 0.455396 |
| Joins | 24 | 1.253774 | 2.386663 | 1.521610 | 1.183388 |
| Sets | 2 | 0.049915 | 0.058325 | 0.047749 | 0.029304 |
| Windows | 1 | 0.011841 | 0.042414 | 0.013497 | 0.014225 |
| Wide scans | 4 | 0.500962 | 0.000715 | 0.682380 | 0.348296 |
| TPC-H | 22 | 2.097332 | 3.219803 | 2.575482 | 1.815098 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.231946 | 0.658307 | 0.474057 | 0.373302 |
| Filters | 10 | 0.145052 | 0.289655 | 0.177052 | 0.097892 |
| Grouping | 25 | 0.825156 | 1.279345 | 1.207185 | 0.837186 |
| Distinct | 5 | 0.061423 | 0.095790 | 0.064257 | 0.041057 |
| Top-K | 9 | 0.334748 | 0.613241 | 0.945016 | 0.461228 |
| Joins | 24 | 1.272618 | 2.422307 | 1.538977 | 1.200032 |
| Sets | 2 | 0.051466 | 0.061330 | 0.049082 | 0.031169 |
| Windows | 1 | 0.012563 | 0.043834 | 0.014144 | 0.014875 |
| Wide scans | 4 | 0.556951 | 0.066732 | 0.737874 | 0.406439 |
| TPC-H | 22 | 2.176876 | 3.327256 | 2.654931 | 1.892144 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014515 | 0.014647 | 0.014585 | 0.014545 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155070 | 0.156814 | 0.156693 | 0.157367 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000886 | 0.000891 | 0.000889 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170471 | 0.172353 | 0.172166 | 0.172815 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037870 | 0.039782 | 0.038322 | 0.038604 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.889849 | 7.809767 | 7.009368 | 4.589429 | — | — | — |
| Other work inside `collect()` | 0.079996 | 0.197807 | 0.071633 | 0.066025 | — | — | — |
| Public `collect()` | 4.969845 | 8.007575 | 7.081000 | 4.655454 | 2.318495 | — | — |
| Arrow export | 0.229546 | 0.229322 | 0.229253 | 0.235059 | 0.214507 | — | — |
| Execution through Arrow | 5.199392 | 8.236897 | 7.310253 | 4.890514 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.237262 | 8.276679 | 7.348575 | 4.929118 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.407733 | 8.449031 | 7.520742 | 5.101933 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014515 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155070 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000886 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170471 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037870 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.889849 | — | — | — |
| Other work inside `collect()` | 0.079996 | — | — | — |
| Public `collect()` | 4.969845 | 2.318495 | — | — |
| Arrow export | 0.229546 | 0.214507 | — | — |
| Execution through Arrow | 5.199392 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.237262 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.407733 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.288372 | 0.332927 | 0.955446 | 32.5% |
| Direct joins, outer joins and fanout | 22 | 0.976694 | 0.429731 | 0.546963 | 18.6% |
| Wide scans | 4 | 0.556951 | 0.204993 | 0.351958 | 12.0% |
| Repeated inputs and subqueries | 9 | 0.523955 | 0.192092 | 0.331863 | 11.3% |
| Grouping and DISTINCT | 30 | 0.909328 | 0.638792 | 0.270537 | 9.2% |
| Lookups and filters | 19 | 0.376998 | 0.158682 | 0.218316 | 7.4% |
| Decimal and conditional reductions | 2 | 0.206186 | 0.032820 | 0.173366 | 5.9% |
| Top-K | 9 | 0.334748 | 0.263112 | 0.071636 | 2.4% |
| Sets | 2 | 0.051466 | 0.036130 | 0.015336 | 0.5% |
| Windows | 1 | 0.012563 | 0.004359 | 0.008204 | 0.3% |
| **All common answers** | 109 | 5.237262 | 2.293637 | 2.943624 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.89% | 0.004004 | 1.755198 | 0.018994 | 0.001861 | 1.780058 |
| Joins | 24 | 25.64% | 0.003336 | 1.253774 | 0.013985 | 0.001523 | 1.272618 |
| Grouping | 24 | 14.71% | 0.007750 | 0.719319 | 0.014370 | 0.048998 | 0.790436 |
| Wide scans | 4 | 10.24% | 0.005067 | 0.500962 | 0.005460 | 0.045462 | 0.556951 |
| Top-K | 9 | 6.68% | 0.001108 | 0.326802 | 0.006094 | 0.000744 | 0.334748 |
| Filters | 10 | 2.81% | 0.001459 | 0.137583 | 0.005384 | 0.000626 | 0.145052 |
| Lookups | 9 | 1.56% | 0.014081 | 0.076504 | 0.011494 | 0.129867 | 0.231946 |
| Distinct | 5 | 1.19% | 0.000622 | 0.057951 | 0.002548 | 0.000302 | 0.061423 |
| Sets | 2 | 1.02% | 0.000295 | 0.049915 | 0.001141 | 0.000116 | 0.051466 |
| Windows | 1 | 0.24% | 0.000148 | 0.011841 | 0.000525 | 0.000049 | 0.012563 |
| **All common answers** | 109 | 100.00% | 0.037870 | 4.889849 | 0.079996 | 0.229546 | 5.237262 |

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
| Standard (80) | 3.113383 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.780058 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.343821 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.780058 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.272618 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.790436 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.556951 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.334748 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.231946 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.145052 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061423 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051466 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012563 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.780058 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.020510 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.883098 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.730811 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.343821 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259839 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.219125 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.794531 | 5.668800 | -0.125731 |
| Including session setup | 5.968096 | 5.839272 | -0.128824 |

**Retain** on the SQL-through-Arrow total.
