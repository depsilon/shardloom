## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014655 | 0.014490 | 0.014446 | 0.014593 |
| Context creation | 0.156603 | 0.156094 | 0.156614 | 0.156512 |
| Registration | 0.000888 | 0.000892 | 0.000899 | 0.000899 |
| Session setup | 0.172146 | 0.171476 | 0.171959 | 0.172004 |
| SQL declaration | 0.043276 | 0.044971 | 0.042995 | 0.042755 |
| Engine execution | 4.510159 | 7.822946 | 6.433337 | 3.955277 |
| Other work inside `collect()` | 0.084505 | 0.206988 | 0.074681 | 0.068532 |
| Public `collect()` | 4.594664 | 8.029934 | 6.508018 | 4.023809 |
| Arrow export | 0.276484 | 0.274480 | 0.276197 | 0.278132 |
| Execution through Arrow | 4.871148 | 8.304414 | 6.784215 | 4.301941 |
| **SQL through Arrow** | 4.914424 | 8.349385 | 6.827210 | 4.344695 |
| **With session setup** | 5.086570 | 8.520861 | 6.999170 | 4.516699 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.075091 | 0.483217 | 0.320797 | 0.203144 |
| Filters | 10 | 0.127587 | 0.268601 | 0.157553 | 0.079283 |
| Grouping | 25 | 0.727024 | 1.162783 | 1.024832 | 0.689236 |
| Distinct | 5 | 0.057248 | 0.089637 | 0.059925 | 0.038089 |
| Top-K | 9 | 0.304748 | 0.583584 | 0.807555 | 0.302405 |
| Joins | 24 | 0.898179 | 2.092723 | 1.114234 | 0.824336 |
| Sets | 2 | 0.050075 | 0.057520 | 0.048595 | 0.029530 |
| Windows | 1 | 0.011874 | 0.043694 | 0.013645 | 0.014180 |
| Wide scans | 4 | 0.294887 | 0.000702 | 0.454143 | 0.127631 |
| TPC-H | 22 | 1.963445 | 3.040484 | 2.432058 | 1.647444 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.231401 | 0.658310 | 0.476485 | 0.360539 |
| Filters | 10 | 0.135191 | 0.283721 | 0.164446 | 0.085803 |
| Grouping | 25 | 0.797855 | 1.248428 | 1.095917 | 0.758160 |
| Distinct | 5 | 0.060768 | 0.096819 | 0.063004 | 0.040968 |
| Top-K | 9 | 0.312787 | 0.608904 | 0.814327 | 0.308386 |
| Joins | 24 | 0.917559 | 2.128749 | 1.131524 | 0.840672 |
| Sets | 2 | 0.051623 | 0.060504 | 0.049948 | 0.031414 |
| Windows | 1 | 0.012625 | 0.045154 | 0.014284 | 0.014859 |
| Wide scans | 4 | 0.351126 | 0.069793 | 0.506382 | 0.179149 |
| TPC-H | 22 | 2.043489 | 3.149003 | 2.510894 | 1.724746 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014655 | 0.014490 | 0.014446 | 0.014593 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156603 | 0.156094 | 0.156614 | 0.156512 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000888 | 0.000892 | 0.000899 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172146 | 0.171476 | 0.171959 | 0.172004 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038499 | 0.040162 | 0.038201 | 0.037826 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.201374 | 7.364522 | 6.055233 | 3.664835 | — | — | — |
| Other work inside `collect()` | 0.081485 | 0.201591 | 0.071772 | 0.065773 | — | — | — |
| Public `collect()` | 4.282859 | 7.566113 | 6.127005 | 3.730608 | 2.318495 | — | — |
| Arrow export | 0.228579 | 0.228049 | 0.228387 | 0.229802 | 0.214507 | — | — |
| Execution through Arrow | 4.511438 | 7.794162 | 6.355393 | 3.960411 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.549937 | 7.834324 | 6.393594 | 3.998237 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.722083 | 8.005799 | 6.565553 | 4.170240 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014655 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156603 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000888 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172146 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038499 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.201374 | — | — | — |
| Other work inside `collect()` | 0.081485 | — | — | — |
| Public `collect()` | 4.282859 | 2.318495 | — | — |
| Arrow export | 0.228579 | 0.214507 | — | — |
| Execution through Arrow | 4.511438 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.549937 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.722083 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.187007 | 0.332927 | 0.854080 | 37.9% |
| Repeated inputs and subqueries | 9 | 0.516470 | 0.192092 | 0.324378 | 14.4% |
| Direct joins, outer joins and fanout | 22 | 0.722073 | 0.429731 | 0.292342 | 13.0% |
| Grouping and DISTINCT | 30 | 0.871775 | 0.638792 | 0.232983 | 10.3% |
| Lookups and filters | 19 | 0.366592 | 0.158682 | 0.207910 | 9.2% |
| Wide scans | 4 | 0.351126 | 0.204993 | 0.146133 | 6.5% |
| Decimal and conditional reductions | 2 | 0.157860 | 0.032820 | 0.125040 | 5.5% |
| Top-K | 9 | 0.312787 | 0.263112 | 0.049676 | 2.2% |
| Sets | 2 | 0.051623 | 0.036130 | 0.015492 | 0.7% |
| Windows | 1 | 0.012625 | 0.004359 | 0.008265 | 0.4% |
| **All common answers** | 109 | 4.549937 | 2.293637 | 2.256300 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.19% | 0.004033 | 1.688694 | 0.019182 | 0.001840 | 1.713749 |
| Joins | 24 | 21.38% | 0.003412 | 0.898179 | 0.014443 | 0.001525 | 0.917559 |
| Grouping | 24 | 16.49% | 0.007917 | 0.692989 | 0.014692 | 0.047510 | 0.763108 |
| Top-K | 9 | 7.25% | 0.001121 | 0.304748 | 0.006184 | 0.000733 | 0.312787 |
| Wide scans | 4 | 7.02% | 0.004994 | 0.294887 | 0.005490 | 0.045755 | 0.351126 |
| Filters | 10 | 3.04% | 0.001479 | 0.127587 | 0.005514 | 0.000611 | 0.135191 |
| Lookups | 9 | 1.79% | 0.014489 | 0.075091 | 0.011709 | 0.130112 | 0.231401 |
| Distinct | 5 | 1.36% | 0.000615 | 0.057248 | 0.002591 | 0.000314 | 0.060768 |
| Sets | 2 | 1.19% | 0.000287 | 0.050075 | 0.001136 | 0.000124 | 0.051623 |
| Windows | 1 | 0.28% | 0.000152 | 0.011874 | 0.000545 | 0.000053 | 0.012625 |
| **All common answers** | 109 | 100.00% | 0.038499 | 4.201374 | 0.081485 | 0.228579 | 4.549937 |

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
| Standard (80) | 2.520152 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.713749 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.316036 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.713749 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.917559 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.763108 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351126 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.312787 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.231401 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.135191 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060768 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051623 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012625 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.713749 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.826030 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.699700 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.516815 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.316036 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.268629 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.208977 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.914424 | 0.012027 |
| Including session setup | 5.072651 | 5.086570 | 0.013919 |

**Drop** on the SQL-through-Arrow total.
