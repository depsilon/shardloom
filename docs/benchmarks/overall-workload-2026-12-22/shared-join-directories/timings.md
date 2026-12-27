## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014692 | 0.014500 | 0.014648 | 0.014609 |
| Context creation | 0.157910 | 0.156145 | 0.156822 | 0.156893 |
| Registration | 0.000901 | 0.000892 | 0.000898 | 0.000899 |
| Session setup | 0.173503 | 0.171537 | 0.172369 | 0.172401 |
| SQL declaration | 0.042976 | 0.043825 | 0.042550 | 0.042590 |
| Engine execution | 6.375128 | 11.262729 | 9.234331 | 5.969710 |
| Other work inside `collect()` | 0.078470 | 0.193716 | 0.068331 | 0.062813 |
| Public `collect()` | 6.453598 | 11.456445 | 9.302662 | 6.032523 |
| Arrow export | 0.280916 | 0.274562 | 0.273217 | 0.278650 |
| Execution through Arrow | 6.734514 | 11.731007 | 9.575880 | 6.311173 |
| **SQL through Arrow** | 6.777490 | 11.774833 | 9.618430 | 6.353764 |
| **With session setup** | 6.950993 | 11.946370 | 9.790798 | 6.526165 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077819 | 0.452705 | 0.318503 | 0.211160 |
| Filters | 10 | 0.135779 | 0.242530 | 0.185343 | 0.086718 |
| Grouping | 25 | 0.913401 | 1.684902 | 1.461276 | 0.930684 |
| Distinct | 5 | 0.169725 | 0.182704 | 0.202094 | 0.154033 |
| Top-K | 9 | 0.353690 | 1.217322 | 1.133552 | 0.635505 |
| Joins | 24 | 1.332481 | 3.306631 | 1.823681 | 1.254966 |
| Sets | 2 | 0.149078 | 0.158272 | 0.139310 | 0.090969 |
| Windows | 1 | 0.039207 | 0.096766 | 0.040256 | 0.040580 |
| Wide scans | 4 | 0.606977 | 0.000745 | 0.781230 | 0.437024 |
| TPC-H | 22 | 2.596970 | 3.920152 | 3.149087 | 2.128072 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235097 | 0.622818 | 0.470697 | 0.368298 |
| Filters | 10 | 0.143219 | 0.257449 | 0.192039 | 0.093302 |
| Grouping | 25 | 0.983496 | 1.767974 | 1.525395 | 0.994492 |
| Distinct | 5 | 0.173129 | 0.189847 | 0.205135 | 0.156936 |
| Top-K | 9 | 0.361706 | 1.240929 | 1.140185 | 0.641492 |
| Joins | 24 | 1.351607 | 3.341870 | 1.840553 | 1.271333 |
| Sets | 2 | 0.150537 | 0.161091 | 0.140651 | 0.092251 |
| Windows | 1 | 0.039921 | 0.098164 | 0.040881 | 0.041216 |
| Wide scans | 4 | 0.662763 | 0.065041 | 0.834637 | 0.490270 |
| TPC-H | 22 | 2.676014 | 4.029651 | 3.228256 | 2.204173 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014692 | 0.014500 | 0.014648 | 0.014609 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157910 | 0.156145 | 0.156822 | 0.156893 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000901 | 0.000892 | 0.000898 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173503 | 0.171537 | 0.172369 | 0.172401 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038041 | 0.039181 | 0.037869 | 0.037892 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.975263 | 10.737484 | 8.751195 | 5.556987 | — | — | — |
| Other work inside `collect()` | 0.076314 | 0.189364 | 0.066334 | 0.060925 | — | — | — |
| Public `collect()` | 6.051577 | 10.926848 | 8.817529 | 5.617912 | 2.318495 | — | — |
| Arrow export | 0.233260 | 0.225482 | 0.224183 | 0.230636 | 0.214507 | — | — |
| Execution through Arrow | 6.284838 | 11.152329 | 9.041712 | 5.848549 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.322879 | 11.191510 | 9.079580 | 5.886440 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.496382 | 11.363047 | 9.251949 | 6.058842 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014692 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157910 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173503 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038041 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.975263 | — | — | — |
| Other work inside `collect()` | 0.076314 | — | — | — |
| Public `collect()` | 6.051577 | 2.318495 | — | — |
| Arrow export | 0.233260 | 0.214507 | — | — |
| Execution through Arrow | 6.284838 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.322879 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.496382 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.569564 | 0.332927 | 1.236638 | 30.7% |
| Direct joins, outer joins and fanout | 22 | 1.036940 | 0.429731 | 0.607209 | 15.1% |
| Grouping and DISTINCT | 30 | 1.205734 | 0.638792 | 0.566942 | 14.1% |
| Repeated inputs and subqueries | 9 | 0.709718 | 0.192092 | 0.517626 | 12.8% |
| Wide scans | 4 | 0.662763 | 0.204993 | 0.457770 | 11.4% |
| Lookups and filters | 19 | 0.378317 | 0.158682 | 0.219635 | 5.5% |
| Decimal and conditional reductions | 2 | 0.207679 | 0.032820 | 0.174859 | 4.3% |
| Sets | 2 | 0.150537 | 0.036130 | 0.114406 | 2.8% |
| Top-K | 9 | 0.361706 | 0.263112 | 0.098594 | 2.4% |
| Windows | 1 | 0.039921 | 0.004359 | 0.035562 | 0.9% |
| **All common answers** | 109 | 6.322879 | 2.293637 | 4.029242 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.32% | 0.003977 | 2.229765 | 0.019222 | 0.001808 | 2.254772 |
| Joins | 24 | 22.30% | 0.003343 | 1.332481 | 0.014219 | 0.001565 | 1.351607 |
| Grouping | 24 | 14.74% | 0.007778 | 0.880742 | 0.013651 | 0.047957 | 0.950128 |
| Wide scans | 4 | 10.16% | 0.005040 | 0.606977 | 0.004581 | 0.046165 | 0.662763 |
| Top-K | 9 | 5.92% | 0.001142 | 0.353690 | 0.006138 | 0.000736 | 0.361706 |
| Distinct | 5 | 2.84% | 0.000605 | 0.169725 | 0.002497 | 0.000302 | 0.173129 |
| Sets | 2 | 2.49% | 0.000263 | 0.149078 | 0.001077 | 0.000119 | 0.150537 |
| Filters | 10 | 2.27% | 0.001460 | 0.135779 | 0.005364 | 0.000616 | 0.143219 |
| Lookups | 9 | 1.30% | 0.014292 | 0.077819 | 0.009043 | 0.133943 | 0.235097 |
| Windows | 1 | 0.66% | 0.000142 | 0.039207 | 0.000523 | 0.000049 | 0.039921 |
| **All common answers** | 109 | 100.00% | 0.038041 | 5.975263 | 0.076314 | 0.233260 | 6.322879 |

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
| Standard (80) | 3.672707 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.254772 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.395401 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.254772 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.351607 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.950128 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.662763 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.361706 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235097 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173129 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.150537 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.143219 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039921 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.254772 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.097502 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.069903 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.839874 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.395401 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.348401 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.317026 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.763222 | 6.777490 | 0.014268 |
| Including session setup | 6.936296 | 6.950993 | 0.014697 |

**Drop** on the SQL-through-Arrow total.
