# Validating unrequested calendar fields · December 21, 2026 UTC

Keep the shared CSV and TSV reader change. For 159 CSV requests the
complete workflow fell by 12.576715 seconds (18.0%). Public collection
improved on 155 requests. The engine total rose by 0.063853 seconds.
The improvement was in work inside `collect()` outside the engine clock.
That clock includes discovery and other work. It cannot isolate time
spent on a specific validation function.

Every complete workflow in the million and scale profiles improved.
The 49 small workflows rose by 0.021576 seconds together, including
an increase in setup. Keep those observations. A single pass gives
no estimate of variance. TSV has separate correctness coverage only.

## What changed

After the 1,024-row sample the [declared reader](../../../../../shardloom-cli/src/sql_local_source_runtime/direct_text.rs)
must still observe nulls and reject invalid cells. It now checks simple
dates and UTC timestamps with the [Gregorian calendar rules](../../../../../shardloom-cli/src/sql_local_source_runtime/delimited_calendar.rs)
without computing an epoch day or microsecond count. It asks the scalar
parser to handle offsets, unusual spellings and any value it cannot
prove. Requested values still use the same value parser.

For two calendar columns the [discovery fixture](../../../../../shardloom-cli/src/sql_local_source_runtime/text_projection_tests.rs)
constructs 2,048 scalars instead of 2,648. The [public query check](../../../../../shardloom-cli/src/public_relational_delimited_demand_tests.rs)
swaps the first bad date and timestamp across pages with a one-row limit.
One and two workers must report the same earliest error in both formats.

## Scope and replay

The [prior build](../../first-use/report-owners/README.md) supplies all
other columns, including the saved Polars Parquet measurements.
The [candidate manifest](run.json) pins `180ed0265687c6238f24c82b9433986a08258a39`,
its tree, both release binaries, writer versions and the input, control,
seal and completion records. The intervening changes were evidence and
test instrumentation. The 489 original requests were unchanged.

The format runner independently read back 20 regenerated files with
the same input hashes as the parent. It admitted 53 controls, executed
each of the 159 CSV declarations once with two workers and a 2 GiB
limit, then replayed receipts offline. The [paired record](verified.json)
matches the declarations, answers and three tolerance fields on each side.
Both reader traces match the [existing counters](../../declared-pages/branches/reader.csv)
byte for byte. These include 58,671,985,254 discovery bytes, 5,774,570,990
data bytes and 115,007,550 decoded rows. No reduction in file reads,
batch counts or source workers explains the change.

The offline check verifies the archived commitments and reconstructs
the tables from observations. It does not execute a query or reconstruct
the private answer packets. Add `--regressions` for every higher clock.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/reader-validation/verify_readers.py
```

## Seconds per 159 requests and changes by profile

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.671 | 2.669 | 2.809 | 2.700 | 2.698 | 2.699 | 2.678 |
| Engine execution | Unavailable | 3.962 | 3.680 | 10.326 | 4.904 | 29.029 | 5.173 | 5.160 |
| Other work inside `collect()` | Unavailable | 1.151 | 0.908 | 44.236 | 0.922 | 0.916 | 0.987 | 0.986 |
| **Public `collect()`** | **2.043** | **5.113** | **4.588** | **54.562** | **5.826** | **29.945** | **6.160** | **6.146** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.801** | **7.274** | **57.389** | **8.543** | **32.660** | **8.881** | **8.845** |

### All (159)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 2.696890 | 2.809349 | +0.112459 | 16 |
| Engine execution | 10.262050 | 10.325903 | +0.063853 | 69 |
| Other work inside `collect()` | 56.989321 | 44.236243 | -12.753078 | 154 |
| Public `collect()` | 67.251371 | 54.562146 | -12.689225 | 155 |
| Result delivery | 0.017652 | 0.017703 | +0.000050 | 83 |
| Complete workflow | 69.965913 | 57.389198 | -12.576715 | 118 |

### small (49)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.830610 | 0.864207 | +0.033597 | 5 |
| Engine execution | 0.059827 | 0.055333 | -0.004494 | 18 |
| Other work inside `collect()` | 0.567879 | 0.560318 | -0.007561 | 45 |
| Public `collect()` | 0.627706 | 0.615651 | -0.012055 | 46 |
| Result delivery | 0.004883 | 0.004917 | +0.000034 | 22 |
| Complete workflow | 1.463198 | 1.484775 | +0.021576 | 9 |

### shuffled (49)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.829131 | 0.866760 | +0.037629 | 4 |
| Engine execution | 0.566375 | 0.573251 | +0.006876 | 17 |
| Other work inside `collect()` | 3.004925 | 2.512887 | -0.492038 | 48 |
| Public `collect()` | 3.571300 | 3.086138 | -0.485162 | 48 |
| Result delivery | 0.005421 | 0.005465 | +0.000044 | 24 |
| Complete workflow | 4.405853 | 3.958363 | -0.447489 | 48 |

### million (49)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.834294 | 0.865820 | +0.031526 | 7 |
| Engine execution | 4.946716 | 5.017015 | +0.070300 | 26 |
| Other work inside `collect()` | 24.271584 | 18.939711 | -5.331873 | 49 |
| Public `collect()` | 29.218300 | 23.956726 | -5.261574 | 49 |
| Result delivery | 0.005867 | 0.005848 | -0.000019 | 29 |
| Complete workflow | 30.058461 | 24.828394 | -5.230067 | 49 |

### scale (12)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.202854 | 0.212561 | +0.009708 | 0 |
| Engine execution | 4.689133 | 4.680305 | -0.008828 | 8 |
| Other work inside `collect()` | 29.144932 | 22.223327 | -6.921606 | 12 |
| Public `collect()` | 33.834065 | 26.903631 | -6.930434 | 12 |
| Result delivery | 0.001482 | 0.001472 | -0.000009 | 8 |
| Complete workflow | 34.038401 | 27.117665 | -6.920736 | 12 |
