# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-weighted-conditional-joins/README.md) ·
[Every paired call, largest workflow regression first](pairs.csv)

One observation per request and build. Each table partitions its own population.
A ratio below one means the current build was faster. Positive ms adds only
the slower results, before subtracting any wins. Geo is the geometric mean
of individual ratios. The median and nearest-rank p95 describe the spread
across queries. They do not estimate run-to-run variation.

## Remaining Parquet SQL through Arrow gaps

The base is the fastest eligible saved local rival for each common request.
The 256 MiB requests exclude uncapped Polars. The monthly cast and TPC-H Q01
differ in semantics across engines and are excluded only from this comparison.
The first table assigns each request to one investigation. These differences
include the full call and cannot identify time spent inside any one operator.

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 816.808 | 483.881 | 2.405× | 2.374× | 3.052× | 3.052× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 880.143 | 360.506 | 1.667× | 1.740× | 4.531× | 6.202× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 735.324 | 305.593 | 1.730× | 1.599× | 3.399× | 3.481× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 456.808 | 264.716 | 2.619× | 2.335× | 4.168× | 4.168× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 374.293 | 215.611 | 1.966× | 1.913× | 4.913× | 4.913× |
| Wide scans | 4 | 0 | 4 | 204.993 | 352.038 | 147.045 | 2.408× | 1.565× | 9.897× | 9.897× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 160.700 | 127.880 | 4.809× | 4.937× | 6.051× | 6.051× |
| Top-K | 9 | 2 | 7 | 263.112 | 326.323 | 106.544 | 1.520× | 1.504× | 3.566× | 3.566× |
| Sets | 2 | 0 | 2 | 36.130 | 51.932 | 15.801 | 1.429× | 1.431× | 1.502× | 1.502× |
| Windows | 1 | 0 | 1 | 4.359 | 12.540 | 8.181 | 2.877× | 2.877× | 2.877× | 2.877× |
| All common | 109 | 12 | 97 | 2293.637 | 4166.910 | 2035.760 | 1.914× | 1.957× | 4.531× | 9.897× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1410.409 | 859.769 | 2.750× | 2.374× | 6.051× | 6.202× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 854.701 | 358.975 | 1.669× | 1.913× | 3.566× | 4.539× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 579.124 | 258.788 | 1.768× | 1.688× | 3.481× | 3.481× |
| Projection & width | 12 | 2 | 10 | 395.566 | 520.544 | 168.310 | 1.492× | 1.438× | 9.897× | 9.897× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 266.030 | 166.018 | 2.587× | 2.877× | 4.913× | 4.913× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 213.455 | 123.057 | 2.369× | 2.509× | 3.812× | 3.812× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 322.647 | 100.842 | 1.178× | 1.314× | 2.417× | 2.417× |
| All common | 109 | 12 | 97 | 2293.637 | 4166.910 | 2035.760 | 1.914× | 1.957× | 4.531× | 9.897× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 9 | 71 | 1470.306 | 2433.854 | 1075.148 | 1.826× | 1.688× | 4.120× | 9.897× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1410.409 | 859.769 | 2.750× | 2.374× | 6.051× | 6.202× |
| Constrained | 8 | 3 | 5 | 272.691 | 322.647 | 100.842 | 1.178× | 1.314× | 2.417× | 2.417× |
| All common | 109 | 12 | 97 | 2293.637 | 4166.910 | 2035.760 | 1.914× | 1.957× | 4.531× | 9.897× |

## Paired ShardLoom observations

These tables use the integrated control on identical inputs. The monthly cast
uses the verified truncating result on both builds. Session setup is separate.
Only the full Parquet workflow determines the speed decision for each trial.
This comparison spans multiple changes and does not revise those decisions.

### First and later Parquet calls in the six sessions

First calls include one-time work such as loading Arrow. Each session starts
with a different query or dataset, so their totals cannot isolate that cost.
The paired file preserves declaration, collect, export and engine separately.
Engine is inside collect. The other three clocks sum to SQL through Arrow.

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Later | 105 | 10 | 95 | 3811.602 | 3893.848 | 89.097 | 1.023× | 1.017× | 1.049× | 1.605× |
| First | 6 | 2 | 4 | 530.061 | 533.901 | 6.241 | 1.004× | 1.014× | 1.021× | 1.021× |
| All Parquet | 111 | 12 | 99 | 4341.663 | 4427.749 | 95.338 | 1.022× | 1.017× | 1.049× | 1.605× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ORC | 111 | 42 | 69 | 5742.514 | 5880.261 | 160.078 | 1.013× | 1.005× | 1.044× | 2.195× |
| Arrow IPC | 111 | 54 | 57 | 3787.801 | 3882.299 | 121.048 | 1.010× | 1.001× | 1.042× | 2.510× |
| Direct Vortex | 111 | 49 | 62 | 7437.812 | 7471.388 | 101.124 | 1.003× | 1.004× | 1.044× | 1.197× |
| Parquet | 111 | 12 | 99 | 4341.663 | 4427.749 | 95.338 | 1.022× | 1.017× | 1.049× | 1.605× |
| All inputs | 444 | 157 | 287 | 21309.789 | 21661.697 | 477.589 | 1.012× | 1.007× | 1.044× | 2.510× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ORC | 111 | 45 | 66 | 5356.318 | 5485.007 | 151.290 | 1.013× | 1.004× | 1.042× | 2.211× |
| Arrow IPC | 111 | 55 | 56 | 3400.636 | 3490.785 | 115.961 | 1.010× | 1.000× | 1.038× | 2.535× |
| Direct Vortex | 111 | 53 | 58 | 6920.638 | 6947.337 | 96.719 | 1.002× | 1.001× | 1.058× | 1.200× |
| Parquet | 111 | 11 | 100 | 3943.040 | 4026.775 | 91.130 | 1.023× | 1.017× | 1.055× | 1.615× |
| All inputs | 444 | 164 | 280 | 19620.632 | 19949.905 | 455.100 | 1.012× | 1.007× | 1.044× | 2.535× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 4 | 18 | 1584.897 | 1636.394 | 54.661 | 1.033× | 1.009× | 1.058× | 1.605× |
| Grouping | 25 | 1 | 24 | 791.651 | 804.719 | 13.941 | 1.021× | 1.020× | 1.042× | 1.053× |
| Joins | 24 | 3 | 21 | 797.415 | 806.818 | 11.105 | 1.016× | 1.015× | 1.035× | 1.049× |
| Top-K | 9 | 0 | 9 | 321.553 | 326.323 | 4.771 | 1.016× | 1.014× | 1.034× | 1.034× |
| Filters | 10 | 0 | 10 | 134.854 | 138.491 | 3.637 | 1.033× | 1.032× | 1.060× | 1.060× |
| Lookups | 9 | 1 | 8 | 234.348 | 235.802 | 2.982 | 1.018× | 1.017× | 1.057× | 1.057× |
| Wide scans | 4 | 2 | 2 | 352.007 | 352.038 | 1.958 | 1.008× | 1.010× | 1.031× | 1.031× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.691 | 1.369 | 1.021× | 1.024× | 1.045× | 1.045× |
| Sets | 2 | 0 | 2 | 51.092 | 51.932 | 0.840 | 1.017× | 1.017× | 1.023× | 1.023× |
| Windows | 1 | 0 | 1 | 12.466 | 12.540 | 0.074 | 1.006× | 1.006× | 1.006× | 1.006× |
| All Parquet | 111 | 12 | 99 | 4341.663 | 4427.749 | 95.338 | 1.022× | 1.017× | 1.049× | 1.605× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 4 | 18 | 1506.967 | 1556.825 | 53.188 | 1.033× | 1.009× | 1.059× | 1.615× |
| Grouping | 25 | 0 | 25 | 720.451 | 734.222 | 13.771 | 1.022× | 1.020× | 1.044× | 1.055× |
| Joins | 24 | 3 | 21 | 778.502 | 787.488 | 10.833 | 1.016× | 1.015× | 1.037× | 1.051× |
| Top-K | 9 | 0 | 9 | 313.676 | 318.361 | 4.684 | 1.016× | 1.014× | 1.034× | 1.034× |
| Filters | 10 | 0 | 10 | 127.425 | 130.759 | 3.333 | 1.034× | 1.034× | 1.071× | 1.071× |
| Lookups | 9 | 0 | 9 | 77.309 | 79.710 | 2.402 | 1.032× | 1.028× | 1.071× | 1.071× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.213 | 1.306 | 1.022× | 1.026× | 1.044× | 1.044× |
| Sets | 2 | 0 | 2 | 49.592 | 50.426 | 0.835 | 1.018× | 1.018× | 1.023× | 1.023× |
| Wide scans | 4 | 3 | 1 | 299.402 | 297.938 | 0.693 | 0.998× | 0.992× | 1.030× | 1.030× |
| Windows | 1 | 0 | 1 | 11.746 | 11.832 | 0.086 | 1.007× | 1.007× | 1.007× | 1.007× |
| All Parquet | 111 | 11 | 100 | 3943.040 | 4026.775 | 91.130 | 1.023× | 1.017× | 1.055× | 1.615× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q12` | 36.058 | +36.031 |
| tpch | 2048 | `q01` | 3.449 | +2.183 |
| tpch | 2048 | `q18` | 3.169 | +3.178 |
| tpch | 2048 | `q21` | 2.415 | +2.409 |
| tpch | 2048 | `q22` | 1.930 | +1.907 |
| tpch | 2048 | `q19` | 1.658 | +1.619 |
| wide | 2048 | `top_32` | 1.367 | +1.349 |
| skew | 2048 | `low_group` | 1.230 | +1.241 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-sealed-dimension-matches .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
