# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-small-integer-groups/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 817.704 | 484.778 | 2.405× | 2.386× | 3.070× | 3.070× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 737.069 | 307.338 | 1.734× | 1.600× | 3.420× | 3.449× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 820.845 | 301.086 | 1.490× | 1.398× | 4.444× | 6.239× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 455.558 | 263.466 | 2.611× | 2.341× | 4.179× | 4.179× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 378.815 | 220.133 | 1.963× | 1.920× | 4.996× | 4.996× |
| Wide scans | 4 | 0 | 4 | 204.993 | 355.479 | 150.486 | 2.425× | 1.569× | 9.821× | 9.821× |
| Top-K | 9 | 2 | 7 | 263.112 | 326.967 | 107.451 | 1.524× | 1.527× | 3.618× | 3.618× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 124.601 | 91.782 | 3.796× | 3.796× | 3.807× | 3.807× |
| Sets | 2 | 0 | 2 | 36.130 | 52.163 | 16.032 | 1.433× | 1.436× | 1.521× | 1.521× |
| Windows | 1 | 0 | 1 | 4.359 | 12.649 | 8.290 | 2.902× | 2.902× | 2.902× | 2.902× |
| All common | 109 | 12 | 97 | 2293.637 | 4081.851 | 1950.843 | 1.848× | 1.753× | 4.179× | 9.821× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1374.196 | 823.556 | 2.685× | 2.386× | 4.179× | 6.239× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 825.506 | 330.030 | 1.573× | 1.510× | 3.618× | 4.576× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 579.215 | 258.879 | 1.769× | 1.694× | 3.449× | 3.449× |
| Projection & width | 12 | 2 | 10 | 395.566 | 523.878 | 171.908 | 1.490× | 1.457× | 9.821× | 9.821× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 255.540 | 155.528 | 2.455× | 2.902× | 4.996× | 4.996× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 200.341 | 109.943 | 2.165× | 2.078× | 3.834× | 3.834× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 323.175 | 100.998 | 1.176× | 1.282× | 2.420× | 2.420× |
| All common | 109 | 12 | 97 | 2293.637 | 4081.851 | 1950.843 | 1.848× | 1.753× | 4.179× | 9.821× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 9 | 71 | 1470.306 | 2384.480 | 1026.288 | 1.753× | 1.554× | 4.055× | 9.821× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1374.196 | 823.556 | 2.685× | 2.386× | 4.179× | 6.239× |
| Constrained | 8 | 3 | 5 | 272.691 | 323.175 | 100.998 | 1.176× | 1.282× | 2.420× | 2.420× |
| All common | 109 | 12 | 97 | 2293.637 | 4081.851 | 1950.843 | 1.848× | 1.753× | 4.179× | 9.821× |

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
| Later | 105 | 9 | 96 | 3811.602 | 3805.086 | 56.858 | 0.986× | 1.016× | 1.045× | 1.072× |
| First | 6 | 1 | 5 | 530.061 | 539.013 | 9.736 | 1.017× | 1.021× | 1.033× | 1.033× |
| All Parquet | 111 | 10 | 101 | 4341.663 | 4344.100 | 66.593 | 0.988× | 1.016× | 1.045× | 1.072× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 35 | 76 | 3787.801 | 3773.446 | 75.887 | 0.970× | 1.009× | 1.083× | 1.161× |
| ORC | 111 | 27 | 84 | 5742.514 | 5698.644 | 66.773 | 0.974× | 1.009× | 1.037× | 1.072× |
| Parquet | 111 | 10 | 101 | 4341.663 | 4344.100 | 66.593 | 0.988× | 1.016× | 1.045× | 1.072× |
| Direct Vortex | 111 | 64 | 47 | 7437.812 | 7391.035 | 56.594 | 0.995× | 0.994× | 1.036× | 1.085× |
| All inputs | 444 | 136 | 308 | 21309.789 | 21207.223 | 265.847 | 0.982× | 1.009× | 1.046× | 1.161× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 42 | 69 | 3400.636 | 3378.356 | 68.913 | 0.967× | 1.009× | 1.084× | 1.163× |
| Parquet | 111 | 12 | 99 | 3943.040 | 3939.186 | 59.695 | 0.987× | 1.016× | 1.043× | 1.077× |
| ORC | 111 | 30 | 81 | 5356.318 | 5306.088 | 59.470 | 0.973× | 1.009× | 1.044× | 1.111× |
| Direct Vortex | 111 | 69 | 42 | 6920.638 | 6859.308 | 45.402 | 0.993× | 0.992× | 1.034× | 1.088× |
| All inputs | 444 | 153 | 291 | 19620.632 | 19482.938 | 233.480 | 0.980× | 1.009× | 1.044× | 1.163× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1584.897 | 1600.995 | 21.175 | 1.010× | 1.013× | 1.033× | 1.036× |
| Joins | 24 | 2 | 22 | 797.415 | 808.607 | 12.765 | 1.018× | 1.015× | 1.049× | 1.052× |
| Grouping | 25 | 6 | 19 | 791.651 | 744.973 | 10.787 | 0.890× | 1.010× | 1.041× | 1.072× |
| Lookups | 9 | 0 | 9 | 234.348 | 240.381 | 6.033 | 1.022× | 1.023× | 1.034× | 1.034× |
| Top-K | 9 | 0 | 9 | 321.553 | 326.967 | 5.414 | 1.018× | 1.017× | 1.029× | 1.029× |
| Filters | 10 | 0 | 10 | 134.854 | 138.435 | 3.580 | 1.027× | 1.023× | 1.070× | 1.070× |
| Wide scans | 4 | 0 | 4 | 352.007 | 355.479 | 3.472 | 1.015× | 1.012× | 1.030× | 1.030× |
| Distinct | 5 | 1 | 4 | 61.380 | 63.452 | 2.114 | 1.034× | 1.044× | 1.046× | 1.046× |
| Sets | 2 | 0 | 2 | 51.092 | 52.163 | 1.071 | 1.020× | 1.020× | 1.025× | 1.025× |
| Windows | 1 | 0 | 1 | 12.466 | 12.649 | 0.183 | 1.015× | 1.015× | 1.015× | 1.015× |
| All Parquet | 111 | 10 | 101 | 4341.663 | 4344.100 | 66.593 | 0.988× | 1.016× | 1.045× | 1.072× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1506.967 | 1521.522 | 19.652 | 1.010× | 1.012× | 1.033× | 1.037× |
| Joins | 24 | 3 | 21 | 778.502 | 789.309 | 12.498 | 1.018× | 1.015× | 1.049× | 1.056× |
| Grouping | 25 | 6 | 19 | 720.451 | 674.780 | 11.052 | 0.886× | 1.011× | 1.041× | 1.077× |
| Top-K | 9 | 0 | 9 | 313.676 | 318.895 | 5.219 | 1.018× | 1.017× | 1.029× | 1.029× |
| Filters | 10 | 0 | 10 | 127.425 | 130.805 | 3.380 | 1.027× | 1.026× | 1.076× | 1.076× |
| Wide scans | 4 | 0 | 4 | 299.402 | 302.072 | 2.670 | 1.012× | 1.008× | 1.030× | 1.030× |
| Lookups | 9 | 1 | 8 | 77.309 | 79.359 | 2.059 | 1.023× | 1.027× | 1.040× | 1.040× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.879 | 1.939 | 1.033× | 1.043× | 1.044× | 1.044× |
| Sets | 2 | 0 | 2 | 49.592 | 50.658 | 1.067 | 1.021× | 1.021× | 1.026× | 1.026× |
| Windows | 1 | 0 | 1 | 11.746 | 11.906 | 0.159 | 1.014× | 1.014× | 1.014× | 1.014× |
| All Parquet | 111 | 12 | 99 | 3943.040 | 3939.186 | 59.695 | 0.987× | 1.016× | 1.043× | 1.077× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 4.262 | +3.065 |
| tpch | 2048 | `q18` | 3.430 | +3.436 |
| skew | 2048 | `point_lookup` | 1.990 | +0.361 |
| skew | 2048 | `high_group` | 1.927 | +1.854 |
| skew | 2048 | `inner_100000` | 1.843 | +1.801 |
| uniform | 2048 | `point_lookup` | 1.546 | +0.426 |
| tpch | 2048 | `q21` | 1.334 | +1.347 |
| tpch | 2048 | `q04` | 1.331 | +1.307 |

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
