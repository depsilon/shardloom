# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-mixed-field-validation/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 824.873 | 491.947 | 2.416× | 2.513× | 3.060× | 3.060× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 875.682 | 357.216 | 1.659× | 1.752× | 4.380× | 6.246× |
| Direct joins, outer joins and fanout | 22 | 2 | 20 | 429.731 | 737.426 | 308.173 | 1.728× | 1.609× | 3.377× | 3.504× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 451.598 | 259.506 | 2.598× | 2.283× | 4.149× | 4.149× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 376.822 | 218.140 | 1.965× | 1.909× | 5.025× | 5.025× |
| Wide scans | 4 | 0 | 4 | 204.993 | 356.122 | 151.129 | 2.431× | 1.583× | 9.790× | 9.790× |
| Top-K | 9 | 2 | 7 | 263.112 | 326.123 | 106.867 | 1.520× | 1.506× | 3.542× | 3.542× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 124.468 | 91.648 | 3.792× | 3.792× | 3.803× | 3.803× |
| Sets | 2 | 0 | 2 | 36.130 | 51.198 | 15.068 | 1.405× | 1.408× | 1.502× | 1.502× |
| Windows | 1 | 0 | 1 | 4.359 | 12.650 | 8.291 | 2.902× | 2.902× | 2.902× | 2.902× |
| All common | 109 | 14 | 95 | 2293.637 | 4136.962 | 2007.984 | 1.902× | 1.997× | 4.149× | 9.790× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1377.743 | 827.103 | 2.686× | 2.629× | 4.149× | 6.246× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 855.798 | 361.664 | 1.667× | 1.909× | 3.542× | 4.768× |
| Join scale & fanout | 16 | 2 | 14 | 320.336 | 578.797 | 258.939 | 1.759× | 1.706× | 3.504× | 3.504× |
| Projection & width | 12 | 2 | 10 | 395.566 | 524.525 | 172.814 | 1.496× | 1.458× | 9.790× | 9.790× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 262.933 | 162.921 | 2.566× | 2.902× | 5.025× | 5.025× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 212.515 | 122.117 | 2.364× | 2.506× | 3.811× | 3.811× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 324.652 | 102.426 | 1.184× | 1.314× | 2.405× | 2.405× |
| All common | 109 | 14 | 95 | 2293.637 | 4136.962 | 2007.984 | 1.902× | 1.997× | 4.149× | 9.790× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 11 | 69 | 1470.306 | 2434.567 | 1078.455 | 1.822× | 1.706× | 4.021× | 9.790× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1377.743 | 827.103 | 2.686× | 2.629× | 4.149× | 6.246× |
| Constrained | 8 | 3 | 5 | 272.691 | 324.652 | 102.426 | 1.184× | 1.314× | 2.405× | 2.405× |
| All common | 109 | 14 | 95 | 2293.637 | 4136.962 | 2007.984 | 1.902× | 1.997× | 4.149× | 9.790× |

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
| Later | 105 | 18 | 87 | 3811.602 | 3862.520 | 64.850 | 1.016× | 1.016× | 1.044× | 1.164× |
| First | 6 | 2 | 4 | 530.061 | 535.678 | 8.114 | 1.010× | 1.010× | 1.067× | 1.067× |
| All Parquet | 111 | 20 | 91 | 4341.663 | 4398.198 | 72.964 | 1.016× | 1.015× | 1.045× | 1.164× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 20 | 91 | 4341.663 | 4398.198 | 72.964 | 1.016× | 1.015× | 1.045× | 1.164× |
| Direct Vortex | 111 | 48 | 63 | 7437.812 | 7436.068 | 69.173 | 1.002× | 1.005× | 1.034× | 1.141× |
| Arrow IPC | 111 | 34 | 77 | 3787.801 | 3836.600 | 68.755 | 1.010× | 1.006× | 1.058× | 1.235× |
| ORC | 111 | 38 | 73 | 5742.514 | 5777.755 | 65.756 | 1.010× | 1.006× | 1.040× | 1.165× |
| All inputs | 444 | 140 | 304 | 21309.789 | 21448.621 | 276.649 | 1.009× | 1.009× | 1.044× | 1.235× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 21 | 90 | 3943.040 | 3994.222 | 65.860 | 1.016× | 1.015× | 1.044× | 1.166× |
| Direct Vortex | 111 | 53 | 58 | 6920.638 | 6914.540 | 64.287 | 1.000× | 1.004× | 1.030× | 1.145× |
| ORC | 111 | 40 | 71 | 5356.318 | 5376.666 | 49.098 | 1.008× | 1.007× | 1.040× | 1.131× |
| Arrow IPC | 111 | 38 | 73 | 3400.636 | 3423.131 | 45.172 | 1.005× | 1.004× | 1.051× | 1.105× |
| All inputs | 444 | 152 | 292 | 19620.632 | 19708.559 | 224.417 | 1.007× | 1.009× | 1.042× | 1.166× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 7 | 15 | 1584.897 | 1603.921 | 29.723 | 1.010× | 1.008× | 1.060× | 1.164× |
| Joins | 24 | 6 | 18 | 797.415 | 808.548 | 13.136 | 1.015× | 1.016× | 1.038× | 1.045× |
| Grouping | 25 | 3 | 22 | 791.651 | 800.300 | 10.692 | 1.015× | 1.017× | 1.036× | 1.037× |
| Top-K | 9 | 1 | 8 | 321.553 | 326.123 | 4.718 | 1.015× | 1.015× | 1.039× | 1.039× |
| Lookups | 9 | 1 | 8 | 234.348 | 237.769 | 4.669 | 1.020× | 1.018× | 1.067× | 1.067× |
| Filters | 10 | 0 | 10 | 134.854 | 139.053 | 4.199 | 1.031× | 1.033× | 1.053× | 1.053× |
| Wide scans | 4 | 0 | 4 | 352.007 | 356.122 | 4.115 | 1.018× | 1.010× | 1.044× | 1.044× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.514 | 1.182 | 1.020× | 1.020× | 1.051× | 1.051× |
| Sets | 2 | 1 | 1 | 51.092 | 51.198 | 0.346 | 1.000× | 1.000× | 1.012× | 1.012× |
| Windows | 1 | 0 | 1 | 12.466 | 12.650 | 0.185 | 1.015× | 1.015× | 1.015× | 1.015× |
| All Parquet | 111 | 20 | 91 | 4341.663 | 4398.198 | 72.964 | 1.016× | 1.015× | 1.045× | 1.164× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 7 | 15 | 1506.967 | 1524.071 | 28.113 | 1.010× | 1.007× | 1.060× | 1.166× |
| Joins | 24 | 6 | 18 | 778.502 | 789.075 | 12.704 | 1.014× | 1.015× | 1.039× | 1.046× |
| Grouping | 25 | 2 | 23 | 720.451 | 729.826 | 10.241 | 1.016× | 1.018× | 1.036× | 1.039× |
| Top-K | 9 | 1 | 8 | 313.676 | 317.994 | 4.479 | 1.015× | 1.013× | 1.038× | 1.038× |
| Filters | 10 | 0 | 10 | 127.425 | 131.364 | 3.939 | 1.030× | 1.033× | 1.042× | 1.042× |
| Wide scans | 4 | 1 | 3 | 299.402 | 302.602 | 3.392 | 1.009× | 1.008× | 1.044× | 1.044× |
| Lookups | 9 | 1 | 8 | 77.309 | 78.737 | 1.439 | 1.024× | 1.022× | 1.046× | 1.046× |
| Distinct | 5 | 2 | 3 | 57.969 | 58.973 | 1.056 | 1.019× | 1.018× | 1.053× | 1.053× |
| Sets | 2 | 1 | 1 | 49.592 | 49.664 | 0.329 | 1.000× | 1.000× | 1.012× | 1.012× |
| Windows | 1 | 0 | 1 | 11.746 | 11.915 | 0.169 | 1.014× | 1.014× | 1.014× | 1.014× |
| All Parquet | 111 | 21 | 90 | 3943.040 | 3994.222 | 65.860 | 1.016× | 1.015× | 1.044× | 1.166× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q10` | 15.656 | +15.628 |
| tpch | 2048 | `q01` | 3.641 | +2.479 |
| clustered | 2048 | `point_lookup` | 3.298 | +0.029 |
| tpch | 2048 | `q22` | 2.017 | +1.961 |
| wide | 2048 | `scan_32` | 1.885 | +1.824 |
| tpch | 2048 | `q13` | 1.502 | +1.480 |
| skew | 2048 | `inner_100000` | 1.360 | +1.300 |
| tpch | 2048 | `q21` | 1.342 | +1.280 |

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
