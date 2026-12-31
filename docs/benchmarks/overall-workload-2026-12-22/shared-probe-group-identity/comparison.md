# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-probe-group-identity/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 822.397 | 489.470 | 2.418× | 2.388× | 3.056× | 3.056× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 881.593 | 360.624 | 1.669× | 1.745× | 4.510× | 6.252× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 736.590 | 306.859 | 1.734× | 1.598× | 3.419× | 3.502× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 457.248 | 265.156 | 2.622× | 2.330× | 4.199× | 4.199× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 376.894 | 218.212 | 1.968× | 1.929× | 5.065× | 5.065× |
| Wide scans | 4 | 0 | 4 | 204.993 | 354.824 | 149.831 | 2.417× | 1.575× | 9.806× | 9.806× |
| Top-K | 9 | 2 | 7 | 263.112 | 327.242 | 107.250 | 1.524× | 1.511× | 3.576× | 3.576× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.055 | 92.235 | 3.810× | 3.810× | 3.825× | 3.825× |
| Sets | 2 | 0 | 2 | 36.130 | 52.247 | 16.116 | 1.435× | 1.437× | 1.529× | 1.529× |
| Windows | 1 | 0 | 1 | 4.359 | 12.625 | 8.266 | 2.896× | 2.896× | 2.896× | 2.896× |
| All common | 109 | 12 | 97 | 2293.637 | 4146.714 | 2014.019 | 1.910× | 1.978× | 4.199× | 9.806× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1382.391 | 831.751 | 2.703× | 2.388× | 4.199× | 6.252× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 859.245 | 362.698 | 1.674× | 1.929× | 3.576× | 4.590× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 577.962 | 257.626 | 1.768× | 1.689× | 3.502× | 3.502× |
| Projection & width | 12 | 2 | 10 | 395.566 | 523.859 | 171.412 | 1.494× | 1.439× | 9.806× | 9.806× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 265.421 | 165.409 | 2.583× | 2.896× | 5.065× | 5.065× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 214.235 | 123.837 | 2.378× | 2.528× | 3.813× | 3.813× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 323.603 | 101.286 | 1.181× | 1.306× | 2.413× | 2.413× |
| All common | 109 | 12 | 97 | 2293.637 | 4146.714 | 2014.019 | 1.910× | 1.978× | 4.199× | 9.806× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 9 | 71 | 1470.306 | 2440.721 | 1080.982 | 1.829× | 1.689× | 4.072× | 9.806× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1382.391 | 831.751 | 2.703× | 2.388× | 4.199× | 6.252× |
| Constrained | 8 | 3 | 5 | 272.691 | 323.603 | 101.286 | 1.181× | 1.306× | 2.413× | 2.413× |
| All common | 109 | 12 | 97 | 2293.637 | 4146.714 | 2014.019 | 1.910× | 1.978× | 4.199× | 9.806× |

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
| Later | 105 | 9 | 96 | 3811.602 | 3873.754 | 68.752 | 1.021× | 1.018× | 1.057× | 1.070× |
| First | 6 | 2 | 4 | 530.061 | 540.573 | 12.855 | 1.010× | 1.012× | 1.045× | 1.045× |
| All Parquet | 111 | 11 | 100 | 4341.663 | 4414.326 | 81.607 | 1.020× | 1.018× | 1.057× | 1.070× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 11 | 100 | 4341.663 | 4414.326 | 81.607 | 1.020× | 1.018× | 1.057× | 1.070× |
| ORC | 111 | 28 | 83 | 5742.514 | 5781.701 | 64.407 | 1.010× | 1.006× | 1.056× | 1.114× |
| Direct Vortex | 111 | 41 | 70 | 7437.812 | 7405.393 | 59.894 | 1.001× | 1.005× | 1.031× | 1.059× |
| Arrow IPC | 111 | 31 | 80 | 3787.801 | 3829.499 | 57.260 | 1.010× | 1.012× | 1.042× | 1.199× |
| All inputs | 444 | 111 | 333 | 21309.789 | 21430.919 | 263.167 | 1.010× | 1.011× | 1.047× | 1.199× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 10 | 101 | 3943.040 | 4012.865 | 76.612 | 1.021× | 1.018× | 1.062× | 1.079× |
| ORC | 111 | 31 | 79 | 5356.318 | 5388.585 | 56.711 | 1.009× | 1.006× | 1.057× | 1.111× |
| Direct Vortex | 111 | 46 | 65 | 6920.638 | 6880.716 | 52.438 | 1.000× | 1.003× | 1.031× | 1.059× |
| Arrow IPC | 111 | 33 | 78 | 3400.636 | 3433.586 | 49.366 | 1.009× | 1.011× | 1.044× | 1.206× |
| All inputs | 444 | 120 | 323 | 19620.632 | 19715.752 | 235.126 | 1.010× | 1.010× | 1.052× | 1.206× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 3 | 19 | 1584.897 | 1615.007 | 33.528 | 1.017× | 1.016× | 1.061× | 1.068× |
| Grouping | 25 | 1 | 24 | 791.651 | 805.104 | 14.438 | 1.020× | 1.021× | 1.040× | 1.042× |
| Joins | 24 | 4 | 20 | 797.415 | 806.867 | 11.728 | 1.016× | 1.013× | 1.044× | 1.068× |
| Top-K | 9 | 0 | 9 | 321.553 | 327.242 | 5.689 | 1.018× | 1.018× | 1.028× | 1.028× |
| Filters | 10 | 1 | 9 | 134.854 | 140.322 | 5.571 | 1.035× | 1.043× | 1.068× | 1.068× |
| Wide scans | 4 | 1 | 3 | 352.007 | 354.824 | 3.619 | 1.012× | 1.012× | 1.032× | 1.032× |
| Lookups | 9 | 1 | 8 | 234.348 | 236.572 | 3.583 | 1.018× | 1.026× | 1.037× | 1.037× |
| Distinct | 5 | 0 | 5 | 61.380 | 63.517 | 2.137 | 1.035× | 1.035× | 1.070× | 1.070× |
| Sets | 2 | 0 | 2 | 51.092 | 52.247 | 1.155 | 1.021× | 1.021× | 1.030× | 1.030× |
| Windows | 1 | 0 | 1 | 12.466 | 12.625 | 0.159 | 1.013× | 1.013× | 1.013× | 1.013× |
| All Parquet | 111 | 11 | 100 | 4341.663 | 4414.326 | 81.607 | 1.020× | 1.018× | 1.057× | 1.070× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 3 | 19 | 1506.967 | 1534.766 | 31.195 | 1.018× | 1.016× | 1.062× | 1.068× |
| Grouping | 25 | 0 | 25 | 720.451 | 734.841 | 14.390 | 1.021× | 1.021× | 1.039× | 1.044× |
| Joins | 24 | 4 | 20 | 778.502 | 787.709 | 11.594 | 1.017× | 1.013× | 1.046× | 1.071× |
| Top-K | 9 | 0 | 9 | 313.676 | 319.089 | 5.413 | 1.018× | 1.018× | 1.028× | 1.028× |
| Filters | 10 | 1 | 9 | 127.425 | 132.706 | 5.391 | 1.039× | 1.043× | 1.079× | 1.079× |
| Wide scans | 4 | 2 | 2 | 299.402 | 301.367 | 2.858 | 1.007× | 1.002× | 1.032× | 1.032× |
| Lookups | 9 | 0 | 9 | 77.309 | 79.664 | 2.355 | 1.030× | 1.037× | 1.049× | 1.049× |
| Distinct | 5 | 0 | 5 | 57.969 | 60.098 | 2.129 | 1.036× | 1.037× | 1.075× | 1.075× |
| Sets | 2 | 0 | 2 | 49.592 | 50.728 | 1.136 | 1.022× | 1.022× | 1.030× | 1.030× |
| Windows | 1 | 0 | 1 | 11.746 | 11.898 | 0.152 | 1.013× | 1.013× | 1.013× | 1.013× |
| All Parquet | 111 | 10 | 101 | 3943.040 | 4012.865 | 76.612 | 1.021× | 1.018× | 1.062× | 1.079× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 10.079 | +8.212 |
| tpch | 2048 | `q19` | 3.915 | +3.858 |
| tpch | 2048 | `q18` | 2.950 | +2.969 |
| tpch | 2048 | `q21` | 2.881 | +2.850 |
| wide | 2048 | `scan_32` | 2.170 | +2.102 |
| tpch | 2048 | `q22` | 2.052 | +2.003 |
| skew | 2048 | `high_group` | 1.871 | +1.804 |
| skew | 2048 | `inner_100000` | 1.544 | +1.507 |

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
