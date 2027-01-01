# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-ordered-decimal-filters/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 814.314 | 481.387 | 2.401× | 2.393× | 3.056× | 3.056× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 876.879 | 358.377 | 1.659× | 1.736× | 4.444× | 6.245× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 740.843 | 311.306 | 1.744× | 1.605× | 3.392× | 3.493× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 451.798 | 259.705 | 2.597× | 2.309× | 4.146× | 4.146× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 375.280 | 216.598 | 1.963× | 1.914× | 4.957× | 4.957× |
| Wide scans | 4 | 0 | 4 | 204.993 | 352.713 | 147.720 | 2.408× | 1.561× | 9.796× | 9.796× |
| Top-K | 9 | 2 | 7 | 263.112 | 324.649 | 105.825 | 1.513× | 1.475× | 3.603× | 3.603× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 112.946 | 80.126 | 3.437× | 3.453× | 3.785× | 3.785× |
| Sets | 2 | 0 | 2 | 36.130 | 51.544 | 15.414 | 1.417× | 1.419× | 1.500× | 1.500× |
| Windows | 1 | 0 | 1 | 4.359 | 12.678 | 8.319 | 2.908× | 2.908× | 2.908× | 2.908× |
| All common | 109 | 13 | 96 | 2293.637 | 4113.644 | 1984.777 | 1.899× | 1.945× | 4.146× | 9.796× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1355.775 | 805.135 | 2.650× | 2.393× | 4.146× | 6.245× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 854.956 | 360.131 | 1.666× | 1.914× | 3.603× | 4.594× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 580.045 | 259.904 | 1.769× | 1.703× | 3.493× | 3.493× |
| Projection & width | 12 | 2 | 10 | 395.566 | 520.301 | 169.023 | 1.489× | 1.453× | 9.796× | 9.796× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 262.920 | 162.908 | 2.566× | 2.908× | 4.957× | 4.957× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 213.901 | 123.503 | 2.373× | 2.529× | 3.817× | 3.817× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 325.745 | 104.172 | 1.194× | 1.372× | 2.435× | 2.435× |
| All common | 109 | 13 | 96 | 2293.637 | 4113.644 | 1984.777 | 1.899× | 1.945× | 4.146× | 9.796× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2432.124 | 1075.469 | 1.823× | 1.703× | 4.011× | 9.796× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1355.775 | 805.135 | 2.650× | 2.393× | 4.146× | 6.245× |
| Constrained | 8 | 3 | 5 | 272.691 | 325.745 | 104.172 | 1.194× | 1.372× | 2.435× | 2.435× |
| All common | 109 | 13 | 96 | 2293.637 | 4113.644 | 1984.777 | 1.899× | 1.945× | 4.146× | 9.796× |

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
| Later | 105 | 15 | 90 | 3811.602 | 3839.697 | 49.103 | 1.015× | 1.015× | 1.049× | 1.149× |
| First | 6 | 2 | 4 | 530.061 | 535.636 | 6.992 | 1.008× | 1.011× | 1.028× | 1.028× |
| All Parquet | 111 | 17 | 94 | 4341.663 | 4375.333 | 56.095 | 1.014× | 1.015× | 1.049× | 1.149× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 17 | 94 | 4341.663 | 4375.333 | 56.095 | 1.014× | 1.015× | 1.049× | 1.149× |
| Direct Vortex | 111 | 60 | 51 | 7437.812 | 7396.643 | 49.753 | 0.997× | 0.997× | 1.025× | 1.078× |
| ORC | 111 | 43 | 68 | 5742.514 | 5762.556 | 49.696 | 1.005× | 1.005× | 1.044× | 1.082× |
| Arrow IPC | 111 | 44 | 67 | 3787.801 | 3797.174 | 38.664 | 1.001× | 1.004× | 1.038× | 1.056× |
| All inputs | 444 | 164 | 280 | 21309.789 | 21331.705 | 194.209 | 1.004× | 1.005× | 1.039× | 1.149× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 18 | 93 | 3943.040 | 3972.711 | 51.169 | 1.015× | 1.015× | 1.048× | 1.152× |
| ORC | 111 | 41 | 70 | 5356.318 | 5375.859 | 46.944 | 1.005× | 1.005× | 1.043× | 1.082× |
| Direct Vortex | 111 | 67 | 44 | 6920.638 | 6869.328 | 40.925 | 0.995× | 0.995× | 1.026× | 1.080× |
| Arrow IPC | 111 | 47 | 64 | 3400.636 | 3395.698 | 27.088 | 0.998× | 1.004× | 1.035× | 1.056× |
| All inputs | 444 | 173 | 271 | 19620.632 | 19613.596 | 166.126 | 1.003× | 1.005× | 1.036× | 1.152× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 3 | 21 | 797.415 | 812.041 | 16.315 | 1.023× | 1.020× | 1.065× | 1.149× |
| TPC-H | 22 | 5 | 17 | 1584.897 | 1582.593 | 16.176 | 0.997× | 1.006× | 1.025× | 1.049× |
| Grouping | 25 | 3 | 22 | 791.651 | 801.476 | 10.234 | 1.016× | 1.014× | 1.038× | 1.039× |
| Filters | 10 | 0 | 10 | 134.854 | 138.818 | 3.963 | 1.032× | 1.030× | 1.063× | 1.063× |
| Top-K | 9 | 1 | 8 | 321.553 | 324.649 | 3.286 | 1.010× | 1.014× | 1.025× | 1.025× |
| Lookups | 9 | 2 | 7 | 234.348 | 236.463 | 3.221 | 1.017× | 1.024× | 1.059× | 1.059× |
| Wide scans | 4 | 2 | 2 | 352.007 | 352.713 | 1.232 | 1.008× | 1.005× | 1.026× | 1.026× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.358 | 1.004 | 1.016× | 1.017× | 1.043× | 1.043× |
| Sets | 2 | 0 | 2 | 51.092 | 51.544 | 0.453 | 1.009× | 1.009× | 1.011× | 1.011× |
| Windows | 1 | 0 | 1 | 12.466 | 12.678 | 0.212 | 1.017× | 1.017× | 1.017× | 1.017× |
| All Parquet | 111 | 17 | 94 | 4341.663 | 4375.333 | 56.095 | 1.014× | 1.015× | 1.049× | 1.149× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins | 24 | 3 | 21 | 778.502 | 792.423 | 15.693 | 1.023× | 1.020× | 1.065× | 1.152× |
| TPC-H | 22 | 5 | 17 | 1506.967 | 1503.021 | 14.678 | 0.997× | 1.006× | 1.025× | 1.050× |
| Grouping | 25 | 3 | 22 | 720.451 | 730.532 | 10.206 | 1.016× | 1.017× | 1.038× | 1.042× |
| Filters | 10 | 0 | 10 | 127.425 | 131.077 | 3.652 | 1.031× | 1.030× | 1.066× | 1.066× |
| Top-K | 9 | 2 | 7 | 313.676 | 316.536 | 3.097 | 1.010× | 1.013× | 1.025× | 1.025× |
| Lookups | 9 | 1 | 8 | 77.309 | 79.051 | 1.744 | 1.027× | 1.023× | 1.069× | 1.069× |
| Distinct | 5 | 1 | 4 | 57.969 | 58.861 | 0.953 | 1.016× | 1.015× | 1.047× | 1.047× |
| Wide scans | 4 | 3 | 1 | 299.402 | 299.329 | 0.604 | 1.004× | 0.998× | 1.026× | 1.026× |
| Sets | 2 | 0 | 2 | 49.592 | 49.955 | 0.364 | 1.007× | 1.007× | 1.010× | 1.010× |
| Windows | 1 | 0 | 1 | 11.746 | 11.925 | 0.179 | 1.015× | 1.015× | 1.015× | 1.015× |
| All Parquet | 111 | 18 | 93 | 3943.040 | 3972.711 | 51.169 | 1.015× | 1.015× | 1.048× | 1.152× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 4.282 | +3.248 |
| uniform | 2048 | `inner_100000` | 2.580 | +2.549 |
| uniform | 256 | `join_10k` | 2.429 | +2.353 |
| tpch | 2048 | `q18` | 2.074 | +2.066 |
| skew | 2048 | `inner_100000` | 1.829 | +1.772 |
| tpch | 2048 | `q22` | 1.642 | +1.615 |
| skew | 2048 | `high_group` | 1.546 | +1.450 |
| skew | 2048 | `text_int` | 1.474 | +1.478 |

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
