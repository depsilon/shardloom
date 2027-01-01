# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-representation-parity/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 843.828 | 510.902 | 2.479× | 2.493× | 3.104× | 3.104× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 884.664 | 364.894 | 1.682× | 1.752× | 4.569× | 6.020× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 754.392 | 324.687 | 1.763× | 1.661× | 3.435× | 3.509× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 473.301 | 281.208 | 2.736× | 2.398× | 5.790× | 5.790× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 407.180 | 248.498 | 2.096× | 2.009× | 4.934× | 4.934× |
| Top-K | 9 | 2 | 7 | 263.112 | 341.506 | 122.131 | 1.600× | 1.627× | 3.724× | 3.724× |
| Wide scans | 4 | 0 | 4 | 204.993 | 298.304 | 93.311 | 2.245× | 1.507× | 11.838× | 11.838× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 124.714 | 91.895 | 3.801× | 3.802× | 3.849× | 3.849× |
| Sets | 2 | 0 | 2 | 36.130 | 52.233 | 16.103 | 1.435× | 1.438× | 1.524× | 1.524× |
| Windows | 1 | 0 | 1 | 4.359 | 12.496 | 8.137 | 2.867× | 2.867× | 2.867× | 2.867× |
| All common | 109 | 13 | 96 | 2293.637 | 4192.620 | 2061.767 | 1.955× | 2.009× | 4.569× | 11.838× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1417.740 | 867.100 | 2.781× | 2.493× | 5.790× | 6.020× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 891.030 | 394.995 | 1.712× | 1.928× | 3.724× | 4.934× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 591.125 | 270.816 | 1.795× | 1.735× | 3.509× | 3.509× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 270.363 | 170.351 | 2.649× | 2.867× | 4.915× | 4.915× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 215.051 | 124.653 | 2.392× | 2.559× | 3.776× | 3.776× |
| Projection & width | 12 | 2 | 10 | 395.566 | 471.685 | 119.856 | 1.539× | 1.418× | 11.838× | 11.838× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 335.624 | 113.996 | 1.225× | 1.474× | 2.371× | 2.371× |
| All common | 109 | 13 | 96 | 2293.637 | 4192.620 | 2061.767 | 1.955× | 2.009× | 4.569× | 11.838× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2439.255 | 1080.671 | 1.868× | 1.794× | 4.476× | 11.838× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1417.740 | 867.100 | 2.781× | 2.493× | 5.790× | 6.020× |
| Constrained | 8 | 3 | 5 | 272.691 | 335.624 | 113.996 | 1.225× | 1.474× | 2.371× | 2.371× |
| All common | 109 | 13 | 96 | 2293.637 | 4192.620 | 2061.767 | 1.955× | 2.009× | 4.569× | 11.838× |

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
| Later | 105 | 10 | 95 | 3811.602 | 3881.850 | 149.897 | 1.040× | 1.026× | 1.191× | 1.789× |
| First | 6 | 1 | 5 | 530.061 | 575.444 | 47.685 | 1.112× | 1.089× | 1.306× | 1.306× |
| All Parquet | 111 | 11 | 100 | 4341.663 | 4457.294 | 197.581 | 1.044× | 1.028× | 1.221× | 1.789× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 28 | 83 | 3787.801 | 4242.387 | 468.650 | 1.091× | 1.020× | 1.567× | 3.202× |
| Direct Vortex | 111 | 51 | 60 | 7437.812 | 7704.257 | 382.382 | 1.031× | 1.001× | 1.286× | 1.849× |
| Parquet | 111 | 11 | 100 | 4341.663 | 4457.294 | 197.581 | 1.044× | 1.028× | 1.221× | 1.789× |
| ORC | 111 | 77 | 34 | 5742.514 | 5626.722 | 75.429 | 0.977× | 0.970× | 1.082× | 2.650× |
| All inputs | 444 | 167 | 277 | 21309.789 | 22030.660 | 1124.043 | 1.035× | 1.011× | 1.286× | 3.202× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 33 | 78 | 3400.636 | 3818.493 | 432.504 | 1.115× | 1.018× | 2.739× | 4.788× |
| Direct Vortex | 111 | 48 | 63 | 6920.638 | 7138.567 | 338.894 | 1.033× | 1.003× | 1.312× | 2.002× |
| Parquet | 111 | 13 | 98 | 3943.040 | 4009.173 | 149.795 | 1.038× | 1.026× | 1.202× | 2.258× |
| ORC | 111 | 80 | 31 | 5356.318 | 5198.552 | 50.963 | 0.973× | 0.965× | 1.139× | 3.842× |
| All inputs | 444 | 174 | 270 | 19620.632 | 20164.784 | 972.156 | 1.038× | 1.010× | 1.284× | 4.788× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 4 | 18 | 1584.897 | 1646.945 | 69.478 | 1.045× | 1.030× | 1.133× | 1.400× |
| Lookups | 9 | 0 | 9 | 234.348 | 268.080 | 33.732 | 1.148× | 1.073× | 1.789× | 1.789× |
| Joins | 24 | 1 | 23 | 797.415 | 824.684 | 28.082 | 1.033× | 1.027× | 1.081× | 1.098× |
| Grouping | 25 | 2 | 23 | 791.651 | 811.285 | 21.958 | 1.034× | 1.024× | 1.079× | 1.191× |
| Top-K | 9 | 0 | 9 | 321.553 | 341.506 | 19.954 | 1.069× | 1.024× | 1.381× | 1.381× |
| Wide scans | 4 | 2 | 2 | 352.007 | 298.304 | 17.441 | 0.939× | 0.972× | 1.221× | 1.221× |
| Filters | 10 | 1 | 9 | 134.854 | 139.100 | 4.349 | 1.047× | 1.037× | 1.228× | 1.228× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.660 | 1.416 | 1.021× | 1.018× | 1.043× | 1.043× |
| Sets | 2 | 0 | 2 | 51.092 | 52.233 | 1.141 | 1.022× | 1.022× | 1.026× | 1.026× |
| Windows | 1 | 0 | 1 | 12.466 | 12.496 | 0.031 | 1.002× | 1.002× | 1.002× | 1.002× |
| All Parquet | 111 | 11 | 100 | 4341.663 | 4457.294 | 197.581 | 1.044× | 1.028× | 1.221× | 1.789× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 4 | 18 | 1506.967 | 1560.621 | 61.218 | 1.039× | 1.026× | 1.134× | 1.264× |
| Joins | 24 | 2 | 22 | 778.502 | 801.965 | 24.394 | 1.029× | 1.027× | 1.075× | 1.080× |
| Grouping | 25 | 2 | 23 | 720.451 | 741.577 | 21.175 | 1.035× | 1.023× | 1.081× | 1.197× |
| Top-K | 9 | 0 | 9 | 313.676 | 333.371 | 19.695 | 1.070× | 1.025× | 1.390× | 1.390× |
| Lookups | 9 | 0 | 9 | 77.309 | 89.586 | 12.278 | 1.197× | 1.061× | 2.258× | 2.258× |
| Wide scans | 4 | 3 | 1 | 299.402 | 229.281 | 4.739 | 0.770× | 0.727× | 1.202× | 1.202× |
| Filters | 10 | 1 | 9 | 127.425 | 131.139 | 3.847 | 1.038× | 1.035× | 1.150× | 1.150× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.204 | 1.358 | 1.021× | 1.022× | 1.044× | 1.044× |
| Sets | 2 | 0 | 2 | 49.592 | 50.682 | 1.091 | 1.021× | 1.021× | 1.027× | 1.027× |
| Windows | 1 | 0 | 1 | 11.746 | 11.748 | 0.001 | 1.000× | 1.000× | 1.000× | 1.000× |
| All Parquet | 111 | 13 | 98 | 3943.040 | 4009.173 | 149.795 | 1.038× | 1.026× | 1.202× | 2.258× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| skew | 2048 | `point_lookup` | 18.421 | +2.842 |
| wide | 2048 | `scan_1` | 12.657 | -3.618 |
| tpch | 2048 | `q02` | 11.732 | +7.381 |
| uniform | 256 | `filtered_top` | 11.294 | +11.265 |
| tpch | 2048 | `q10` | 9.359 | +9.371 |
| tpch | 2048 | `q19` | 7.707 | +7.609 |
| tpch | 2048 | `q01` | 6.668 | +3.740 |
| tpch | 2048 | `q18` | 5.811 | +5.780 |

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
