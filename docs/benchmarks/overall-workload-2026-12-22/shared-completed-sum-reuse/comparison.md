# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-completed-sum-reuse/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 840.067 | 507.141 | 2.468× | 2.434× | 3.243× | 3.243× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 890.608 | 368.099 | 1.683× | 1.773× | 4.577× | 6.436× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 746.938 | 317.383 | 1.750× | 1.660× | 3.431× | 3.554× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 455.678 | 263.586 | 2.632× | 2.373× | 4.248× | 4.248× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 379.600 | 220.918 | 1.989× | 1.925× | 4.970× | 4.970× |
| Wide scans | 4 | 0 | 4 | 204.993 | 365.655 | 160.662 | 2.493× | 1.606× | 10.072× | 10.072× |
| Top-K | 9 | 2 | 7 | 263.112 | 330.711 | 110.405 | 1.541× | 1.515× | 3.681× | 3.681× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 126.691 | 93.872 | 3.861× | 3.861× | 3.892× | 3.892× |
| Sets | 2 | 0 | 2 | 36.130 | 52.856 | 16.725 | 1.452× | 1.455× | 1.543× | 1.543× |
| Windows | 1 | 0 | 1 | 4.359 | 12.736 | 8.377 | 2.922× | 2.922× | 2.922× | 2.922× |
| All common | 109 | 13 | 96 | 2293.637 | 4201.540 | 2067.167 | 1.931× | 1.972× | 4.248× | 10.072× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1398.701 | 848.061 | 2.734× | 2.434× | 4.248× | 6.436× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 863.117 | 365.683 | 1.681× | 1.925× | 3.681× | 4.661× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 588.514 | 268.354 | 1.791× | 1.707× | 3.554× | 3.554× |
| Projection & width | 12 | 2 | 10 | 395.566 | 536.396 | 183.636 | 1.531× | 1.503× | 10.072× | 10.072× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 269.042 | 169.031 | 2.618× | 2.922× | 4.970× | 4.970× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 216.736 | 126.338 | 2.398× | 2.572× | 3.853× | 3.853× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 329.034 | 106.065 | 1.195× | 1.292× | 2.518× | 2.518× |
| All common | 109 | 13 | 96 | 2293.637 | 4201.540 | 2067.167 | 1.931× | 1.972× | 4.248× | 10.072× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2473.806 | 1113.042 | 1.849× | 1.707× | 4.164× | 10.072× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1398.701 | 848.061 | 2.734× | 2.434× | 4.248× | 6.436× |
| Constrained | 8 | 3 | 5 | 272.691 | 329.034 | 106.065 | 1.195× | 1.292× | 2.518× | 2.518× |
| All common | 109 | 13 | 96 | 2293.637 | 4201.540 | 2067.167 | 1.931× | 1.972× | 4.248× | 10.072× |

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
| Later | 105 | 2 | 103 | 3811.602 | 3920.854 | 118.639 | 1.031× | 1.030× | 1.069× | 1.078× |
| First | 6 | 1 | 5 | 530.061 | 545.491 | 15.822 | 1.028× | 1.033× | 1.043× | 1.043× |
| All Parquet | 111 | 3 | 108 | 4341.663 | 4466.345 | 134.461 | 1.031× | 1.030× | 1.069× | 1.078× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 8 | 103 | 3787.801 | 3978.341 | 199.493 | 1.048× | 1.041× | 1.152× | 1.279× |
| ORC | 111 | 7 | 104 | 5742.514 | 5868.712 | 137.185 | 1.026× | 1.023× | 1.055× | 1.278× |
| Parquet | 111 | 3 | 108 | 4341.663 | 4466.345 | 134.461 | 1.031× | 1.030× | 1.069× | 1.078× |
| Direct Vortex | 111 | 23 | 88 | 7437.812 | 7474.935 | 120.457 | 1.013× | 1.016× | 1.062× | 1.077× |
| All inputs | 444 | 41 | 403 | 21309.789 | 21788.333 | 591.595 | 1.029× | 1.027× | 1.078× | 1.279× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 10 | 101 | 3400.636 | 3565.845 | 174.953 | 1.045× | 1.038× | 1.153× | 1.280× |
| Parquet | 111 | 3 | 108 | 3943.040 | 4051.059 | 117.628 | 1.029× | 1.028× | 1.069× | 1.086× |
| ORC | 111 | 10 | 101 | 5356.318 | 5461.598 | 117.075 | 1.023× | 1.019× | 1.053× | 1.271× |
| Direct Vortex | 111 | 26 | 85 | 6920.638 | 6936.746 | 101.421 | 1.012× | 1.014× | 1.062× | 1.106× |
| All inputs | 444 | 49 | 395 | 19620.632 | 20015.249 | 511.077 | 1.027× | 1.023× | 1.079× | 1.280× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1584.897 | 1628.240 | 52.728 | 1.028× | 1.032× | 1.069× | 1.072× |
| Joins | 24 | 0 | 24 | 797.415 | 820.057 | 22.642 | 1.028× | 1.027× | 1.046× | 1.053× |
| Grouping | 25 | 0 | 25 | 791.651 | 812.614 | 20.963 | 1.028× | 1.024× | 1.059× | 1.071× |
| Wide scans | 4 | 0 | 4 | 352.007 | 365.655 | 13.648 | 1.043× | 1.045× | 1.053× | 1.053× |
| Top-K | 9 | 0 | 9 | 321.553 | 330.711 | 9.158 | 1.030× | 1.029× | 1.047× | 1.047× |
| Lookups | 9 | 1 | 8 | 234.348 | 240.834 | 6.879 | 1.043× | 1.038× | 1.078× | 1.078× |
| Filters | 10 | 0 | 10 | 134.854 | 138.766 | 3.911 | 1.033× | 1.029× | 1.069× | 1.069× |
| Distinct | 5 | 0 | 5 | 61.380 | 63.877 | 2.496 | 1.040× | 1.032× | 1.072× | 1.072× |
| Sets | 2 | 0 | 2 | 51.092 | 52.856 | 1.764 | 1.034× | 1.034× | 1.039× | 1.039× |
| Windows | 1 | 0 | 1 | 12.466 | 12.736 | 0.270 | 1.022× | 1.022× | 1.022× | 1.022× |
| All Parquet | 111 | 3 | 108 | 4341.663 | 4466.345 | 134.461 | 1.031× | 1.030× | 1.069× | 1.078× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1546.281 | 48.905 | 1.027× | 1.031× | 1.069× | 1.073× |
| Joins | 24 | 0 | 24 | 778.502 | 799.574 | 21.072 | 1.027× | 1.026× | 1.041× | 1.051× |
| Grouping | 25 | 0 | 25 | 720.451 | 738.165 | 17.713 | 1.026× | 1.022× | 1.058× | 1.071× |
| Wide scans | 4 | 0 | 4 | 299.402 | 310.544 | 11.142 | 1.036× | 1.040× | 1.050× | 1.050× |
| Top-K | 9 | 0 | 9 | 313.676 | 322.226 | 8.550 | 1.028× | 1.028× | 1.047× | 1.047× |
| Filters | 10 | 1 | 9 | 127.425 | 130.654 | 3.247 | 1.029× | 1.022× | 1.076× | 1.076× |
| Lookups | 9 | 0 | 9 | 77.309 | 80.186 | 2.877 | 1.044× | 1.035× | 1.086× | 1.086× |
| Distinct | 5 | 0 | 5 | 57.969 | 60.231 | 2.262 | 1.038× | 1.030× | 1.071× | 1.071× |
| Sets | 2 | 0 | 2 | 49.592 | 51.260 | 1.668 | 1.033× | 1.033× | 1.039× | 1.039× |
| Windows | 1 | 0 | 1 | 11.746 | 11.938 | 0.192 | 1.016× | 1.016× | 1.016× | 1.016× |
| All Parquet | 111 | 3 | 108 | 3943.040 | 4051.059 | 117.628 | 1.029× | 1.028× | 1.069× | 1.086× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 7.003 | +4.877 |
| tpch | 2048 | `q05` | 6.005 | +5.913 |
| wide | 2048 | `scan_32` | 5.700 | +5.567 |
| tpch | 2048 | `q09` | 4.956 | +4.825 |
| tpch | 2048 | `q13` | 4.597 | +4.554 |
| wide | 2048 | `scan_16` | 4.414 | +4.283 |
| tpch | 2048 | `q21` | 4.264 | +4.183 |
| tpch | 2048 | `q17` | 3.489 | +3.366 |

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
