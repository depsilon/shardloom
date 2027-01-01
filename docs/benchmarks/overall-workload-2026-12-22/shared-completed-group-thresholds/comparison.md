# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-completed-group-thresholds/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 816.052 | 483.125 | 2.402× | 2.382× | 3.032× | 3.032× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 880.369 | 361.777 | 1.667× | 1.741× | 4.500× | 6.254× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 738.605 | 309.003 | 1.738× | 1.608× | 3.425× | 3.534× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 451.545 | 259.453 | 2.601× | 2.315× | 4.191× | 4.191× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 373.298 | 214.616 | 1.958× | 1.871× | 4.928× | 4.928× |
| Wide scans | 4 | 0 | 4 | 204.993 | 353.141 | 148.148 | 2.417× | 1.575× | 9.802× | 9.802× |
| Top-K | 9 | 2 | 7 | 263.112 | 325.328 | 106.220 | 1.516× | 1.497× | 3.586× | 3.586× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 124.503 | 91.684 | 3.793× | 3.793× | 3.812× | 3.812× |
| Sets | 2 | 0 | 2 | 36.130 | 52.165 | 16.034 | 1.434× | 1.437× | 1.514× | 1.514× |
| Windows | 1 | 0 | 1 | 4.359 | 12.717 | 8.357 | 2.917× | 2.917× | 2.917× | 2.917× |
| All common | 109 | 13 | 96 | 2293.637 | 4127.722 | 1998.418 | 1.905× | 1.916× | 4.191× | 9.802× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1369.275 | 818.635 | 2.680× | 2.382× | 4.191× | 6.254× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 854.320 | 359.417 | 1.666× | 1.871× | 3.586× | 4.564× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 579.649 | 259.442 | 1.769× | 1.696× | 3.534× | 3.534× |
| Projection & width | 12 | 2 | 10 | 395.566 | 520.702 | 169.141 | 1.494× | 1.454× | 9.802× | 9.802× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 267.202 | 167.191 | 2.604× | 2.917× | 4.928× | 4.928× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 213.728 | 123.330 | 2.375× | 2.531× | 3.807× | 3.807× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 322.846 | 101.264 | 1.177× | 1.297× | 2.411× | 2.411× |
| All common | 109 | 13 | 96 | 2293.637 | 4127.722 | 1998.418 | 1.905× | 1.916× | 4.191× | 9.802× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2435.601 | 1078.520 | 1.827× | 1.696× | 4.079× | 9.802× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1369.275 | 818.635 | 2.680× | 2.382× | 4.191× | 6.254× |
| Constrained | 8 | 3 | 5 | 272.691 | 322.846 | 101.264 | 1.177× | 1.297× | 2.411× | 2.411× |
| All common | 109 | 13 | 96 | 2293.637 | 4127.722 | 1998.418 | 1.905× | 1.916× | 4.191× | 9.802× |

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
| Later | 105 | 13 | 92 | 3811.602 | 3857.046 | 52.085 | 1.018× | 1.018× | 1.044× | 1.087× |
| First | 6 | 3 | 3 | 530.061 | 532.020 | 5.283 | 0.999× | 1.001× | 1.021× | 1.021× |
| All Parquet | 111 | 16 | 95 | 4341.663 | 4389.067 | 57.368 | 1.017× | 1.017× | 1.044× | 1.087× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 26 | 85 | 3787.801 | 3886.417 | 112.588 | 1.026× | 1.016× | 1.138× | 1.213× |
| ORC | 111 | 35 | 76 | 5742.514 | 5785.984 | 67.855 | 1.009× | 1.011× | 1.048× | 1.077× |
| Direct Vortex | 111 | 57 | 54 | 7437.812 | 7367.025 | 58.706 | 0.996× | 1.000× | 1.028× | 1.098× |
| Parquet | 111 | 16 | 95 | 4341.663 | 4389.067 | 57.368 | 1.017× | 1.017× | 1.044× | 1.087× |
| All inputs | 444 | 134 | 310 | 21309.789 | 21428.493 | 296.517 | 1.012× | 1.012× | 1.055× | 1.213× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 28 | 83 | 3400.636 | 3492.453 | 103.284 | 1.027× | 1.016× | 1.141× | 1.226× |
| ORC | 111 | 37 | 74 | 5356.318 | 5394.503 | 63.447 | 1.009× | 1.011× | 1.045× | 1.077× |
| Parquet | 111 | 13 | 98 | 3943.040 | 3990.242 | 54.080 | 1.019× | 1.018× | 1.047× | 1.089× |
| Direct Vortex | 111 | 61 | 50 | 6920.638 | 6841.663 | 53.440 | 0.994× | 0.996× | 1.029× | 1.102× |
| All inputs | 444 | 139 | 305 | 19620.632 | 19718.861 | 274.252 | 1.012× | 1.012× | 1.059× | 1.226× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Grouping | 25 | 2 | 23 | 791.651 | 804.969 | 14.478 | 1.022× | 1.018× | 1.044× | 1.087× |
| TPC-H | 22 | 7 | 15 | 1584.897 | 1595.403 | 14.144 | 1.008× | 1.007× | 1.020× | 1.053× |
| Joins | 24 | 2 | 22 | 797.415 | 809.418 | 13.984 | 1.020× | 1.021× | 1.045× | 1.047× |
| Filters | 10 | 1 | 9 | 134.854 | 139.032 | 4.227 | 1.026× | 1.036× | 1.043× | 1.043× |
| Top-K | 9 | 1 | 8 | 321.553 | 325.328 | 3.940 | 1.013× | 1.013× | 1.030× | 1.030× |
| Lookups | 9 | 2 | 7 | 234.348 | 234.266 | 2.196 | 1.017× | 1.021× | 1.055× | 1.055× |
| Wide scans | 4 | 1 | 3 | 352.007 | 353.141 | 1.828 | 1.011× | 1.006× | 1.042× | 1.042× |
| Distinct | 5 | 0 | 5 | 61.380 | 62.627 | 1.247 | 1.021× | 1.021× | 1.032× | 1.032× |
| Sets | 2 | 0 | 2 | 51.092 | 52.165 | 1.073 | 1.021× | 1.021× | 1.023× | 1.023× |
| Windows | 1 | 0 | 1 | 12.466 | 12.717 | 0.251 | 1.020× | 1.020× | 1.020× | 1.020× |
| All Parquet | 111 | 16 | 95 | 4341.663 | 4389.067 | 57.368 | 1.017× | 1.017× | 1.044× | 1.087× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Grouping | 25 | 1 | 24 | 720.451 | 734.722 | 14.423 | 1.023× | 1.017× | 1.047× | 1.089× |
| Joins | 24 | 2 | 22 | 778.502 | 790.139 | 13.588 | 1.020× | 1.021× | 1.046× | 1.047× |
| TPC-H | 22 | 6 | 16 | 1506.967 | 1515.904 | 12.743 | 1.008× | 1.007× | 1.021× | 1.053× |
| Filters | 10 | 1 | 9 | 127.425 | 131.600 | 4.179 | 1.031× | 1.040× | 1.055× | 1.055× |
| Top-K | 9 | 1 | 8 | 313.676 | 317.227 | 3.717 | 1.012× | 1.013× | 1.030× | 1.030× |
| Lookups | 9 | 0 | 9 | 77.309 | 79.267 | 1.959 | 1.034× | 1.029× | 1.089× | 1.089× |
| Distinct | 5 | 0 | 5 | 57.969 | 59.181 | 1.212 | 1.021× | 1.021× | 1.034× | 1.034× |
| Wide scans | 4 | 2 | 2 | 299.402 | 299.661 | 1.059 | 1.007× | 0.998× | 1.042× | 1.042× |
| Sets | 2 | 0 | 2 | 49.592 | 50.582 | 0.990 | 1.020× | 1.020× | 1.022× | 1.022× |
| Windows | 1 | 0 | 1 | 11.746 | 11.957 | 0.211 | 1.018× | 1.018× | 1.018× | 1.018× |
| All Parquet | 111 | 13 | 98 | 3943.040 | 3990.242 | 54.080 | 1.019× | 1.018× | 1.047× | 1.089× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 3.592 | +2.331 |
| uniform | 2048 | `path_prefix` | 2.008 | +1.992 |
| tpch | 2048 | `q22` | 1.768 | +1.729 |
| skew | 2048 | `inner_100000` | 1.676 | +1.632 |
| tpch | 2048 | `q21` | 1.341 | +1.343 |
| skew | 2048 | `high_group` | 1.292 | +1.277 |
| tpch | 2048 | `q13` | 1.271 | +1.267 |
| uniform | 256 | `inner_1m` | 1.173 | +1.114 |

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
