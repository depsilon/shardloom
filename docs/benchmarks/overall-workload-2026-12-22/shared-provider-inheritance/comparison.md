# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-provider-inheritance/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 862.280 | 529.354 | 2.557× | 2.625× | 3.228× | 3.228× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 906.385 | 383.037 | 1.694× | 1.718× | 4.286× | 6.591× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 770.657 | 341.234 | 1.822× | 1.641× | 3.541× | 3.678× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 505.294 | 313.202 | 2.925× | 2.595× | 4.991× | 4.991× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 425.761 | 267.079 | 2.164× | 2.117× | 5.858× | 5.858× |
| Top-K | 9 | 2 | 7 | 263.112 | 332.569 | 112.906 | 1.554× | 1.466× | 3.662× | 3.662× |
| Wide scans | 4 | 1 | 3 | 204.993 | 311.770 | 107.978 | 2.334× | 1.653× | 11.888× | 11.888× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 137.276 | 104.457 | 4.185× | 4.190× | 4.391× | 4.391× |
| Sets | 2 | 0 | 2 | 36.130 | 50.485 | 14.354 | 1.381× | 1.386× | 1.504× | 1.504× |
| Windows | 1 | 0 | 1 | 4.359 | 12.739 | 8.380 | 2.922× | 2.922× | 2.922× | 2.922× |
| All common | 109 | 14 | 95 | 2293.637 | 4315.216 | 2181.980 | 2.001× | 2.117× | 4.391× | 11.888× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1481.590 | 930.950 | 2.929× | 2.659× | 4.991× | 6.591× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 914.454 | 420.200 | 1.763× | 1.865× | 3.678× | 5.858× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 602.545 | 282.517 | 1.833× | 1.784× | 3.541× | 3.541× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 262.639 | 162.628 | 2.581× | 2.922× | 4.861× | 4.861× |
| Projection & width | 12 | 3 | 9 | 395.566 | 485.848 | 134.931 | 1.561× | 1.411× | 11.888× | 11.888× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 216.869 | 126.471 | 2.425× | 2.571× | 3.725× | 3.725× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 351.271 | 124.283 | 1.248× | 1.339× | 2.926× | 2.926× |
| All common | 109 | 14 | 95 | 2293.637 | 4315.216 | 2181.980 | 2.001× | 2.117× | 4.391× | 11.888× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 11 | 69 | 1470.306 | 2482.355 | 1126.747 | 1.898× | 1.876× | 4.193× | 11.888× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1481.590 | 930.950 | 2.929× | 2.659× | 4.991× | 6.591× |
| Constrained | 8 | 3 | 5 | 272.691 | 351.271 | 124.283 | 1.248× | 1.339× | 2.926× | 2.926× |
| All common | 109 | 14 | 95 | 2293.637 | 4315.216 | 2181.980 | 2.001× | 2.117× | 4.391× | 11.888× |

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
| Later | 105 | 17 | 88 | 3811.602 | 3968.553 | 225.124 | 1.060× | 1.038× | 1.209× | 1.856× |
| First | 6 | 0 | 6 | 530.061 | 623.225 | 93.164 | 1.216× | 1.225× | 1.311× | 1.311× |
| All Parquet | 111 | 17 | 94 | 4341.663 | 4591.778 | 318.288 | 1.068× | 1.045× | 1.264× | 1.856× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 15 | 96 | 3787.801 | 4737.479 | 953.347 | 1.184× | 1.081× | 1.828× | 3.311× |
| Direct Vortex | 111 | 22 | 89 | 7437.812 | 8001.454 | 595.578 | 1.070× | 1.031× | 1.324× | 1.886× |
| Parquet | 111 | 17 | 94 | 4341.663 | 4591.778 | 318.288 | 1.068× | 1.045× | 1.264× | 1.856× |
| ORC | 111 | 70 | 41 | 5742.514 | 5740.419 | 163.194 | 0.995× | 0.979× | 1.129× | 2.946× |
| All inputs | 444 | 124 | 320 | 21309.789 | 23071.129 | 2030.408 | 1.077× | 1.027× | 1.404× | 3.311× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 16 | 95 | 3400.636 | 4193.663 | 796.769 | 1.198× | 1.045× | 2.820× | 4.359× |
| Direct Vortex | 111 | 27 | 84 | 6920.638 | 7346.934 | 467.148 | 1.065× | 1.024× | 1.400× | 2.027× |
| Parquet | 111 | 25 | 86 | 3943.040 | 4050.079 | 180.819 | 1.053× | 1.027× | 1.327× | 2.336× |
| ORC | 111 | 83 | 28 | 5356.318 | 5211.194 | 49.943 | 0.977× | 0.969× | 1.087× | 4.120× |
| All inputs | 444 | 151 | 293 | 19620.632 | 20801.870 | 1494.679 | 1.071× | 1.017× | 1.451× | 4.359× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1584.897 | 1723.716 | 139.705 | 1.100× | 1.094× | 1.207× | 1.214× |
| Lookups | 9 | 0 | 9 | 234.348 | 286.068 | 51.720 | 1.186× | 1.155× | 1.856× | 1.856× |
| Joins | 24 | 1 | 23 | 797.415 | 844.488 | 47.625 | 1.071× | 1.054× | 1.209× | 1.296× |
| Grouping | 25 | 7 | 18 | 791.651 | 828.607 | 40.640 | 1.042× | 1.021× | 1.197× | 1.209× |
| Wide scans | 4 | 2 | 2 | 352.007 | 311.770 | 20.741 | 0.977× | 1.020× | 1.319× | 1.319× |
| Top-K | 9 | 2 | 7 | 321.553 | 332.569 | 11.451 | 1.038× | 1.026× | 1.112× | 1.112× |
| Filters | 10 | 1 | 9 | 134.854 | 139.693 | 4.903 | 1.081× | 1.024× | 1.430× | 1.430× |
| Distinct | 5 | 2 | 3 | 61.380 | 61.643 | 0.853 | 1.004× | 1.011× | 1.045× | 1.045× |
| Sets | 2 | 1 | 1 | 51.092 | 50.485 | 0.376 | 0.983× | 0.984× | 1.013× | 1.013× |
| Windows | 1 | 0 | 1 | 12.466 | 12.739 | 0.274 | 1.022× | 1.022× | 1.022× | 1.022× |
| All Parquet | 111 | 17 | 94 | 4341.663 | 4591.778 | 318.288 | 1.068× | 1.045× | 1.264× | 1.856× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1506.967 | 1599.283 | 93.612 | 1.071× | 1.073× | 1.119× | 1.159× |
| Grouping | 25 | 7 | 18 | 720.451 | 745.842 | 29.209 | 1.041× | 1.018× | 1.175× | 1.211× |
| Joins | 24 | 8 | 16 | 778.502 | 794.221 | 18.812 | 1.018× | 1.014× | 1.061× | 1.072× |
| Lookups | 9 | 0 | 9 | 77.309 | 91.692 | 14.383 | 1.276× | 1.160× | 2.336× | 2.336× |
| Top-K | 9 | 2 | 7 | 313.676 | 324.460 | 11.263 | 1.038× | 1.025× | 1.114× | 1.114× |
| Wide scans | 4 | 3 | 1 | 299.402 | 243.762 | 7.733 | 0.853× | 0.763× | 1.330× | 1.330× |
| Filters | 10 | 1 | 9 | 127.425 | 131.871 | 4.524 | 1.099× | 1.023× | 1.729× | 1.729× |
| Distinct | 5 | 2 | 3 | 57.969 | 58.063 | 0.738 | 1.002× | 1.006× | 1.044× | 1.044× |
| Sets | 2 | 1 | 1 | 49.592 | 48.926 | 0.332 | 0.982× | 0.982× | 1.012× | 1.012× |
| Windows | 1 | 0 | 1 | 11.746 | 11.959 | 0.213 | 1.018× | 1.018× | 1.018× | 1.018× |
| All Parquet | 111 | 25 | 86 | 3943.040 | 4050.079 | 180.819 | 1.053× | 1.027× | 1.327× | 2.336× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 19.590 | +5.588 |
| skew | 2048 | `point_lookup` | 15.848 | +3.317 |
| clustered | 2048 | `point_lookup` | 15.311 | +0.923 |
| uniform | 256 | `high_group` | 14.834 | +3.803 |
| uniform | 2048 | `point_lookup` | 14.632 | +4.331 |
| tpch | 2048 | `q18` | 13.783 | +10.438 |
| wide | 2048 | `scan_1` | 12.950 | -2.320 |
| tpch | 2048 | `q12` | 9.797 | +5.933 |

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
