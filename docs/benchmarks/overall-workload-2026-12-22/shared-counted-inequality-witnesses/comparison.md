# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-counted-inequality-witnesses/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 859.546 | 526.619 | 2.532× | 2.603× | 3.244× | 3.244× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 917.706 | 393.815 | 1.717× | 1.780× | 4.509× | 6.791× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 772.057 | 342.326 | 1.831× | 1.711× | 3.489× | 3.592× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 478.273 | 286.181 | 2.789× | 2.498× | 4.970× | 4.970× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 417.895 | 259.213 | 2.091× | 1.935× | 4.911× | 4.911× |
| Wide scans | 4 | 0 | 4 | 204.993 | 402.858 | 197.865 | 2.881× | 1.869× | 12.531× | 12.531× |
| Top-K | 9 | 2 | 7 | 263.112 | 336.183 | 116.678 | 1.571× | 1.536× | 3.597× | 3.597× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 128.026 | 95.207 | 3.902× | 3.903× | 3.950× | 3.950× |
| Sets | 2 | 0 | 2 | 36.130 | 51.972 | 15.841 | 1.425× | 1.429× | 1.529× | 1.529× |
| Windows | 1 | 0 | 1 | 4.359 | 12.615 | 8.255 | 2.894× | 2.894× | 2.894× | 2.894× |
| All common | 109 | 12 | 97 | 2293.637 | 4377.131 | 2242.001 | 2.004× | 2.057× | 4.509× | 12.531× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1441.931 | 891.291 | 2.843× | 2.603× | 4.970× | 6.791× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 911.509 | 415.348 | 1.749× | 1.935× | 3.597× | 4.897× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 605.177 | 284.841 | 1.842× | 1.796× | 3.489× | 3.489× |
| Projection & width | 12 | 2 | 10 | 395.566 | 576.394 | 224.435 | 1.617× | 1.549× | 12.531× | 12.531× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 270.567 | 170.555 | 2.651× | 2.894× | 4.911× | 4.911× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 219.482 | 129.084 | 2.501× | 2.546× | 3.828× | 3.828× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 352.071 | 126.447 | 1.251× | 1.360× | 2.988× | 2.988× |
| All common | 109 | 12 | 97 | 2293.637 | 4377.131 | 2242.001 | 2.004× | 2.057× | 4.509× | 12.531× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 9 | 71 | 1470.306 | 2583.129 | 1224.263 | 1.917× | 1.885× | 4.460× | 12.531× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1441.931 | 891.291 | 2.843× | 2.603× | 4.970× | 6.791× |
| Constrained | 8 | 3 | 5 | 272.691 | 352.071 | 126.447 | 1.251× | 1.360× | 2.988× | 2.988× |
| All common | 109 | 12 | 97 | 2293.637 | 4377.131 | 2242.001 | 2.004× | 2.057× | 4.509× | 12.531× |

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
| Later | 105 | 4 | 101 | 3811.602 | 4034.582 | 227.167 | 1.063× | 1.038× | 1.188× | 1.473× |
| First | 6 | 0 | 6 | 530.061 | 628.397 | 98.336 | 1.206× | 1.233× | 1.293× | 1.293× |
| All Parquet | 111 | 4 | 107 | 4341.663 | 4662.980 | 325.503 | 1.070× | 1.040× | 1.244× | 1.473× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 12 | 99 | 3787.801 | 4428.108 | 644.519 | 1.132× | 1.049× | 1.722× | 2.874× |
| Direct Vortex | 111 | 35 | 76 | 7437.812 | 7859.501 | 485.917 | 1.052× | 1.014× | 1.355× | 1.793× |
| Parquet | 111 | 4 | 107 | 4341.663 | 4662.980 | 325.503 | 1.070× | 1.040× | 1.244× | 1.473× |
| ORC | 111 | 21 | 90 | 5742.514 | 6032.082 | 310.434 | 1.057× | 1.025× | 1.191× | 2.885× |
| All inputs | 444 | 72 | 372 | 21309.789 | 22982.670 | 1766.373 | 1.077× | 1.032× | 1.318× | 2.885× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 17 | 94 | 3400.636 | 3916.056 | 521.616 | 1.143× | 1.040× | 2.713× | 4.317× |
| Direct Vortex | 111 | 42 | 69 | 6920.638 | 7212.035 | 367.001 | 1.044× | 1.007× | 1.412× | 1.923× |
| Parquet | 111 | 8 | 103 | 3943.040 | 4138.733 | 201.293 | 1.057× | 1.032× | 1.240× | 1.358× |
| ORC | 111 | 28 | 83 | 5356.318 | 5490.441 | 163.490 | 1.039× | 1.015× | 1.136× | 4.233× |
| All inputs | 444 | 95 | 349 | 19620.632 | 20757.266 | 1253.399 | 1.070× | 1.022× | 1.312× | 4.317× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1584.897 | 1692.310 | 111.068 | 1.071× | 1.071× | 1.155× | 1.201× |
| Wide scans | 4 | 0 | 4 | 352.007 | 402.858 | 50.852 | 1.206× | 1.229× | 1.318× | 1.318× |
| Joins | 24 | 0 | 24 | 797.415 | 848.081 | 50.666 | 1.075× | 1.056× | 1.177× | 1.473× |
| Grouping | 25 | 1 | 24 | 791.651 | 838.153 | 46.886 | 1.054× | 1.032× | 1.188× | 1.222× |
| Lookups | 9 | 0 | 9 | 234.348 | 275.881 | 41.533 | 1.111× | 1.096× | 1.271× | 1.271× |
| Top-K | 9 | 0 | 9 | 321.553 | 336.183 | 14.630 | 1.049× | 1.030× | 1.162× | 1.162× |
| Filters | 10 | 1 | 9 | 134.854 | 142.014 | 7.243 | 1.074× | 1.042× | 1.293× | 1.293× |
| Distinct | 5 | 1 | 4 | 61.380 | 62.913 | 1.596 | 1.025× | 1.028× | 1.043× | 1.043× |
| Sets | 2 | 0 | 2 | 51.092 | 51.972 | 0.880 | 1.015× | 1.015× | 1.030× | 1.030× |
| Windows | 1 | 0 | 1 | 12.466 | 12.615 | 0.149 | 1.012× | 1.012× | 1.012× | 1.012× |
| All Parquet | 111 | 4 | 107 | 4341.663 | 4662.980 | 325.503 | 1.070× | 1.040× | 1.244× | 1.473× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1575.576 | 73.295 | 1.052× | 1.058× | 1.101× | 1.162× |
| Wide scans | 4 | 0 | 4 | 299.402 | 334.894 | 35.492 | 1.184× | 1.179× | 1.329× | 1.329× |
| Grouping | 25 | 1 | 24 | 720.451 | 753.073 | 33.013 | 1.052× | 1.033× | 1.190× | 1.194× |
| Joins | 24 | 2 | 22 | 778.502 | 802.337 | 24.095 | 1.035× | 1.023× | 1.075× | 1.271× |
| Top-K | 9 | 0 | 9 | 313.676 | 327.860 | 14.184 | 1.049× | 1.030× | 1.163× | 1.163× |
| Lookups | 9 | 0 | 9 | 77.309 | 89.543 | 12.234 | 1.126× | 1.022× | 1.358× | 1.358× |
| Filters | 10 | 1 | 9 | 127.425 | 133.808 | 6.537 | 1.062× | 1.036× | 1.318× | 1.318× |
| Distinct | 5 | 1 | 4 | 57.969 | 59.378 | 1.473 | 1.025× | 1.028× | 1.042× | 1.042× |
| Sets | 2 | 1 | 1 | 49.592 | 50.402 | 0.855 | 1.014× | 1.014× | 1.030× | 1.030× |
| Windows | 1 | 0 | 1 | 11.746 | 11.861 | 0.115 | 1.010× | 1.010× | 1.010× | 1.010× |
| All Parquet | 111 | 8 | 103 | 3943.040 | 4138.733 | 201.293 | 1.057× | 1.032× | 1.240× | 1.358× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 27.843 | +11.278 |
| uniform | 256 | `high_group` | 16.757 | +3.725 |
| wide | 2048 | `scan_1` | 16.749 | +1.537 |
| skew | 2048 | `point_lookup` | 16.299 | +3.258 |
| uniform | 2048 | `point_lookup` | 15.962 | +4.622 |
| wide | 2048 | `scan_16` | 14.530 | +14.489 |
| wide | 2048 | `scan_32` | 11.800 | +11.766 |
| tpch | 2048 | `q18` | 10.026 | +9.483 |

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
