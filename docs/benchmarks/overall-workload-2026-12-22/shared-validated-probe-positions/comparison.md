# Informational timing comparison

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-validated-probe-positions/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 942.218 | 609.292 | 2.762× | 2.652× | 3.671× | 3.671× |
| Grouping and DISTINCT | 30 | 7 | 23 | 638.792 | 959.138 | 413.943 | 1.833× | 1.991× | 4.669× | 5.985× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 806.460 | 376.729 | 1.951× | 1.810× | 3.656× | 3.747× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 476.825 | 318.143 | 2.708× | 2.531× | 7.261× | 7.261× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 499.169 | 307.077 | 2.908× | 2.692× | 5.385× | 5.385× |
| Top-K | 9 | 2 | 7 | 263.112 | 388.015 | 145.933 | 1.813× | 1.817× | 4.108× | 4.108× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 137.207 | 104.387 | 4.183× | 4.188× | 4.383× | 4.383× |
| Wide scans | 4 | 0 | 4 | 204.993 | 308.706 | 103.713 | 2.323× | 1.603× | 11.510× | 11.510× |
| Sets | 2 | 0 | 2 | 36.130 | 59.818 | 23.688 | 1.642× | 1.645× | 1.755× | 1.755× |
| Windows | 1 | 0 | 1 | 4.359 | 13.791 | 9.431 | 3.164× | 3.164× | 3.164× | 3.164× |
| All common | 109 | 9 | 100 | 2293.637 | 4591.347 | 2412.336 | 2.208× | 2.357× | 5.162× | 11.510× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1543.684 | 993.044 | 3.006× | 2.736× | 5.385× | 5.985× |
| Distribution sensitivity | 33 | 5 | 28 | 563.995 | 988.273 | 475.760 | 2.021× | 2.196× | 6.541× | 7.261× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 629.387 | 309.051 | 1.958× | 1.895× | 3.747× | 3.747× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 289.612 | 189.600 | 2.874× | 3.164× | 5.162× | 5.162× |
| Constrained memory | 8 | 2 | 6 | 272.691 | 381.256 | 150.680 | 1.401× | 1.726× | 2.979× | 2.979× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 239.961 | 149.563 | 2.740× | 2.573× | 4.400× | 4.400× |
| Projection & width | 12 | 2 | 10 | 395.566 | 519.175 | 144.638 | 1.772× | 1.665× | 11.510× | 11.510× |
| All common | 109 | 9 | 100 | 2293.637 | 4591.347 | 2412.336 | 2.208× | 2.357× | 5.162× | 11.510× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 7 | 73 | 1470.306 | 2666.407 | 1268.612 | 2.131× | 2.038× | 4.669× | 11.510× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1543.684 | 993.044 | 3.006× | 2.736× | 5.385× | 5.985× |
| Constrained | 8 | 2 | 6 | 272.691 | 381.256 | 150.680 | 1.401× | 1.726× | 2.979× | 2.979× |
| All common | 109 | 9 | 100 | 2293.637 | 4591.347 | 2412.336 | 2.208× | 2.357× | 5.162× | 11.510× |

## Paired ShardLoom observations

These tables use the integrated control on identical inputs. The monthly cast
uses the verified truncating result on both builds. Session setup is separate.
These observations carry no performance decision.

### First and later Parquet calls in the six sessions

First calls include one-time work such as loading Arrow. Each session starts
with a different query or dataset, so their totals cannot isolate that cost.
The paired file preserves declaration, collect, export and engine separately.
Engine is inside collect. The other three clocks sum to SQL through Arrow.

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Later | 105 | 4 | 101 | 3811.602 | 4240.732 | 491.461 | 1.174× | 1.149× | 1.470× | 3.739× |
| First | 6 | 0 | 6 | 530.061 | 619.880 | 89.819 | 1.227× | 1.227× | 1.464× | 1.464× |
| All Parquet | 111 | 4 | 107 | 4341.663 | 4860.612 | 581.279 | 1.177× | 1.153× | 1.470× | 3.739× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 0 | 111 | 3787.801 | 7496.766 | 3708.964 | 2.108× | 1.952× | 4.297× | 8.210× |
| Parquet | 111 | 4 | 107 | 4341.663 | 4860.612 | 581.279 | 1.177× | 1.153× | 1.470× | 3.739× |
| Direct Vortex | 111 | 49 | 62 | 7437.812 | 7709.261 | 579.179 | 1.036× | 1.008× | 1.350× | 1.766× |
| ORC | 111 | 33 | 78 | 5742.514 | 5935.391 | 256.907 | 1.045× | 1.029× | 1.267× | 2.232× |
| All inputs | 444 | 86 | 358 | 21309.789 | 26002.030 | 5126.330 | 1.280× | 1.110× | 2.951× | 8.210× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 0 | 111 | 3400.636 | 6964.579 | 3563.943 | 2.196× | 2.041× | 4.603× | 8.637× |
| Direct Vortex | 111 | 45 | 66 | 6920.638 | 7092.588 | 484.788 | 1.040× | 1.011× | 1.390× | 1.903× |
| Parquet | 111 | 7 | 104 | 3943.040 | 4313.643 | 444.830 | 1.156× | 1.133× | 1.559× | 3.039× |
| ORC | 111 | 50 | 61 | 5356.318 | 5408.897 | 148.332 | 1.009× | 1.012× | 1.108× | 1.449× |
| All inputs | 444 | 102 | 342 | 19620.632 | 23779.708 | 4641.894 | 1.277× | 1.089× | 3.280× | 8.637× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1584.897 | 1775.431 | 191.789 | 1.126× | 1.124× | 1.302× | 1.320× |
| Joins | 24 | 0 | 24 | 797.415 | 887.291 | 89.876 | 1.147× | 1.120× | 1.284× | 1.378× |
| Grouping | 25 | 0 | 25 | 791.651 | 878.803 | 87.152 | 1.118× | 1.092× | 1.235× | 1.268× |
| Lookups | 9 | 0 | 9 | 234.348 | 312.336 | 77.989 | 1.395× | 1.433× | 1.592× | 1.592× |
| Top-K | 9 | 1 | 8 | 321.553 | 388.015 | 66.683 | 1.211× | 1.168× | 1.621× | 1.621× |
| Filters | 10 | 0 | 10 | 134.854 | 164.489 | 29.634 | 1.430× | 1.262× | 3.739× | 3.739× |
| Wide scans | 4 | 2 | 2 | 352.007 | 308.706 | 17.553 | 0.972× | 0.988× | 1.279× | 1.279× |
| Distinct | 5 | 0 | 5 | 61.380 | 71.932 | 10.552 | 1.171× | 1.155× | 1.254× | 1.254× |
| Sets | 2 | 0 | 2 | 51.092 | 59.818 | 8.726 | 1.169× | 1.169× | 1.182× | 1.182× |
| Windows | 1 | 0 | 1 | 12.466 | 13.791 | 1.325 | 1.106× | 1.106× | 1.106× | 1.106× |
| All Parquet | 111 | 4 | 107 | 4341.663 | 4860.612 | 581.279 | 1.177× | 1.153× | 1.470× | 3.739× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1663.412 | 164.775 | 1.109× | 1.109× | 1.279× | 1.316× |
| Joins | 24 | 0 | 24 | 778.502 | 853.505 | 75.003 | 1.127× | 1.103× | 1.255× | 1.355× |
| Grouping | 25 | 1 | 24 | 720.451 | 784.898 | 64.464 | 1.104× | 1.076× | 1.208× | 1.244× |
| Top-K | 9 | 1 | 8 | 313.676 | 375.942 | 62.858 | 1.201× | 1.156× | 1.620× | 1.620× |
| Lookups | 9 | 0 | 9 | 77.309 | 109.293 | 31.985 | 1.533× | 1.427× | 3.039× | 3.039× |
| Filters | 10 | 0 | 10 | 127.425 | 149.786 | 22.360 | 1.317× | 1.230× | 2.184× | 2.184× |
| Distinct | 5 | 0 | 5 | 57.969 | 66.344 | 8.375 | 1.143× | 1.121× | 1.229× | 1.229× |
| Sets | 2 | 0 | 2 | 49.592 | 57.436 | 7.844 | 1.156× | 1.156× | 1.172× | 1.172× |
| Wide scans | 4 | 3 | 1 | 299.402 | 240.422 | 6.308 | 0.809× | 0.760× | 1.269× | 1.269× |
| Windows | 1 | 0 | 1 | 11.746 | 12.604 | 0.858 | 1.073× | 1.073× | 1.073× | 1.073× |
| All Parquet | 111 | 7 | 104 | 3943.040 | 4313.643 | 444.830 | 1.156× | 1.133× | 1.559× | 3.039× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q09` | 29.112 | +27.704 |
| clustered | 2048 | `point_lookup` | 22.831 | +2.727 |
| tpch | 2048 | `q19` | 18.565 | +17.917 |
| uniform | 256 | `filtered_top` | 18.396 | +17.921 |
| tpch | 2048 | `q05` | 18.200 | +16.968 |
| uniform | 256 | `high_group` | 16.461 | +4.020 |
| uniform | 2048 | `point_lookup` | 15.422 | +4.299 |
| skew | 2048 | `point_lookup` | 15.172 | +3.267 |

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
