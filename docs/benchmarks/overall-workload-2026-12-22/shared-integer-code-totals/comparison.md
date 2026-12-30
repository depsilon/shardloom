# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-integer-code-totals/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 850.498 | 517.571 | 2.520× | 2.590× | 3.121× | 3.121× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 919.195 | 392.529 | 1.718× | 1.759× | 4.464× | 6.844× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 784.856 | 355.125 | 1.870× | 1.729× | 3.501× | 3.553× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 488.852 | 296.760 | 2.844× | 2.564× | 5.078× | 5.078× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 414.338 | 255.656 | 2.102× | 1.914× | 4.874× | 4.874× |
| Top-K | 9 | 2 | 7 | 263.112 | 334.743 | 115.144 | 1.562× | 1.478× | 3.550× | 3.550× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 126.110 | 93.291 | 3.844× | 3.845× | 3.918× | 3.918× |
| Wide scans | 4 | 2 | 2 | 204.993 | 269.633 | 79.340 | 2.132× | 1.517× | 11.547× | 11.547× |
| Sets | 2 | 0 | 2 | 36.130 | 52.188 | 16.057 | 1.431× | 1.435× | 1.535× | 1.535× |
| Windows | 1 | 0 | 1 | 4.359 | 12.648 | 8.288 | 2.901× | 2.901× | 2.901× | 2.901× |
| All common | 109 | 14 | 95 | 2293.637 | 4253.060 | 2129.761 | 1.994× | 2.105× | 4.464× | 11.547× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1444.137 | 893.497 | 2.853× | 2.591× | 5.078× | 6.844× |
| Distribution sensitivity | 33 | 7 | 26 | 563.995 | 908.125 | 411.585 | 1.757× | 1.914× | 3.560× | 4.545× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 607.732 | 287.397 | 1.879× | 1.760× | 3.494× | 3.494× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 268.581 | 168.569 | 2.629× | 2.901× | 4.874× | 4.874× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 362.454 | 134.434 | 1.291× | 1.373× | 3.003× | 3.003× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 217.942 | 127.544 | 2.448× | 2.536× | 3.839× | 3.839× |
| Projection & width | 12 | 4 | 8 | 395.566 | 444.090 | 106.736 | 1.477× | 1.374× | 11.547× | 11.547× |
| All common | 109 | 14 | 95 | 2293.637 | 4253.060 | 2129.761 | 1.994× | 2.105× | 4.464× | 11.547× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 11 | 69 | 1470.306 | 2446.469 | 1101.830 | 1.896× | 1.805× | 4.097× | 11.547× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1444.137 | 893.497 | 2.853× | 2.591× | 5.078× | 6.844× |
| Constrained | 8 | 3 | 5 | 272.691 | 362.454 | 134.434 | 1.291× | 1.373× | 3.003× | 3.003× |
| All common | 109 | 14 | 95 | 2293.637 | 4253.060 | 2129.761 | 1.994× | 2.105× | 4.464× | 11.547× |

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
| Later | 105 | 5 | 100 | 3811.602 | 3920.342 | 210.562 | 1.059× | 1.041× | 1.228× | 1.338× |
| First | 6 | 0 | 6 | 530.061 | 614.364 | 84.303 | 1.171× | 1.210× | 1.270× | 1.270× |
| All Parquet | 111 | 5 | 106 | 4341.663 | 4534.707 | 294.865 | 1.065× | 1.043× | 1.235× | 1.338× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 13 | 98 | 3787.801 | 4503.533 | 720.601 | 1.141× | 1.053× | 1.757× | 3.317× |
| Direct Vortex | 111 | 31 | 80 | 7437.812 | 7894.390 | 497.678 | 1.055× | 1.019× | 1.311× | 1.860× |
| Parquet | 111 | 5 | 106 | 4341.663 | 4534.707 | 294.865 | 1.065× | 1.043× | 1.235× | 1.338× |
| ORC | 111 | 25 | 86 | 5742.514 | 6019.656 | 289.066 | 1.057× | 1.023× | 1.206× | 2.881× |
| All inputs | 444 | 74 | 370 | 21309.789 | 22952.285 | 1802.209 | 1.079× | 1.034× | 1.319× | 3.317× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 16 | 95 | 3400.636 | 3984.625 | 589.795 | 1.153× | 1.037× | 2.740× | 4.372× |
| Direct Vortex | 111 | 39 | 72 | 6920.638 | 7238.074 | 366.618 | 1.044× | 1.010× | 1.327× | 1.997× |
| Parquet | 111 | 9 | 102 | 3943.040 | 4007.541 | 171.071 | 1.040× | 1.034× | 1.222× | 1.358× |
| ORC | 111 | 29 | 82 | 5356.318 | 5497.857 | 159.394 | 1.043× | 1.012× | 1.120× | 4.187× |
| All inputs | 444 | 93 | 351 | 19620.632 | 20728.096 | 1286.878 | 1.069× | 1.023× | 1.314× | 4.372× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1584.897 | 1690.344 | 105.695 | 1.074× | 1.069× | 1.156× | 1.228× |
| Joins | 24 | 0 | 24 | 797.415 | 858.691 | 61.276 | 1.097× | 1.063× | 1.319× | 1.338× |
| Grouping | 25 | 0 | 25 | 791.651 | 838.212 | 46.561 | 1.051× | 1.031× | 1.204× | 1.228× |
| Lookups | 9 | 0 | 9 | 234.348 | 272.492 | 38.144 | 1.117× | 1.049× | 1.270× | 1.270× |
| Wide scans | 4 | 2 | 2 | 352.007 | 269.633 | 19.023 | 0.892× | 0.924× | 1.331× | 1.331× |
| Top-K | 9 | 2 | 7 | 321.553 | 334.743 | 13.366 | 1.043× | 1.023× | 1.182× | 1.182× |
| Filters | 10 | 0 | 10 | 134.854 | 141.847 | 6.992 | 1.079× | 1.054× | 1.257× | 1.257× |
| Distinct | 5 | 0 | 5 | 61.380 | 63.910 | 2.530 | 1.041× | 1.043× | 1.048× | 1.048× |
| Sets | 2 | 0 | 2 | 51.092 | 52.188 | 1.096 | 1.019× | 1.019× | 1.034× | 1.034× |
| Windows | 1 | 0 | 1 | 12.466 | 12.648 | 0.182 | 1.015× | 1.015× | 1.015× | 1.015× |
| All Parquet | 111 | 5 | 106 | 4341.663 | 4534.707 | 294.865 | 1.065× | 1.043× | 1.235× | 1.338× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1506.967 | 1569.636 | 63.266 | 1.049× | 1.041× | 1.147× | 1.163× |
| Grouping | 25 | 0 | 25 | 720.451 | 752.981 | 32.530 | 1.050× | 1.030× | 1.184× | 1.208× |
| Joins | 24 | 2 | 22 | 778.502 | 809.965 | 31.840 | 1.037× | 1.023× | 1.133× | 1.189× |
| Top-K | 9 | 2 | 7 | 313.676 | 326.504 | 13.053 | 1.043× | 1.023× | 1.187× | 1.187× |
| Lookups | 9 | 0 | 9 | 77.309 | 90.138 | 12.829 | 1.139× | 1.042× | 1.358× | 1.358× |
| Wide scans | 4 | 3 | 1 | 299.402 | 202.061 | 7.989 | 0.729× | 0.629× | 1.341× | 1.341× |
| Filters | 10 | 1 | 9 | 127.425 | 133.661 | 6.276 | 1.067× | 1.053× | 1.242× | 1.242× |
| Distinct | 5 | 0 | 5 | 57.969 | 60.078 | 2.108 | 1.037× | 1.043× | 1.048× | 1.048× |
| Sets | 2 | 0 | 2 | 49.592 | 50.630 | 1.038 | 1.018× | 1.019× | 1.034× | 1.034× |
| Windows | 1 | 0 | 1 | 11.746 | 11.887 | 0.141 | 1.012× | 1.012× | 1.012× | 1.012× |
| All Parquet | 111 | 9 | 102 | 3943.040 | 4007.541 | 171.071 | 1.040× | 1.034× | 1.222× | 1.358× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| tpch | 2048 | `q01` | 23.670 | +7.291 |
| uniform | 256 | `high_group` | 17.207 | +4.000 |
| skew | 2048 | `point_lookup` | 16.235 | +3.253 |
| uniform | 2048 | `point_lookup` | 15.405 | +4.295 |
| wide | 2048 | `scan_1` | 10.942 | -3.786 |
| uniform | 256 | `inner_1m` | 10.029 | +9.575 |
| tpch | 2048 | `q18` | 9.438 | +8.849 |
| wide | 2048 | `scan_4` | 8.082 | +7.989 |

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
