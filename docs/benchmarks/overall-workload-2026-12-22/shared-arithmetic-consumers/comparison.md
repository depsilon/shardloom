# Informational timing comparison

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-arithmetic-consumers/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 952.848 | 619.922 | 2.831× | 2.817× | 3.582× | 3.582× |
| Grouping and DISTINCT | 30 | 3 | 27 | 638.792 | 1031.019 | 472.096 | 2.013× | 2.509× | 4.831× | 6.127× |
| Direct joins, outer joins and fanout | 22 | 0 | 22 | 429.731 | 856.421 | 426.690 | 2.099× | 1.992× | 4.146× | 4.527× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 496.808 | 338.126 | 2.884× | 2.577× | 8.656× | 8.656× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 522.885 | 330.793 | 3.069× | 2.885× | 5.487× | 5.487× |
| Top-K | 9 | 1 | 8 | 263.112 | 410.835 | 161.857 | 1.910× | 1.929× | 4.043× | 4.043× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 150.406 | 117.586 | 4.571× | 4.576× | 4.773× | 4.773× |
| Wide scans | 4 | 0 | 4 | 204.993 | 316.125 | 111.132 | 2.389× | 1.620× | 11.756× | 11.756× |
| Sets | 2 | 0 | 2 | 36.130 | 64.370 | 28.239 | 1.755× | 1.764× | 1.947× | 1.947× |
| Windows | 1 | 0 | 1 | 4.359 | 17.561 | 13.202 | 4.028× | 4.028× | 4.028× | 4.028× |
| All common | 109 | 4 | 105 | 2293.637 | 4819.278 | 2619.644 | 2.365× | 2.468× | 5.325× | 11.756× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1580.416 | 1029.776 | 3.119× | 2.885× | 5.487× | 6.127× |
| Distribution sensitivity | 33 | 2 | 31 | 563.995 | 1051.279 | 528.229 | 2.191× | 2.172× | 6.785× | 8.656× |
| Join scale & fanout | 16 | 0 | 16 | 320.336 | 675.015 | 354.679 | 2.092× | 1.981× | 4.146× | 4.146× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 315.668 | 215.657 | 3.199× | 3.971× | 5.325× | 5.325× |
| Projection & width | 12 | 1 | 11 | 395.566 | 547.473 | 166.041 | 1.932× | 1.785× | 11.756× | 11.756× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 256.384 | 165.986 | 2.893× | 2.829× | 4.480× | 4.480× |
| Constrained memory | 8 | 1 | 7 | 272.691 | 393.042 | 159.276 | 1.465× | 1.852× | 2.964× | 2.964× |
| All common | 109 | 4 | 105 | 2293.637 | 4819.278 | 2619.644 | 2.365× | 2.468× | 5.325× | 11.756× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 3 | 77 | 1470.306 | 2845.820 | 1430.592 | 2.307× | 2.185× | 4.831× | 11.756× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1580.416 | 1029.776 | 3.119× | 2.885× | 5.487× | 6.127× |
| Constrained | 8 | 1 | 7 | 272.691 | 393.042 | 159.276 | 1.465× | 1.852× | 2.964× | 2.964× |
| All common | 109 | 4 | 105 | 2293.637 | 4819.278 | 2619.644 | 2.365× | 2.468× | 5.325× | 11.756× |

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
| Later | 105 | 3 | 102 | 3811.602 | 4465.363 | 709.246 | 1.261× | 1.206× | 1.608× | 4.457× |
| First | 6 | 0 | 6 | 530.061 | 630.847 | 100.786 | 1.251× | 1.236× | 1.518× | 1.518× |
| All Parquet | 111 | 3 | 108 | 4341.663 | 5096.211 | 810.032 | 1.261× | 1.208× | 1.608× | 4.457× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 0 | 111 | 3787.801 | 7547.479 | 3759.678 | 2.139× | 1.972× | 4.552× | 8.342× |
| Parquet | 111 | 3 | 108 | 4341.663 | 5096.211 | 810.032 | 1.261× | 1.208× | 1.608× | 4.457× |
| Direct Vortex | 111 | 16 | 95 | 7437.812 | 8068.339 | 768.129 | 1.074× | 1.050× | 1.373× | 1.800× |
| ORC | 111 | 17 | 94 | 5742.514 | 6041.505 | 338.244 | 1.104× | 1.071× | 1.336× | 5.674× |
| All inputs | 444 | 36 | 408 | 21309.789 | 26753.534 | 5676.083 | 1.337× | 1.175× | 3.047× | 8.342× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 0 | 111 | 3400.636 | 6915.969 | 3515.333 | 2.183× | 2.016× | 4.550× | 8.591× |
| Direct Vortex | 111 | 17 | 94 | 6920.638 | 7402.211 | 623.444 | 1.074× | 1.040× | 1.424× | 1.937× |
| Parquet | 111 | 5 | 106 | 3943.040 | 4388.449 | 512.836 | 1.181× | 1.145× | 1.575× | 3.264× |
| ORC | 111 | 43 | 68 | 5356.318 | 5379.275 | 103.477 | 1.012× | 1.012× | 1.118× | 1.476× |
| All inputs | 444 | 65 | 379 | 19620.632 | 24085.904 | 4755.090 | 1.294× | 1.105× | 3.264× | 8.591× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1584.897 | 1815.454 | 230.720 | 1.167× | 1.159× | 1.326× | 1.340× |
| Joins | 24 | 0 | 24 | 797.415 | 949.158 | 151.743 | 1.236× | 1.183× | 1.501× | 1.595× |
| Grouping | 25 | 0 | 25 | 791.651 | 938.920 | 147.269 | 1.209× | 1.208× | 1.567× | 1.600× |
| Lookups | 9 | 0 | 9 | 234.348 | 327.458 | 93.110 | 1.529× | 1.497× | 2.612× | 2.612× |
| Top-K | 9 | 0 | 9 | 321.553 | 410.835 | 89.282 | 1.276× | 1.274× | 1.638× | 1.638× |
| Filters | 10 | 0 | 10 | 134.854 | 169.350 | 34.496 | 1.484× | 1.309× | 4.457× | 4.457× |
| Distinct | 5 | 0 | 5 | 61.380 | 86.981 | 25.601 | 1.413× | 1.421× | 1.608× | 1.608× |
| Wide scans | 4 | 2 | 2 | 352.007 | 316.125 | 19.439 | 1.000× | 1.007× | 1.297× | 1.297× |
| Sets | 2 | 0 | 2 | 51.092 | 64.370 | 13.278 | 1.249× | 1.251× | 1.312× | 1.312× |
| Windows | 1 | 0 | 1 | 12.466 | 17.561 | 5.095 | 1.409× | 1.409× | 1.409× | 1.409× |
| All Parquet | 111 | 3 | 108 | 4341.663 | 5096.211 | 810.032 | 1.261× | 1.208× | 1.608× | 4.457× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 2 | 20 | 1506.967 | 1674.471 | 171.718 | 1.126× | 1.125× | 1.306× | 1.334× |
| Joins | 24 | 0 | 24 | 778.502 | 876.105 | 97.603 | 1.155× | 1.121× | 1.329× | 1.345× |
| Grouping | 25 | 0 | 25 | 720.451 | 807.614 | 87.163 | 1.135× | 1.126× | 1.227× | 1.304× |
| Top-K | 9 | 0 | 9 | 313.676 | 384.626 | 70.949 | 1.225× | 1.181× | 1.639× | 1.639× |
| Lookups | 9 | 0 | 9 | 77.309 | 110.843 | 33.534 | 1.559× | 1.442× | 3.264× | 3.264× |
| Filters | 10 | 0 | 10 | 127.425 | 150.114 | 22.689 | 1.328× | 1.241× | 2.162× | 2.162× |
| Distinct | 5 | 0 | 5 | 57.969 | 69.276 | 11.307 | 1.191× | 1.174× | 1.300× | 1.300× |
| Sets | 2 | 0 | 2 | 49.592 | 59.787 | 10.195 | 1.201× | 1.201× | 1.230× | 1.230× |
| Wide scans | 4 | 3 | 1 | 299.402 | 242.800 | 6.609 | 0.825× | 0.769× | 1.282× | 1.282× |
| Windows | 1 | 0 | 1 | 11.746 | 12.814 | 1.068 | 1.091× | 1.091× | 1.091× | 1.091× |
| All Parquet | 111 | 5 | 106 | 3943.040 | 4388.449 | 512.836 | 1.181× | 1.145× | 1.575× | 3.264× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| clustered | 2048 | `point_lookup` | 25.525 | +3.028 |
| tpch | 2048 | `q19` | 19.692 | +18.940 |
| wide | 2048 | `top_16` | 19.147 | +14.974 |
| uniform | 256 | `filtered_top` | 18.892 | +18.443 |
| skew | 2048 | `point_lookup` | 17.626 | +3.495 |
| wide | 2048 | `top_32` | 17.452 | +13.247 |
| tpch | 2048 | `q06` | 17.275 | +16.145 |
| uniform | 2048 | `point_lookup` | 16.940 | +4.262 |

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
