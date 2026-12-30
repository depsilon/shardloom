# Where the retained changes helped and where time remains

[Control](../shared-shared-packed-rank/README.md) · [Current](../shared-bound-filter-terms/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 855.319 | 522.393 | 2.527× | 2.377× | 3.481× | 3.481× |
| Grouping and DISTINCT | 30 | 10 | 20 | 638.792 | 877.135 | 356.718 | 1.659× | 1.763× | 4.474× | 6.188× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 736.899 | 307.346 | 1.723× | 1.595× | 3.422× | 3.492× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 456.597 | 264.505 | 2.619× | 2.320× | 4.204× | 4.204× |
| Lookups and filters | 19 | 1 | 18 | 158.682 | 373.379 | 214.697 | 1.946× | 1.896× | 5.031× | 5.031× |
| Wide scans | 4 | 0 | 4 | 204.993 | 351.558 | 146.565 | 2.412× | 1.576× | 9.843× | 9.843× |
| Top-K | 9 | 2 | 7 | 263.112 | 325.233 | 105.568 | 1.513× | 1.482× | 3.529× | 3.529× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 125.147 | 92.328 | 3.813× | 3.813× | 3.826× | 3.826× |
| Sets | 2 | 0 | 2 | 36.130 | 52.282 | 16.151 | 1.436× | 1.439× | 1.525× | 1.525× |
| Windows | 1 | 0 | 1 | 4.359 | 12.718 | 8.359 | 2.917× | 2.917× | 2.917× | 2.917× |
| All common | 109 | 14 | 95 | 2293.637 | 4166.266 | 2034.629 | 1.907× | 1.983× | 4.204× | 9.843× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1376.869 | 826.229 | 2.693× | 2.377× | 4.204× | 6.188× |
| Distribution sensitivity | 33 | 8 | 25 | 563.995 | 853.917 | 357.729 | 1.662× | 1.896× | 3.529× | 4.556× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 611.482 | 291.324 | 1.811× | 1.657× | 3.492× | 3.492× |
| Projection & width | 12 | 2 | 10 | 395.566 | 519.663 | 167.544 | 1.486× | 1.422× | 9.843× | 9.843× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 265.109 | 165.097 | 2.580× | 2.917× | 5.031× | 5.031× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 211.169 | 120.772 | 2.337× | 2.500× | 3.835× | 3.835× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 328.057 | 105.935 | 1.185× | 1.286× | 2.418× | 2.418× |
| All common | 109 | 14 | 95 | 2293.637 | 4166.266 | 2034.629 | 1.907× | 1.983× | 4.204× | 9.843× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 11 | 69 | 1470.306 | 2461.340 | 1102.465 | 1.827× | 1.675× | 4.087× | 9.843× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1376.869 | 826.229 | 2.693× | 2.377× | 4.204× | 6.188× |
| Constrained | 8 | 3 | 5 | 272.691 | 328.057 | 105.935 | 1.185× | 1.286× | 2.418× | 2.418× |
| All common | 109 | 14 | 95 | 2293.637 | 4166.266 | 2034.629 | 1.907× | 1.983× | 4.204× | 9.843× |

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
| Later | 105 | 57 | 48 | 3928.190 | 3892.671 | 19.010 | 0.997× | 0.999× | 1.025× | 1.038× |
| First | 6 | 0 | 6 | 533.169 | 535.460 | 2.291 | 1.005× | 1.005× | 1.011× | 1.011× |
| All Parquet | 111 | 57 | 54 | 4461.359 | 4428.131 | 21.301 | 0.997× | 1.000× | 1.025× | 1.038× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 15 | 96 | 3891.741 | 4222.040 | 365.738 | 1.071× | 1.042× | 1.417× | 2.103× |
| Direct Vortex | 111 | 49 | 62 | 7469.288 | 7464.531 | 54.098 | 1.000× | 1.002× | 1.030× | 1.048× |
| ORC | 111 | 61 | 50 | 5902.878 | 5860.122 | 30.409 | 0.995× | 0.999× | 1.025× | 1.052× |
| Parquet | 111 | 57 | 54 | 4461.359 | 4428.131 | 21.301 | 0.997× | 1.000× | 1.025× | 1.038× |
| All inputs | 444 | 182 | 262 | 21725.266 | 21974.825 | 471.546 | 1.015× | 1.003× | 1.101× | 2.103× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 16 | 95 | 3500.695 | 3808.088 | 344.241 | 1.087× | 1.040× | 1.438× | 3.673× |
| Direct Vortex | 111 | 51 | 60 | 6948.437 | 6941.303 | 52.168 | 1.001× | 1.002× | 1.033× | 1.130× |
| ORC | 111 | 61 | 50 | 5510.959 | 5471.307 | 30.174 | 0.996× | 0.999× | 1.044× | 1.072× |
| Parquet | 111 | 58 | 53 | 4062.068 | 4026.145 | 18.727 | 0.997× | 0.999× | 1.027× | 1.039× |
| All inputs | 444 | 186 | 258 | 20022.159 | 20246.842 | 445.310 | 1.019× | 1.003× | 1.102× | 3.673× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Grouping | 25 | 6 | 19 | 795.164 | 802.431 | 8.514 | 1.008× | 1.005× | 1.036× | 1.038× |
| Joins | 24 | 13 | 11 | 844.357 | 844.572 | 3.566 | 1.001× | 1.000× | 1.015× | 1.018× |
| Top-K | 9 | 3 | 6 | 323.008 | 325.233 | 3.232 | 1.004× | 1.008× | 1.025× | 1.025× |
| Lookups | 9 | 4 | 5 | 234.070 | 234.570 | 1.727 | 0.997× | 1.002× | 1.025× | 1.025× |
| TPC-H | 22 | 20 | 2 | 1646.217 | 1603.800 | 1.415 | 0.974× | 0.994× | 1.002× | 1.018× |
| Wide scans | 4 | 2 | 2 | 353.167 | 351.558 | 1.052 | 1.003× | 1.000× | 1.029× | 1.029× |
| Filters | 10 | 5 | 5 | 138.692 | 138.809 | 0.658 | 1.001× | 1.000× | 1.024× | 1.024× |
| Sets | 2 | 1 | 1 | 51.682 | 52.282 | 0.624 | 1.014× | 1.014× | 1.029× | 1.029× |
| Distinct | 5 | 3 | 2 | 62.313 | 62.159 | 0.483 | 0.998× | 0.995× | 1.022× | 1.022× |
| Windows | 1 | 0 | 1 | 12.689 | 12.718 | 0.029 | 1.002× | 1.002× | 1.002× | 1.002× |
| All Parquet | 111 | 57 | 54 | 4461.359 | 4428.131 | 21.301 | 0.997× | 1.000× | 1.025× | 1.038× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Grouping | 25 | 7 | 18 | 725.462 | 732.206 | 7.904 | 1.008× | 1.005× | 1.036× | 1.039× |
| Joins | 24 | 12 | 12 | 825.041 | 825.251 | 3.513 | 1.001× | 0.999× | 1.014× | 1.017× |
| Top-K | 9 | 3 | 6 | 315.001 | 317.164 | 3.173 | 1.004× | 1.008× | 1.027× | 1.027× |
| TPC-H | 22 | 21 | 1 | 1566.912 | 1524.063 | 1.034 | 0.973× | 0.994× | 1.000× | 1.018× |
| Wide scans | 4 | 2 | 2 | 299.492 | 297.656 | 0.824 | 1.005× | 1.005× | 1.029× | 1.029× |
| Filters | 10 | 5 | 5 | 131.045 | 131.130 | 0.708 | 1.003× | 1.000× | 1.027× | 1.027× |
| Distinct | 5 | 3 | 2 | 58.799 | 58.667 | 0.548 | 0.999× | 0.991× | 1.027× | 1.027× |
| Sets | 2 | 0 | 2 | 50.159 | 50.704 | 0.545 | 1.013× | 1.013× | 1.026× | 1.026× |
| Lookups | 9 | 5 | 4 | 78.209 | 77.341 | 0.465 | 0.991× | 0.996× | 1.023× | 1.023× |
| Windows | 1 | 0 | 1 | 11.949 | 11.962 | 0.013 | 1.001× | 1.001× | 1.001× | 1.001× |
| All Parquet | 111 | 58 | 53 | 4062.068 | 4026.145 | 18.727 | 0.997× | 0.999× | 1.027× | 1.039× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| uniform | 2048 | `compare_periods` | 2.009 | +1.999 |
| uniform | 2048 | `conversion_proxy` | 1.355 | +1.354 |
| skew | 2048 | `text_int` | 1.080 | +1.090 |
| tpch | 2048 | `q19` | 1.048 | +1.034 |
| wide | 2048 | `top_32` | 0.955 | +0.915 |
| uniform | 2048 | `point_lookup` | 0.750 | -0.059 |
| uniform | 2048 | `filtered_top` | 0.741 | +0.771 |
| wide | 2048 | `scan_4` | 0.728 | +0.693 |

## Reproduce

From this directory, compare the two committed receipts without executing queries.

```sh
python3 ../compare_trials.py ../shared-shared-packed-rank .
```

With the original worker receipt directory, add `--workers PATH` to check
the input identities, output digests, native reservations and no-fallback fields.
The [resource receipt](paired_resources.json) preserves these checks.
Sampled resident memory covers supervised processes together. A native grant
bounds tracked state. Neither quantity establishes a process memory cap.
There is no new CPU study, rival pass or ClickBench ranking here.
