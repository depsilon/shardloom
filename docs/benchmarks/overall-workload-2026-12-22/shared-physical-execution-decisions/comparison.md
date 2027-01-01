# Where the retained changes helped and where time remains

[Control](../shared-sealed-dimension-matches/README.md) · [Current](../shared-physical-execution-decisions/README.md) ·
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
| Selective joins and late payloads | 11 | 0 | 11 | 332.927 | 843.249 | 510.322 | 2.487× | 2.416× | 3.131× | 3.131× |
| Grouping and DISTINCT | 30 | 9 | 21 | 638.792 | 899.894 | 374.785 | 1.704× | 1.800× | 4.615× | 6.356× |
| Direct joins, outer joins and fanout | 22 | 1 | 21 | 429.731 | 753.704 | 323.994 | 1.771× | 1.646× | 3.511× | 3.544× |
| Repeated inputs and subqueries | 9 | 0 | 9 | 192.092 | 465.167 | 273.075 | 2.669× | 2.378× | 4.293× | 4.293× |
| Lookups and filters | 19 | 0 | 19 | 158.682 | 392.293 | 233.610 | 2.043× | 1.908× | 5.213× | 5.213× |
| Top-K | 9 | 2 | 7 | 263.112 | 334.536 | 112.867 | 1.560× | 1.540× | 3.684× | 3.684× |
| Decimal and conditional reductions | 2 | 0 | 2 | 32.819 | 128.024 | 95.204 | 3.901× | 3.901× | 3.905× | 3.905× |
| Wide scans | 4 | 1 | 3 | 204.993 | 284.882 | 89.167 | 2.019× | 1.470× | 9.271× | 9.271× |
| Sets | 2 | 0 | 2 | 36.130 | 53.054 | 16.924 | 1.459× | 1.461× | 1.540× | 1.540× |
| Windows | 1 | 0 | 1 | 4.359 | 12.771 | 8.412 | 2.930× | 2.930× | 2.930× | 2.930× |
| All common | 109 | 13 | 96 | 2293.637 | 4167.573 | 2038.361 | 1.942× | 1.983× | 4.293× | 9.271× |

### Same comparison by workload

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H query workload | 21 | 0 | 21 | 550.640 | 1406.591 | 855.951 | 2.751× | 2.416× | 4.293× | 6.356× |
| Distribution sensitivity | 33 | 6 | 27 | 563.995 | 884.673 | 384.923 | 1.721× | 1.908× | 3.684× | 5.213× |
| Join scale & fanout | 16 | 1 | 15 | 320.336 | 596.975 | 276.661 | 1.815× | 1.726× | 3.544× | 3.544× |
| Event analytics mix | 11 | 0 | 11 | 100.012 | 273.210 | 173.198 | 2.666× | 2.930× | 5.020× | 5.020× |
| Operational BI mix | 8 | 0 | 8 | 90.398 | 217.493 | 127.095 | 2.412× | 2.585× | 3.872× | 3.872× |
| Projection & width | 12 | 3 | 9 | 395.566 | 457.693 | 112.848 | 1.438× | 1.330× | 9.271× | 9.271× |
| Constrained memory | 8 | 3 | 5 | 272.691 | 330.939 | 107.684 | 1.203× | 1.334× | 2.469× | 2.469× |
| All common | 109 | 13 | 96 | 2293.637 | 4167.573 | 2038.361 | 1.942× | 1.983× | 4.293× | 9.271× |

### Same comparison by suite

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 80 | 10 | 70 | 1470.306 | 2430.043 | 1074.725 | 1.860× | 1.726× | 4.238× | 9.271× |
| TPC-H | 21 | 0 | 21 | 550.640 | 1406.591 | 855.951 | 2.751× | 2.416× | 4.293× | 6.356× |
| Constrained | 8 | 3 | 5 | 272.691 | 330.939 | 107.684 | 1.203× | 1.334× | 2.469× | 2.469× |
| All common | 109 | 13 | 96 | 2293.637 | 4167.573 | 2038.361 | 1.942× | 1.983× | 4.293× | 9.271× |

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
| Later | 105 | 3 | 102 | 3811.602 | 3884.668 | 140.531 | 1.037× | 1.042× | 1.078× | 1.189× |
| First | 6 | 1 | 5 | 530.061 | 548.579 | 21.017 | 1.040× | 1.028× | 1.167× | 1.167× |
| All Parquet | 111 | 4 | 107 | 4341.663 | 4433.248 | 161.548 | 1.038× | 1.041× | 1.086× | 1.189× |

### SQL through Arrow by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct Vortex | 111 | 13 | 98 | 7437.812 | 7608.514 | 211.066 | 1.027× | 1.025× | 1.085× | 1.199× |
| Arrow IPC | 111 | 8 | 103 | 3787.801 | 3993.258 | 210.396 | 1.051× | 1.043× | 1.143× | 1.292× |
| Parquet | 111 | 4 | 107 | 4341.663 | 4433.248 | 161.548 | 1.038× | 1.041× | 1.086× | 1.189× |
| ORC | 111 | 88 | 23 | 5742.514 | 5557.423 | 19.269 | 0.964× | 0.974× | 1.037× | 1.136× |
| All inputs | 444 | 113 | 331 | 21309.789 | 21592.443 | 602.279 | 1.019× | 1.029× | 1.090× | 1.292× |

### Engine by input

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 111 | 10 | 101 | 3400.636 | 3572.493 | 176.792 | 1.046× | 1.040× | 1.142× | 1.271× |
| Direct Vortex | 111 | 13 | 98 | 6920.638 | 7053.283 | 176.419 | 1.023× | 1.022× | 1.081× | 1.200× |
| Parquet | 111 | 5 | 106 | 3943.040 | 4008.301 | 137.387 | 1.029× | 1.039× | 1.076× | 1.172× |
| ORC | 111 | 95 | 16 | 5356.318 | 5152.693 | 13.822 | 0.956× | 0.968× | 1.037× | 1.110× |
| All inputs | 444 | 123 | 321 | 19620.632 | 19786.770 | 504.420 | 1.013× | 1.026× | 1.089× | 1.271× |

### Parquet SQL through Arrow by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1584.897 | 1635.572 | 51.716 | 1.034× | 1.034× | 1.052× | 1.058× |
| Joins | 24 | 0 | 24 | 797.415 | 832.325 | 34.910 | 1.044× | 1.043× | 1.057× | 1.078× |
| Grouping | 25 | 0 | 25 | 791.651 | 823.265 | 31.614 | 1.044× | 1.042× | 1.067× | 1.100× |
| Lookups | 9 | 0 | 9 | 234.348 | 251.115 | 16.767 | 1.069× | 1.058× | 1.167× | 1.167× |
| Top-K | 9 | 0 | 9 | 321.553 | 334.536 | 12.983 | 1.042× | 1.045× | 1.058× | 1.058× |
| Filters | 10 | 0 | 10 | 134.854 | 141.178 | 6.323 | 1.064× | 1.053× | 1.189× | 1.189× |
| Distinct | 5 | 0 | 5 | 61.380 | 64.550 | 3.170 | 1.051× | 1.051× | 1.096× | 1.096× |
| Sets | 2 | 0 | 2 | 51.092 | 53.054 | 1.962 | 1.039× | 1.039× | 1.040× | 1.040× |
| Wide scans | 4 | 3 | 1 | 352.007 | 284.882 | 1.796 | 0.845× | 0.892× | 1.073× | 1.073× |
| Windows | 1 | 0 | 1 | 12.466 | 12.771 | 0.305 | 1.025× | 1.025× | 1.025× | 1.025× |
| All Parquet | 111 | 4 | 107 | 4341.663 | 4433.248 | 161.548 | 1.038× | 1.041× | 1.086× | 1.189× |

### Parquet engine by family

| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 1 | 21 | 1506.967 | 1552.614 | 46.758 | 1.033× | 1.033× | 1.052× | 1.055× |
| Joins | 24 | 0 | 24 | 778.502 | 811.319 | 32.817 | 1.041× | 1.039× | 1.056× | 1.076× |
| Grouping | 25 | 0 | 25 | 720.451 | 750.159 | 29.707 | 1.043× | 1.042× | 1.065× | 1.100× |
| Top-K | 9 | 0 | 9 | 313.676 | 325.814 | 12.138 | 1.040× | 1.043× | 1.056× | 1.056× |
| Filters | 10 | 0 | 10 | 127.425 | 132.810 | 5.384 | 1.054× | 1.044× | 1.172× | 1.172× |
| Lookups | 9 | 0 | 9 | 77.309 | 81.309 | 4.000 | 1.072× | 1.064× | 1.150× | 1.150× |
| Distinct | 5 | 1 | 4 | 57.969 | 60.857 | 2.894 | 1.049× | 1.048× | 1.094× | 1.094× |
| Sets | 2 | 0 | 2 | 49.592 | 51.317 | 1.725 | 1.035× | 1.035× | 1.036× | 1.036× |
| Wide scans | 4 | 3 | 1 | 299.402 | 230.104 | 1.711 | 0.712× | 0.709× | 1.073× | 1.073× |
| Windows | 1 | 0 | 1 | 11.746 | 11.999 | 0.253 | 1.022× | 1.022× | 1.022× | 1.022× |
| All Parquet | 111 | 5 | 106 | 3943.040 | 4008.301 | 137.387 | 1.029× | 1.039× | 1.076× | 1.172× |

### Largest observed Parquet workflow increases

| Profile | MiB | Query | Extra ms | Engine change ms |
| --- | ---: | --- | ---: | ---: |
| clustered | 2048 | `point_lookup` | 8.202 | +0.200 |
| tpch | 2048 | `q01` | 6.444 | +3.171 |
| tpch | 2048 | `q21` | 4.069 | +3.991 |
| tpch | 2048 | `q18` | 4.046 | +3.942 |
| skew | 2048 | `point_lookup` | 3.816 | +0.599 |
| uniform | 2048 | `star_group` | 3.526 | +3.399 |
| tpch | 2048 | `q10` | 3.462 | +3.370 |
| tpch | 2048 | `q19` | 3.380 | +3.140 |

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
