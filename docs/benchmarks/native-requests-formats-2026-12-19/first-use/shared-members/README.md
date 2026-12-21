# Share deferred member declarations across the Python adapters

**Retain `62760f2e1` over [`346ba30cc`](../nullable-matches/README.md).**
The 489 original workflows fell from 24.810008 to 24.481609 s. Setup
improved on 478 requests. Both native files were byte-identical and
engine time rose from 12.688864 to 12.762638 s. Preserve that native
reference independently. The earlier [fragment](../fragment-facts/README.md)
and [count](../aligned-counts/README.md) trials did not enter this build.

## Why setup moved

The [existing Python descriptor](../../../../../python/src/shardloom/_exports.py)
now takes a tuple of names per implementation class and descriptor type.
This keeps 381 declarations across 20 implementation classes in the
same class namespaces. Each name still has its own descriptor, resolves
its implementation on first access and retains its original method or
property behavior. The runtime adds no registry lookup on each query.

The [declaration checks](../verify_declarations.py) load the same 20 modules
and define the same 18 dataclasses on the scan and join example. The Python
source they load fell from 308,976 to 288,925 bytes. Adding context uses
23 modules and 386,470 bytes, down from 406,591. The census measures source bytes.
Installed bytecode costs require a separate measurement. Each of 4,663 API entries
kept its arguments and type hints.

On the 459 DataFrame calls, 453 setups improved. The median fell from
18.926 to 18.114 ms. Their summed setup fell from 8.731446 to 8.320018 s.
The complete workflows fell from 24.227932 to 23.905720 s despite a
0.088748 s increase in public collection. The 30 other workflows together
saved 0.006186 s.

## Results

Each column sums 159 requests in seconds. Only ShardLoom executed.
The Polars Parquet observations were reused and expose no separate
engine clock. Direct and prepared Vortex use different input files.
File preparation is separate.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.820 | 2.819 | 2.813 | 2.810 | 2.812 | 2.809 | 2.809 |
| Engine execution | Unavailable | 3.982 | 3.701 | 10.323 | 4.925 | 28.978 | 5.076 | 5.062 |
| Other work inside `collect()` | Unavailable | 1.160 | 0.919 | 56.692 | 0.934 | 0.927 | 0.998 | 0.989 |
| **Public `collect()`** | **2.043** | **5.143** | **4.620** | **67.015** | **5.858** | **29.905** | **6.074** | **6.051** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.018 | 0.022 | 0.021 |
| **Complete workflow** | **9.126** | **7.979** | **7.455** | **69.846** | **8.686** | **32.735** | **8.905** | **8.881** |

| Set | Setup before (s) | Setup after (s) | Workflow before (s) | Workflow after (s) | Faster workflows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Matched 318 | 5.909977 | 5.638165 | 15.667575 | 15.434466 | 293 |
| Prepared 159 | 2.951368 | 2.808650 | 8.972138 | 8.881352 | 142 |
| Original 489 including 12 controls | 8.950519 | 8.532352 | 24.810008 | 24.481609 | 445 |
| Excluding the first CLI launch, 488 | 8.933580 | 8.516201 | 24.765810 | 24.438999 | 444 |
| Four additional formats, 636 | 11.835098 | 11.244905 | 120.719473 | 120.171534 | 527 |
| All 1,125 | 20.785617 | 19.777257 | 145.529480 | 144.653144 | 972 |

The decision counts all 489, including the first CLI call. The other sets
show where the difference came from. Engine time increased in both the
matched and prepared groups. Public collection on the 489 increased from
15.801721 to 15.891007 s. CSV was the one input with a higher complete
workflow total, from 69.827266 to 69.846286 s.

## Controls and replay

All 1,125 requests completed once with two workers and a 2 GiB grant.
The [receipts](runs.json) bind the same native CLI and Python library,
the installed package inventory and matching answers, including the
21 tolerance fields. The [source inventory](candidate/sources.csv)
matches all 80 additional files from the paired parent. Four direct
Vortex files differ from the historical writer. No fallback ran.

Formatting, Clippy, 3,442 workspace tests and 646 installed wheel tests
passed. The source suites report their skips separately. The comparison
checked 343 declarations, 28 typed windows, 560 surface results, 18
installed wheel pairs and 14 matrix checks. The release transcript was
generated before repeating a blocked surface check. The first benchmark
preflight refused an active compiler. No request started until the
isolated check passed.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --shared-members --regressions
```

The [offline verifier](../verify_first_use.py) checks the table, both
earlier decisions and their parent identities when replayed with the
corresponding flags. Full answer replay also needs the local packets.
