# Load report parsing and command arguments on demand

**Retain `1090e1058` over [`f32e37fc1`](../unique-positions/README.md).**
The 489 complete workflows took 24.082950 s, down from 24.410754 s.
Setup fell by 0.391021 s, with improvements on 485 requests. The same
native executable and extension took 0.056861 s longer in the engine.
Keep both measurements and the existing native reference.

## What a plain read needs

The [Python client](../../../../../python/src/shardloom/client.py)
can declare a scan and return typed rows without loading field decoders
for serialized reports. The [process reader](../../../../../python/src/shardloom/_client_process.py)
handles serialized output for one-shot commands, batches and the
resident worker. Readiness and source smoke test defaults live in
[one module](../../../../../python/src/shardloom/_client_defaults.py).
Requesting a constant leaves the workflow argument builder and write
options unloaded. Native and CLI callers share the same write options
when a request specifies more than one output.

The [import tests](../../../../../python/tests/test_public_exports.py)
check first access, legacy references, the native row path and each
transport. The scan and join declaration loaded 19 modules and
278,881 source bytes, down from 20 and 288,925. With context it
loaded 22 modules and 376,426 bytes, down from 23 and 386,470.
Both stages kept 18 dataclasses. The source census measures the
sizes of the modules, separate from bytecode and time. All 4,663
indexed entries kept their arguments and type hints.

## Measured workflows

Each column sums 159 requests in seconds. The previous Polars Parquet
observations have no comparable engine clock. File preparation is
separate. Direct and prepared Vortex read different files.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.671 | 2.669 | 2.697 | 2.700 | 2.698 | 2.699 | 2.678 |
| Engine execution | Unavailable | 3.962 | 3.680 | 10.262 | 4.904 | 29.029 | 5.173 | 5.160 |
| Other work inside `collect()` | Unavailable | 1.151 | 0.908 | 56.989 | 0.922 | 0.916 | 0.987 | 0.986 |
| **Public `collect()`** | **2.043** | **5.113** | **4.588** | **67.251** | **5.826** | **29.945** | **6.160** | **6.146** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.801** | **7.274** | **69.966** | **8.543** | **32.660** | **8.881** | **8.845** |

| Requests | Setup before (s) | Setup after (s) | Workflow before (s) | Workflow after (s) | Faster workflows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Matched 318 | 5.598877 | 5.339873 | 15.316003 | 15.075025 | 298 |
| Prepared 159 | 2.804118 | 2.678137 | 8.926071 | 8.845066 | 144 |
| Original 489 including 12 controls | 8.488534 | 8.097513 | 24.410754 | 24.082950 | 449 |
| Without first CLI launch, 488 | 8.472468 | 8.082033 | 24.365097 | 24.040425 | 448 |
| Four additional inputs, 636 | 11.248915 | 10.794424 | 120.236160 | 120.049253 | 542 |
| All 1,125 | 19.737449 | 18.891936 | 144.646914 | 144.132203 | 991 |

The decision includes all 489. The first CLI request spent 26.031 ms
outside the engine in public collection on the parent and 22.802 ms
on the candidate. The 459 DataFrame requests saved 0.371732 s in setup.
Their median fell from 17.968 to 17.173 ms and 458 improved. Complete
DataFrame workflows fell from 23.836511 to 23.526621 s. Public collection
rose from 15.865564 to 15.925468 s across the 489. Both engine groups
grew, by 0.016723 s matched and 0.040031 s prepared. CSV alone had a
higher workflow total, from 69.909749 to 69.965913 s.

## Controls and replay

[One pass](runs.json) executed each ShardLoom request once with two
workers and a 2 GiB grant. All 1,125 answers agreed, including 21
tolerance fields. All [80 additional files](candidate/sources.csv)
matched the immediate parent. Four direct Vortex files differ from
the historical writer. The comparison reused Polars and ran no fallback.

Formatting, Clippy, 3,442 workspace tests and 646 installed wheel tests
passed. The checks covered 343 declarations, 28 typed windows, 560
surface results, 18 installed declaration pairs and 14 matrices.
The receipts preserve reported skips from the source suites.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --report-owners --regressions
```

The [offline verifier](../verify_first_use.py) checks the records,
both binary identities and the table. Replaying individual answers
also requires the local packets.
