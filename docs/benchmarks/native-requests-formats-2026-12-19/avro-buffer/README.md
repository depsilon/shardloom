# Borrowing compressed Avro blocks

Keep the change for Avro. The 159 requests used 0.355485 fewer engine
seconds in aggregate (1.21%). The number of data reads fell by 74.9%.
The timing difference covers both the larger read buffer and the block
loan. It cannot separate their effects or establish a repeatable speedup.

## Same work, fewer reads

The [reader design](../../../architecture/request-costs-2026-12-17.md#borrowing-complete-avro-blocks)
retains the single admitted file cursor and the same decode and execution
providers. A full compressed scan with enough headroom can borrow payloads
until marker validation and decompression finish. Fragments stay owned.
A prefix, missing header or lower available memory restricts the buffer.

| Recorded work | Parent | Candidate |
| --- | ---: | ---: |
| Data read requests | 127,253 | 32,002 |
| Bytes read for data | 16,655,292,348 | 16,655,292,348 |
| Decoded rows | 115,007,550 | 115,007,550 |
| Input batches | 154,301 | 154,301 |
| Discovery bytes | 0 | 0 |
| Largest reported reservation in bytes | 282,620,697 | 282,906,107 |

All requests except 238 used fewer data reads. The extra input buffer
is charged. The largest reservation grew by 285,410 bytes. This change
still reads the full Avro blocks and leaves decoding as a cost.

## Decision

Seconds summed over one execution per request, with lower counts comparing
each slot with the same slot in its parent. Only engine time decides the
Avro trial. Delivery, setup and time within public collection stay distinct.

| Clock | Control | Candidate | Lower on |
| --- | ---: | ---: | ---: |
| Setup and declaration | 4.409957 | 4.415133 | 67 |
| Engine execution | 29.336804 | 28.981320 | 143 |
| Other work inside `collect()` | 1.001140 | 0.997304 | 64 |
| Public `collect()` | 30.337944 | 29.978624 | 133 |
| Result delivery | 0.020408 | 0.020296 | 76 |
| Complete workflow | 34.768309 | 34.414052 | 128 |

Sixteen observations used more engine time. The largest increases were
slot 466, the grouped anti join (+0.155 ms), and slot 719, top K (+0.135 ms).
Keep both runs and the earlier [cross-format reference](../first-use/README.md)
separate. There was no new Polars run.

## Reproduction and limits

Use the [format protocol](../README.md) with only Avro selected at parent
`e2be25c54` and candidate `44e254b34`. Remove stale build outputs for
the patched provider and its native consumers before building each revision.
A stale provider failed two local fixture checks before measurement. The
rebuilt fixture suite passed. The two [control](control/run.json) and
[candidate](candidate/run.json) manifests bind independent native builds,
source writers and the input, control, seal and finish receipts.

Each pass used 20 independently regenerated files matching the frozen
Avro inputs byte for byte (924,972,151 bytes), 53 controls, two workers,
a 2 GiB limit and the 120-second request deadline. Run sequentially without
competing work. Replay the saved packets without executing the queries.
The full check compared the declared jobs, typed answers and native execution
evidence, using the original tolerance for three statistical fields.
[The paired receipt](verified.json) records digests from that check.

From the repository root, check the committed files, recompute the decision
and list individual engine, collection and workflow regressions with

```sh
python -IB docs/benchmarks/native-requests-formats-2026-12-19/avro-buffer/verify_buffer.py --regressions
```

This offline check validates compact evidence. It does not recreate raw
packet contents, the native binaries or the original measurements.
