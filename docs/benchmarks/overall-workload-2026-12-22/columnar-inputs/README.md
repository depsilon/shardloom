# Four inputs on the same installed engine

[Timings and coverage](timings.md) · [Every case](cases.csv) ·
[Build identities](environment.json) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**ORC verified 111 of 111 answers. Arrow IPC verified 108 of 111.**
The three IPC timeouts remain in the case ledger. IPC has no complete
timing on this build. Its failed cases are TPC-H 2, 8 and 9. Each contains
a product with equality conditions linking nonadjacent sources. The same
three failed on reduced IPC fixtures. The earlier native planner required
known row counts even to nest order-preserving keyed pairs.

| Input | Files | Stored bytes | Verified calls | Engine, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 17 | 754,477,024 | 111 | 18.609081 | 18.993151 |
| Direct Vortex | 17 | 809,907,860 | 111 | 28.096523 | 28.597067 |
| ORC | 17 | 700,708,223 | 111 | 24.807759 | 25.190817 |
| Arrow IPC | 17 | 4,031,700,658 | 108 | Incomplete | Incomplete |

## Controls

- Reuse the [retained build](../held-owners/README.md) and its Parquet
  and direct Vortex records. The new ORC and IPC runs use the identical
  installed wheel, CLI, native module and Python package. Replaying
  the earlier pair under the expanded harness gives the same case rows
  and environment data. The table does not combine different builds.
- Generate only the additional file representations from the 17 frozen
  Parquet sources. Check schemas and all 28,299,564 rows per format
  through the native reader against the original values. Keep creation
  and independent readback outside timing. The ORC writer uses Zstandard
  and an 8 MiB stripe target. IPC is uncompressed with batches of at most
  65,536 rows. These are sizes of specific encodings of this data.
- Keep six sessions, four workers, per-case memory limits, five seconds
  per query and one call per statement per input. Successful compatibility
  reads must identify their actual format and report no prepared input
  bytes written. Verify the truncating cast independently. The competitor
  comparison uses 109 common answers and reuses all three local controls.
  Only the complete Parquet workflow determines the performance decision.
