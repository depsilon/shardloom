# Share sealed join preparation and selective dimension matches

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers passed. The 111 Parquet SQL-through-Arrow
calls took 52.811 ms less than G219. Engine time improved on Parquet,
ORC and IPC. Direct Vortex regressed against both G219 and the
[retained reader G220](../shared-static-page-filters/README.md).
This is one observation per statement, without an estimate of noise.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.991193 | 3.943040 | 4.394474 | 4.341663 |
| Direct Vortex | 6.842574 | 6.920638 | 7.368918 | 7.437812 |
| ORC | 5.390480 | 5.356318 | 5.782569 | 5.742514 |
| Arrow IPC | 3.473831 | 3.400636 | 3.882535 | 3.787801 |

Revision `29016946ee87f49f309f54d2336bdc3feceb126d` compared with
[Grouped dimension contributions](../shared-grouped-dimension-contributions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every call](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

[One preparation step](../../../../shardloom-vortex/src/local_primitive_relational_join_stage.rs)
binds, populates and seals the build for row and position consumers.
A proven earlier key can restrict a grouped input or a checked build.
A projected domain can restrict retention after source validation.
Both equalities still run. The early stage can give its key summary
to the same bound fact. A different projection binds its own names.
Rows retain the original capture and paired witness rules. Deferred
conditional counts resolve before sealing. An aggregate that cannot
borrow positions still consumes the sealed joins without a second build.

The [later dimension](../../../../shardloom-vortex/src/local_primitive_relational_join_dimension.rs)
can resolve signed keys only against a sealed, unrestricted, unique
inner integer directory. The same validated owner and parent positions
must still be live. An unproved lookup publishes nothing. NULL and an
absent key both reject a row under this equality. A selective map stores
one reserved marker only when it cannot collide with a physical row.
The complete map keeps its four-byte positions with no per-hit marker
test. A page allocates a parent selection only on the first miss, with
at most one machine word per parent. Denied optional credit leaves the
ordinary probe in charge before any output.

- The independent projected-key fixture retained 130 of 32,768 later
  build rows for scalar and grouped results at one and four workers.
  The earlier dimension retained another 130. An outlying value restored
  all 32,768. A separate two-key fixture retained three of seven and
  checked both equalities. A late non-finite field raised the same
  error for ordinary and aggregate consumers.
- The repeated-coordinate fixture reached 16,384 parent positions.
  At one worker the first 512 followed the ordinary probe. The map
  served 5,760 hits and 10,112 misses, including a rejected range.
  Replacing a missing key by NULL gave the same result. An unused gap
  preserved complete pages. Duplicate and left joins declined the map.
  Tight credit, cancellation, retry, output order and refunds were checked.
- The 192 chain, 48 grouped and 48 weighted controls agreed on answers,
  matches, validations and aggregate rows. Largest native reservations
  in the three sets were unchanged at 9,764,153, 21,667,041 and
  16,939,481 bytes. Formatting, workspace Clippy, 3,453 workspace
  tests, static checks, 50 installed checks and 2,047 feature-enabled
  native tests passed. Six native tests were ignored by the suite.

The table compares complete runs. G220 changed the Vortex reader alone
and is present in the source parent `acccd6245`. The [G220 reader](../shared-static-page-filters/README.md)
took 6.805280 s in the engine and 7.326624 s from SQL through Arrow.
G223 added 115.358 ms and 111.188 ms respectively against those
observations. Vortex TPC-H contributed 85.505 ms of the engine increase,
including 26.160 ms on Q03 and 17.888 ms on Q19. This comparison uses
saved receipts. It did not generate another timing pass.

Compared with G219, the four-input engine total fell by 77.446 ms.
Joins saved 19.314 ms, but TPC-H rose by 14.245 ms. The projected
decimal path can use a different consumer. The controlled reductions
above establish mechanism reach on those fixtures only. No CPU study,
new competitor measurement or general speed claim.

## Selected controls and family totals

The first nine rows are overlapping controls. The family rows starting
with Joins partition the workload. All totals include the verified cast.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Date bounds and paired comparisons | 4 | 310.314 | 311.660 |
| Other selective joins | 16 | 1,712.256 | 1,732.387 |
| Selective key chain | 4 | 603.102 | 612.040 |
| Two grouped star joins | 8 | 484.930 | 469.909 |
| Two fanout joins | 8 | 502.037 | 513.420 |
| Other grouped dimension joins | 8 | 392.657 | 382.824 |
| Mixed range and membership joins | 4 | 440.206 | 453.862 |
| Paired text alternatives | 4 | 362.769 | 359.495 |
| Wide integer Top-K | 12 | 934.812 | 918.025 |
| Joins | 96 | 3,989.951 | 3,970.637 |
| TPC-H | 88 | 7,405.934 | 7,420.179 |
| Grouping | 100 | 3,591.848 | 3,576.784 |
| Top-K | 36 | 2,009.437 | 1,995.550 |
| Lookups | 36 | 1,104.684 | 1,081.154 |
| Wide scans | 16 | 442.019 | 432.260 |
| Filters | 40 | 640.991 | 632.015 |
| Distinct | 20 | 245.919 | 245.647 |
| Sets | 8 | 184.597 | 184.040 |
| Windows | 4 | 82.698 | 82.367 |
| All queries | 444 | 19,698.078 | 19,620.632 |
