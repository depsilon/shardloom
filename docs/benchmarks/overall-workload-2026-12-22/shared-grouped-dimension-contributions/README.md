# Reduce repeated dimension products to local grouped contributions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 results agreed. The 111 Parquet SQL-through-Arrow
calls took 12.513 ms less than the retained parent. The two grouped
star joins used 151.278 ms less engine time across four inputs.
The gain on this subset exceeds the improvement in the decision cohort.
A single pass cannot establish the size of a repeatable gain.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.008104 | 3.991193 | 4.406987 | 4.394474 |
| Direct Vortex | 6.922997 | 6.842574 | 7.446908 | 7.368918 |
| ORC | 5.465513 | 5.390480 | 5.852330 | 5.782569 |
| Arrow IPC | 3.479303 | 3.473831 | 3.866994 | 3.882535 |

Revision `7c712661f389951e452ac394d614331b3dff437e` compared with
[Inherited match checks](../shared-inherited-match-checks/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every call](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

A sealed unique inner chain can make the group key and the weight
functions of one physical build row. The [shared match consumer](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_group_products.rs)
starts with ordinary pages. Once the current range has visited at least
twice the build extent and at least 512 matches, a worker can reserve
an optional table and a list of touched rows. It resolves each new
representative once through the exact group index. All groups keep
first-encounter order. Range sealing, merges and changes of binding
finish pending products before another consumer can see them.

A signed 32-bit weight and an operand of magnitude at most 2³² − 1
have a signed 64-bit product. Wider pairs use the original checked
operation at the input position. Only a successful page can add groups.
Each subtotal uses signed 128-bit arithmetic. COUNT(*) and non-NULL
counts remain separate. No additional scan establishes a bound.

- On a separate one-worker test, 16,382 matching rows required eight
  group resolutions and eight final contributions. Two wider pairs
  retained the original check. A 4,096-row key domain switched from
  ordinary pages to partial totals. The 16,384-row control never
  allocated the table. Tests cover reversed operands, NULLs, AVG,
  late overflow before output, cancellation and declined reservations.
- Against the retained wheel, 48 independent weighted cases varied
  input order, repetition, domain, partial matches, NULLs, outer joins,
  batch sizes and one or four workers. Answers, match counts, validated
  cells and aggregate row counts agreed. The largest native reservation
  was 16,939,481 bytes on both builds under a 64 MiB grant.
  The 192 chain cases and 48 grouped controls also agreed.
- Workspace format, Clippy and tests passed, as did the static checks,
  wheel and public interfaces. The feature-enabled native suite passed
  2,039 tests with six ignored. No CPU study or rival rerun.

The four-input engine total fell by 177.840 ms. Wider scans, lookups
and ranking rose. IPC engine time fell by 5.472 ms but its complete
workflow rose by 15.540 ms. These are observations on the same build.
They do not attribute unrelated changes to grouped multiplication.

## Selected controls and family totals

The first nine rows are overlapping controls. The family rows starting
with Joins partition the workload. All totals include the verified cast.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Date bounds and paired comparisons | 4 | 311.499 | 310.314 |
| Other selective joins | 16 | 1,721.657 | 1,712.256 |
| Selective key chain | 4 | 624.468 | 603.102 |
| Two grouped star joins | 8 | 636.208 | 484.930 |
| Two fanout joins | 8 | 501.418 | 502.037 |
| Other grouped dimension joins | 8 | 384.824 | 392.657 |
| Mixed range and membership joins | 4 | 441.910 | 440.206 |
| Paired text alternatives | 4 | 363.471 | 362.769 |
| Wide integer Top-K | 12 | 921.743 | 934.812 |
| Joins | 96 | 4,136.897 | 3,989.951 |
| TPC-H | 88 | 7,446.790 | 7,405.934 |
| Grouping | 100 | 3,611.786 | 3,591.848 |
| Top-K | 36 | 2,001.592 | 2,009.437 |
| Lookups | 36 | 1,091.395 | 1,104.684 |
| Wide scans | 16 | 431.092 | 442.019 |
| Filters | 40 | 639.346 | 640.991 |
| Distinct | 20 | 246.769 | 245.919 |
| Sets | 8 | 186.253 | 184.597 |
| Windows | 4 | 83.997 | 82.698 |
| All queries | 444 | 19,875.918 | 19,698.078 |
