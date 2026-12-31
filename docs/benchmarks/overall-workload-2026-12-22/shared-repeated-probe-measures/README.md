# Use checked probe selections for repeated join measures

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers matched. The two fanout joins across
four inputs used 254.559 ms less engine time, and the four engine
totals fell by 261.729 ms in aggregate. The 111 Parquet workflows
rose by 31.427 ms, so the parent remains the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.082498 | 4.116278 | 4.485699 | 4.517125 |
| Direct Vortex | 6.992678 | 6.821087 | 7.511340 | 7.341822 |
| ORC | 5.553704 | 5.516996 | 5.943718 | 5.907046 |
| Arrow IPC | 3.564545 | 3.477336 | 3.957521 | 3.865400 |

Revision `22e5c572b6df5d425e2e8a6a990865e13401a6b0` compared with
[Branch domains before joins](../shared-branch-join-domains/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The scalar join reducer can reuse a sealed bucket only when it can
read both operands in their checked row spaces. After a membership
filter, a selected probe could lose that proof. The trial reused
the existing checked integer owner for dictionary selections and
signed ZigZag storage over unsigned integers of the same width.
It charged the positions before reading codes, kept the original
value owner, and bound only complete in-range selections. Insufficient
headroom, missing codes or uncertain storage kept the original
selected evaluator. Each repeated bucket still had to satisfy the
sealed join and measure checks.

- An independent skewed fixture used 66,691 probes with misses,
  97 keys and five weights per key. All four readers gave 285,815
  matches and the exact weighted sum. On the parent the factored
  reducer consumed 200,425 contributions on Parquet and none on the
  other inputs. The candidate regression test required over 75% on
  each input. A compressed dimension can still need an ordinary
  first frame to establish its complete value domain.
- The parent and trial agreed on 240 independent joins with one and
  four workers under 64 MiB. The answer digests, match counts, validated
  cells and aggregate rows agreed. Both builds peaked at 7,022,829
  bytes of native reservations on those controls.
- All 43 checks passed, including workspace formatting, Clippy and
  tests, 1,981 native tests (six ignored), 66 CLI checks, 50 installed
  package and surface checks, and 25 additional join checks. No
  external execution was attempted.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Two fanout joins | 8 | 502.081 | 247.522 |
| Two grouped star joins | 8 | 771.557 | 777.896 |
| Other grouped dimension joins | 8 | 399.648 | 400.138 |
| Mixed range and membership joins | 4 | 446.195 | 445.102 |
| Other multi-input reductions | 32 | 3,576.114 | 3,563.208 |
| Paired text alternatives | 4 | 366.118 | 364.114 |
| Chained date and decimal grouping | 4 | 448.385 | 435.799 |
| Other grouped join chains | 12 | 1,534.949 | 1,539.948 |
| Wide integer Top-K | 12 | 924.483 | 930.172 |
| Joins | 96 | 4,295.717 | 4,031.574 |
| TPC-H | 88 | 7,624.380 | 7,605.174 |
| Grouping | 100 | 3,592.905 | 3,601.690 |
| Top-K | 36 | 2,000.765 | 2,007.032 |
| Lookups | 36 | 1,098.144 | 1,090.669 |
| Wide scans | 16 | 429.433 | 441.771 |
| Filters | 40 | 636.756 | 639.099 |
| Distinct | 20 | 245.790 | 245.869 |
| Sets | 8 | 186.920 | 186.003 |
| Windows | 4 | 82.614 | 82.815 |
| All queries | 444 | 20,193.425 | 19,931.696 |

Subsets overlap. For the skewed fanout, engine time fell from 165.9 to
55.3 ms on direct Vortex, 115.3 to 43.8 ms on ORC and 106.4 to 33.4 ms
on IPC. Parquet moved from 32.7 to 33.0 ms. Its two fanout calls
together accounted for only 0.879 ms of the 33.780 ms increase in
its engine total. One pass does not establish the cause of unrelated
differences. The decision preserves the original Parquet gate.
