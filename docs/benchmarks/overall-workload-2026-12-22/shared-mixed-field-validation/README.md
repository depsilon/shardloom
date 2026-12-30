# Shared validation and late payloads

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 56.535 ms against G223. Engine time across four inputs
rose by 87.927 ms. G223 remains the four-input reference. The run used one
observation per request and does not establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.994222 | 4.341663 | 4.398198 |
| Direct Vortex | 6.920638 | 6.914540 | 7.437812 | 7.436068 |
| ORC | 5.356318 | 5.376666 | 5.742514 | 5.777755 |
| Arrow IPC | 3.400636 | 3.423131 | 3.787801 | 3.836600 |

Revision `a495466558ca2b1626aad11965c57fcf9142c712` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The existing early Parquet filter could defer an infallible payload but
declined the entire split when another projected value needed validation.
The candidate brings matching Decimal128 or strict floating columns into
the initial read in physical order. Those fields do not contribute to the
mask. Each physical batch passes native intake before selection. A later
invalid batch allows delivery of an earlier valid prefix and then raises
its error. An earlier consumer failure still wins. Original positions,
file generation, cancellation and source ownership remain with the
existing staged reader.

The split must leave a useful payload. For narrow projections a point
predicate, positive membership test or selective sealed probe can justify
the work. None authorizes dropping rows. Admission prices decoder
workspace, compressed data, retained keys with checked fields and the
delivery batch against the remaining grant. Unknown cost, tight credit,
unsupported field metadata and unsupported types retain ordinary
decoding. Actual allocations still have to obtain their leases.

### Separate reader controls

On reduced independent Parquet tables, all 22 TPC-H results matched on
the reference and each of two diagnostic builds. Seven scans in six
requests had both checked fields and a possible late payload. The first
attempt took all seven. Matching only the cost conditions above left
four scans in three requests. No scored request ran on the broader rule.

| Control | Key and validation rows | Rows decoded for late payload | Change in compressed bytes |
| --- | ---: | ---: | ---: |
| Q10, two scans | 5,005,560 | 1,237,055 | 0 |
| Q18 | 1,220,000 | 48 | 0 |
| Q20 | 4,881,060 | 739,124 | 0 |
| Total | 11,106,620 | 1,976,227 | 0 |

A row above counts once per staged scan regardless of projection width.
Selection reduces payload decoding within a group. It saves compressed
payload reads only when the whole group can be omitted. Q01, Q03 and
Q15 retained ordinary reads after the cost check. Q07, Q08, Q09, Q14
and Q19 had no late field to separate on these controls. The diagnostic
counters do not establish the path or a time saving on the frozen inputs.

Both installed builds answered 256 generated requests against an
independent reference. Eight populations included shuffled, nullable,
sparse, skewed, small and wide groups. Four selections ranged from none
to full. Each ran on four inputs at one and four workers with a 24 MiB
constrained case and 128 MiB otherwise. Native tests covered invalid
decimals and strict floats, physical first errors, a valid prefix before
a later error, cancellation, complete rejection and low credit. The
public check compared five entry points at different filter boundaries.

On the wide four-worker Parquet control, the narrow match decoded late
columns for 650 of 49,581 initial rows. The dense match decoded all
49,581. Both requested the same number of compressed bytes as their
respective references. Retaining checked fields before decoding the
other columns can increase the peak when few rows are excluded.

Peak native reservations fell in 44 requests, rose in 72 and matched in
140. The largest decrease was 6,480,822 bytes on `wide-parquet-4-few`.
The largest increase was 2,675,046 bytes on `wide-parquet-4-full`.
The observed maximum stayed at 39,122,931 bytes.

The three Parquet statements identified on separate fixtures used
16.905 ms more engine time. Q10 alone used 15.628 ms more. The other
108 gained no net time either, with a combined increase of 34.277 ms.
The largest individual saving was Q14 at 6.087 ms. The other inputs
never enter the changed decoder. Differences there provide evidence of
variation in complete calls. No single observation isolates the cause
of a timing change. The trial commit preserves the proposed code and
controls. The implementation was removed from the retained source.

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Mixed projection controls | 24 | 2,553.041 | 2,564.464 |
| Mixed narrow projections | 12 | 1,449.928 | 1,450.583 |
| Probe filtered orders | 4 | 458.595 | 456.435 |
| Mixed customer and item reads | 4 | 432.434 | 448.115 |
| Two integer payloads | 4 | 212.083 | 209.331 |
| No late fields | 20 | 2,103.160 | 2,105.471 |
| Wide integer Top-K | 12 | 918.025 | 914.538 |
| Joins | 96 | 3,970.637 | 3,977.883 |
| TPC-H | 88 | 7,420.179 | 7,460.283 |
| Grouping | 100 | 3,576.784 | 3,608.520 |
| Top-K | 36 | 1,995.550 | 1,994.290 |
| Lookups | 36 | 1,081.154 | 1,076.473 |
| Filters | 40 | 632.015 | 636.853 |
| Distinct | 20 | 245.647 | 248.064 |
| Sets | 8 | 184.040 | 183.919 |
| Windows | 4 | 82.367 | 82.028 |
| All queries | 444 | 19,620.632 | 19,708.559 |
