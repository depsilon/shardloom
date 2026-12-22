# How the large profiles affect a decision

On December 22 the maintainer retained the [dictionary change](dictionary-consumption/README.md)
and asked to count both 1M and 5M results. Its original 489 comparison
remains a loss. The [combined filter and ordering build](scale-intervals-and-ordering/README.md)
starts from that exact runtime. It passed all three comparisons.

## Decision for new native trials in this series

Use equal weight per workload as the working assumption. No workload
mix was supplied. For each workload, divide the candidate total by
the immediate retained parent's total for that **same clock**.

- The 489 total counts setup, public collection and result delivery
  once per request, including the twelve interface controls.
- Use the sum of the 13 SQL-through-Arrow observations for 1M.
- Use the separate sum of the 13 SQL-through-Arrow observations for 5M.

Take the geometric mean of these three ratios. A value below one
qualifies after all answer, resource, ownership and native execution
checks pass. Compare the exact product to one before rounding. A tie
keeps the parent. Report each component and the equivalent calculation
with engine clocks separately. Engine execution already occurs within
each workflow. Neither the engine ratios nor the combined 26 total
count a second time. Keep ORC and direct Vortex as separate checks.
Do not compare elapsed time from different clocks or use rival timings
to select the ShardLoom parent.

This gives each workload a vote independent of its units or length.
The scale cases favor large Parquet inputs. The 489 emphasize fresh
calls across formats. Neither represents a known production mix.
The same fixed 10K window appears in each scale profile, so its two
observations provide controls and cannot establish window scaling.
Only a complete paired record can advance the parent. One observation
per case cannot show repeatability. Report increases even on a win.

## Decisions against the immediate retained build

Keep the combined interval and ordering change. The 5M prefix
filter alone went from 106.616 to 17.343 ms of engine time. Its
83.73% reduction applies to one query. The 5M column below covers
all 13 queries including those that got slower. The rightmost
column includes the other two workloads as well. [See each query
and its parent](scale-intervals-and-ordering/README.md#results-by-query).

Keep [held join input reuse](held-probe-pages/README.md) on that
parent. The 25 eligible joins per input improved 1.58% on prepared
Vortex and 2.52% on direct Vortex. The large Parquet queries are
controls for this change.

Keep [mixed text and integer grouping](mixed-group-intake/README.md)
as a targeted exception after reviewing the eight mixed cases. Their
combined engine time fell 44.56%. All three workflow totals rose and
the exact product failed the decision test. The separate large suites
have integer pairs and single text keys. Use the retained build as
the next parent, with the same test and no new tolerance.

Drop [the ordered text candidate](ordered-dictionary-payload/README.md).
It reduced reader copies and Top 100 engine time at both sizes.
The 489 workflows and the 5M SQL total increased. Mixed grouping
remains the parent for the [Vortex work](scale-review/vortex-demand.md).

| Workflow change | Parent | 489 | 1M | 5M | Equal weight |
| --- | --- | ---: | ---: | ---: | ---: |
| [scale-intervals-and-ordering](scale-intervals-and-ordering/README.md) | dictionary-consumption | -0.05% | -15.98% | -27.69% | -15.32% |
| [held-probe-pages](held-probe-pages/README.md) | scale-intervals-and-ordering | -1.31% | -1.67% | -1.68% | -1.55% |
| [mixed-group-intake](mixed-group-intake/README.md) | held-probe-pages | +0.14% | +0.45% | +0.60% | +0.40% |
| [ordered-dictionary-payload](ordered-dictionary-payload/README.md) | mixed-group-intake | +0.20% | -3.15% | +6.46% | +1.09% |

| Engine change | Parent | 489 | 1M | 5M | Equal weight |
| --- | --- | ---: | ---: | ---: | ---: |
| [scale-intervals-and-ordering](scale-intervals-and-ordering/README.md) | dictionary-consumption | -0.23% | -18.02% | -28.47% | -16.36% |
| [held-probe-pages](held-probe-pages/README.md) | scale-intervals-and-ordering | -0.93% | -1.81% | -1.67% | -1.47% |
| [mixed-group-intake](mixed-group-intake/README.md) | held-probe-pages | -1.27% | +0.17% | +0.58% | -0.18% |
| [ordered-dictionary-payload](ordered-dictionary-payload/README.md) | mixed-group-intake | +0.18% | -3.51% | +6.55% | +0.99% |

## Reassessment of the five trials from the ranked count parent

Negative changes are improvements. The last column gives the geometric
mean change. These comparisons share a parent and cannot be added.
They leave the original observations and flags intact.

| Workflow change | Parent | 489 | 1M | 5M | Equal weight |
| --- | --- | ---: | ---: | ---: | ---: |
| [window-partition-histogram](window-partition-histogram/README.md) | ranked-key-sweep | +0.02% | +2.23% | +12.96% | +4.92% |
| [borrowed-text-predicate](borrowed-text-predicate/README.md) | ranked-key-sweep | +3.22% | -5.39% | -12.29% | -5.03% |
| [exact-source-intervals](exact-source-intervals/README.md) | ranked-key-sweep | +0.44% | -9.38% | -14.93% | -8.17% |
| [ordered-page-cutoff](ordered-page-cutoff/README.md) | ranked-key-sweep | +0.31% | -4.27% | -4.99% | -3.01% |
| [dictionary-consumption](dictionary-consumption/README.md) | ranked-key-sweep | +0.67% | -6.26% | -9.79% | -5.22% |

| Engine change | Parent | 489 | 1M | 5M | Equal weight |
| --- | --- | ---: | ---: | ---: | ---: |
| [window-partition-histogram](window-partition-histogram/README.md) | ranked-key-sweep | -1.02% | +2.24% | +13.16% | +4.62% |
| [borrowed-text-predicate](borrowed-text-predicate/README.md) | ranked-key-sweep | +2.48% | -7.18% | -12.80% | -6.04% |
| [exact-source-intervals](exact-source-intervals/README.md) | ranked-key-sweep | +0.12% | -10.46% | -15.30% | -8.77% |
| [ordered-page-cutoff](ordered-page-cutoff/README.md) | ranked-key-sweep | -0.25% | -5.04% | -5.15% | -3.51% |
| [dictionary-consumption](dictionary-consumption/README.md) | ranked-key-sweep | +0.40% | -7.29% | -10.05% | -5.75% |

The maintainer retained dictionary consumption and subsequently
retained exact intervals at `e0eab4b06` by explicit exception. The new trial above
combined exact intervals and page rejection on that parent.
The borrowed text work overlaps the interval change and regressed the
489 workflows more. Leave it out. The window histogram lost at both
sizes and remains out. Further work on windows needs a different
mechanism and a test with growing partitions.

From this directory run `python3.13 -IB workloads.py`. The [verifier](workloads.py)
prints per-query comparisons before the broader totals. It uses
each study's source identities, exact parent, checked clocks,
13 requests per size, retained rival controls and 833 native results.
It reads only saved evidence. The underlying [run protocol](README.md)
and original per-study tables remain available.
