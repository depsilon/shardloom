# Single-child Vortex pages and shared request ownership

[Timing breakdown](timings.md) · [All 111 calls](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md#comparing-a-change-to-one-reader)

**Drop G221.** All 111 direct Vortex results on
`072b949b50b13780202fd3095f33db7db83da0f8` agreed with [G220](../shared-static-page-filters/README.md),
including the independently checked truncating cast. One pass on the
same inputs raised SQL through Arrow from 7.326624 to 7.451744 s.
Engine execution rose from 6.805280 to 6.914927 s. Each clock improved
on 41 calls. The source changes, provider patch and packaging changes
were removed together. Keep G220 as the direct Vortex reference.

The trial forwarded a single whole child instead of queueing a sequence
of futures. A flat leaf consumed a single future and each segment request
borrowed the operation's reader, cancellation and credit through one
owner. Pending requests still registered synchronously. The test held
32 requests without starting a read or adding one reader reference per
request. Other fixtures covered an unpolled request, shared live reads,
an error in the pending mask and selection of one of three chunks.
These checks establish lifetime and work counts only. They do not show
fewer physical reads or a benefit from deferring the projection.

| Direct Vortex subset | G220 engine, ms | G221 engine, ms |
| --- | ---: | ---: |
| Four wide lookups | 221.215 | 222.859 |
| Four wide sums | 0.706 | 0.767 |
| Eight cases with 256 MiB | 435.909 | 437.750 |
| Joins | 1,513.180 | 1,533.690 |
| TPC-H | 2,627.474 | 2,719.303 |

The largest individual engine increases were 26.273 ms on Q09 and
12.367 ms on Q03. Filters improved by 7.874 ms. Subsets overlap.
The single pass cannot isolate the cost of each change. No other
reader or rival was measured.

Maximum native reserved bytes went from 205,831,738 to 205,798,866
on the 2 GiB requests and from 16,499,797 to 16,509,959 on the
256 MiB requests. These are live engine reservations. The 839 provider
tests and 2,042 native tests passed with six native tests ignored.
Workspace tests, Clippy, notice checks and installed-wheel controls
passed. The 48 independent weighted joins matched the parent on
answers, multiplicities, validated cells and aggregate rows.
