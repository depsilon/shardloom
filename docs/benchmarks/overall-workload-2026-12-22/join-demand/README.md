# Ordered joins and bounded build state

[Timing by stage and family](timings.md) · [All queries](cases.csv) ·
[Receipts and decision](environment.json) · [Earlier 110-answer control](../relational/README.md)

Revision `78aac345c1592f86bf0969d85ef1e2b21f71b4f9` returned **111 of 111**
calls. All 22 TPC-H answers matched. This was one isolated Parquet pass using
the same source bytes, statements, grants, deadlines and three saved rival
observations. Neither early termination nor a different cast convention
counts as a timing gain.

| ShardLoom cases | Control SQL through Arrow, s | Current SQL through Arrow, s | Current engine, s |
| --- | ---: | ---: | ---: |
| Original 89 | 9.008863 | 8.855064 | 8.538288 |
| All 110 comparable answers | 30.383498 | 30.530280 | 30.136885 |
| All 109 four-way answers | 27.916285 | 28.268422 | 27.926725 |
| All 22 TPC-H queries | 21.646500 | 22.002785 | 21.925078 |

**Drop as a performance trial.** The original 89 improved by 153,798,622 ns
but the 110 increased by 146,782,710 ns (0.48%). Keep both prior controls.
This pass includes required corrections to group encounter order and
floating-point input order. The memory fix also lets the ordered execution
finish under the original guard. It does not establish a speedup.

The 110 took 30.727727 s with six session setups. All 111 calls, including
`monthly_like`, totaled 30.563869 s before setup. The independent integer
cast check verified all 13 buckets. The four-way comparison also excludes
Q01 because the saved DataFusion answer is outside tolerance.

Q13 fell from 2.978 to 0.454 s, Q17 from 3.062 to 1.215 s and Q21 from
3.826 to 3.268 s. Q10 rose from 0.439 to 3.178 s, Q05 from 0.415 to
1.635 s and Q03 from 0.314 to 1.154 s. These are individual observations
on two builds that differ in more than one respect.

## Incomplete predecessor

Revision `27416e0cf09aa127ce60a33be1fe47ce217936d6` stopped during Q21
when resident memory crossed 2,684,354,560 bytes. The 109 returned records
included 108 matches and the cast case. Q21 and Q22 have no observations.
The original records remain separate and carry **no score**. No records
were filled in or combined with the completed pass.

| Preserved worker artifact | SHA-256 |
| --- | --- |
| admission.json | `8c8250d28627937fc32c5764f4d0a3f1848635db1bc426eb43d69b442ae46cb0` |
| records.jsonl | `aa9afda52c8a3fd2438aa9730a3ba3047d70944252e6eba9b571aaf4a8d15e92` |

On the completed pass the highest process sample was 1,821 MiB. The peak
reported native reservation was 1,015,605,213 bytes. These measures have
different scopes. The process guard and the 2 GiB engine grant were unchanged.
