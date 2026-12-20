# Vortex offset widths at both writer entry points

Keep the shared writer change for newly generated Vortex inputs. The
[affected inputs](../../../skills/benchmarking.md) were declared as the
159 direct and 159 prepared requests. Adding their engine seconds gives
11.374773 before and 10.820952 after, a reduction of 0.553822 s (4.87%).
Only this scoped decision combines the two origins. The original matched
Parquet and IPC comparison, its prepared companion and Polars stay fixed.

## What changed

The [native writer](../../../architecture/request-costs-2026-12-17.md#narrowing-nested-vortex-offsets)
checks a resident list or text offset buffer against the complete backing
extent. It can replace just the offsets when the new buffer and owner state
fit. Existing files, the typed payloads, parent masks and the query executor
stay on their existing paths. The [writer tests](../../../../shardloom-vortex/src/vortex_ingest_nested_offsets_tests.rs)
cover pressure, release and tails. The [native fixture](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_nested_layout_tests.rs)
reopens actual generated files from both writer paths.

| Input group | Files | Original bytes | New bytes | Change |
| --- | ---: | ---: | ---: | ---: |
| Direct from Arrow IPC | 20 | 778,184,112 | 704,878,120 | −9.42% |
| Prepared from Parquet | 20 | 756,936,729 | 732,517,337 | −3.23% |

In both groups the four fact files shrank and the other 16 retained their
sizes. Each group covers 8,005,012 rows. File size alone cannot establish
which ranges a reader opened or how much work an operator avoided.

The [physical inventory](layouts.csv) found 748 chunks for each field
across the four fact files per origin. Both the list offsets and nested
label offsets changed from unsigned 64-bit on direct files and signed
32-bit on prepared files to unsigned 16-bit. The scale top-K projection
references 117,438,844 segment bytes on each new layout, down from
147,481,524 direct and 127,439,948 prepared. Segment counts held steady.
Those references include the list but omit the nested text.

## Query observations

Each column sums seconds over one observation per request. Setup, collection
and delivery make up the complete workflow. Preparation is separate.

| Clock | Direct before | Direct after | Prepared before | Prepared after |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 4.439404 | 4.413055 | 4.378143 | 4.405004 |
| Engine execution | 5.970798 | 5.397308 | 5.403975 | 5.423644 |
| Other work inside `collect()` | 1.123769 | 1.050110 | 1.055206 | 1.061847 |
| Public `collect()` | 7.094568 | 6.447418 | 6.459181 | 6.485491 |
| Result delivery | 0.025149 | 0.024788 | 0.024651 | 0.025378 |
| Complete workflow | 11.559121 | 10.885261 | 10.861976 | 10.915872 |

Direct engine time fell for 127 requests. Slots 791 (join), 783 (selective
filter) and 789 (high-cardinality group) together saved 0.261813 seconds.
Slot 709 (grouped full outer join) increased by 0.012162 seconds. Top K at
792 changed from 0.243850 to 0.240126 seconds.

Prepared engine time fell for 62 requests. Its total **increased** by
0.019669 seconds. Each of the four profiles showed an increase. Slot 705
(grouped entity left join) increased by 0.013164 seconds and 792 changed
from 0.240328 to 0.246605 seconds. Both groups stayed below the two GiB
native reservation limit. The highest observation across the two groups
was 307,271,423 bytes before and 307,271,511 after.

Preparing and publishing the twenty Parquet inputs took 14.189 and 14.272
seconds. These are sums of the preparation and publication receipts.
They are separate from query execution. The writer, conversion and reopen fields overlap those
stages. Both runs used 684,217,708 source bytes, 993 batches and 64,258
segments. Keep the 83 ms increase with the preparation observations.

## Build and validation boundaries

- The direct control comes from the [first-use archive](../first-use/README.md)
  on `3665a53c9`. The prepared control on `51d6d0998` regenerated all
  twenty files with those same two native binaries. Rebuilding the prepared
  inputs keeps the writer settings comparable. Earlier prepared requests
  still belong to their original archive.
- The candidate combined the writer at `3bb41666c` and the same Python
  sources as the direct control in local tree
  `8b9f26da5093e6444e03b28d2d534164f2b72b7e`. The native library and CLI
  match across both candidate inputs. The measurements precede integration
  with other changes on main.
- Follow the [format protocol](../README.md) for direct writing from IPC,
  including independent readback and 53 controls. For prepared input run
  `vortex-prepare` once per frozen Parquet file, record prepare and publish
  separately, reopen the outputs and use their new identities in the
  prepared schedule. A preflight missing those 20 identities stopped
  before any attempt. The corrected manifest preserved every job digest.
- Run each set in isolation with two workers, 2 GiB and the 120-second
  deadline. The full packet audit checked every answer against the frozen
  expectations, the three original statistical tolerances, native timing,
  resource guards, complete consumption and no external or fallback engine.
  Digests of the actual typed answers agree exactly across all four sets.
  Input paths and runtime identities differ between builds. The declaration
  comparisons exclude those paths and runtime fields and pair by origin.
- Retain all observations including regressions. One pass per build does
  not estimate variability. No query on existing files gets credit for
  the writer, and no Polars execution was added.

## Offline check

From the repository root run

```sh
python -IB docs/benchmarks/native-requests-formats-2026-12-19/offset-width/verify_offsets.py --regressions
```

The check binds the compact files to the [audit receipt](verified.json),
matches each slot and file to its frozen inputs, verifies the preparation
accounting and recomputes the four columns. Regression lines give changes
in engine, public collection and workflow seconds, in that order. The
compact archive does not recreate the raw packets or generated files.

To inspect the real files again, use the
[native inventory example](../input-work/README.md#verification) on the
fact file from each origin, build and profile. In a separate inventory
directory save the four JSON files per profile as
`old-PROFILE-direct.json`, `new-PROFILE-direct.json`,
`control-PROFILE-prepared.json` and `candidate-PROFILE-prepared.json`.
Pass that directory to [extract_offsets.py](extract_offsets.py) and
compare its standard output byte for byte with `layouts.csv`.
