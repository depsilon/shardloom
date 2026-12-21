# Advancing over omitted Avro bytes · December 21, 2026 UTC

Keep the change. On 159 requests, engine execution fell from 29.028665
to 27.670806 seconds and complete workflow from 32.660040 to 31.435828.
The engine improved on all 110 requests beyond the small profile.
Its four increases were on small requests 215, 223, 224 and 240.
Setup rose 0.135044 seconds and the complete small profile rose
0.035821 seconds. Keep these increases in the record.

## Work in the reader

The [input inventory](../../input-work/README.md) found 93.1% of field
positions outside projection on the 113 fact-only reads. The percentage
does not measure time or bytes. Even an unwanted string needs a length
check to reach the next field.

The [projection cursor](../../../../../vendor/arrow-avro/src/reader/cursor.rs)
now handles one- and two-byte nonnegative lengths when the complete
value fits in the enclosing slice. These lengths span zero to 8,191
bytes. Every other case starts at the original prefix in the ordinary
byte reader. The [projection](../../../../../vendor/arrow-avro/src/reader/record.rs)
uses the same check for runs, nested byte values, variable decimals and
omitted map keys. Selected fields keep their parsers. Snappy decoding,
CRC checks, block reservations, range scheduling, validation of nullable
branches and integer skipping are unchanged.

[Provider tests](../../../../../vendor/arrow-avro/src/reader/record_semantics_tests.rs)
compare the error and cursor position with full byte reads for every
one- and two-byte prefix. They cover truncated payloads, wider lengths,
both null orders, invalid branch tags, map-key errors and sized blocks
with a following field. Keep the [earlier integer and list trial](../../avro-buffer/README.md#projected-integer-and-list-validation)
dropped. This change leaves its variable-integer and list algorithms out.

## Scope and replay

The [manifest](run.json) pins candidate `2b509b6e84ad85f038c3f07493cfbcf4541cc578`,
its tree and both release binaries. The Avro control is the [retained
shared build](../../first-use/report-owners/README.md). Its intervening
changes were test instrumentation, evidence and declared CSV/TSV reads.
The table includes the [separate CSV result](../calendar/README.md).
All other columns reuse prior measurements, including Polars Parquet.

The runner verified 20 independently regenerated files totaling
924,972,151 bytes and 53 controls, then executed the original 159 jobs
once with two workers, a 2 GiB limit and 120 seconds per request. Offline
replay verified all 159. The [paired receipt](verified.json) matches
declarations, answers and three tolerance fields on each side. Both
reader traces match the [retained trace](../../avro-buffer/candidate/reader.csv)
byte for byte. They cover 16,655,292,348 data bytes, 5,335,475 metadata
bytes, 32,002 data reads, 154,301 batches and 115,007,550 decoded rows.

The offline verifier checks the archived commitments, source and reader
counters and reconstructs the tables. Add `--regressions` for individual
increases. The archived records do not include private answer packets or
a second sample for estimating variance.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/reader-validation/verify_readers.py --avro-bytes
```

## Seconds per 159 requests and changes by profile

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.671 | 2.669 | 2.809 | 2.700 | 2.833 | 2.699 | 2.678 |
| Engine execution | Unavailable | 3.962 | 3.680 | 10.326 | 4.904 | 27.671 | 5.173 | 5.160 |
| Other work inside `collect()` | Unavailable | 1.151 | 0.908 | 44.236 | 0.922 | 0.915 | 0.987 | 0.986 |
| **Public `collect()`** | **2.043** | **5.113** | **4.588** | **54.562** | **5.826** | **28.585** | **6.160** | **6.146** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.801** | **7.274** | **57.389** | **8.543** | **31.436** | **8.881** | **8.845** |

### All (159)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 2.698061 | 2.833105 | +0.135044 | 8 |
| Engine execution | 29.028665 | 27.670806 | -1.357859 | 155 |
| Other work inside `collect()` | 0.915993 | 0.914522 | -0.001471 | 91 |
| Public `collect()` | 29.944658 | 28.585329 | -1.359330 | 153 |
| Result delivery | 0.017321 | 0.017395 | +0.000074 | 74 |
| Complete workflow | 32.660040 | 31.435828 | -1.224212 | 102 |

### small (49)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.832053 | 0.872901 | +0.040848 | 3 |
| Engine execution | 0.118176 | 0.114727 | -0.003449 | 45 |
| Other work inside `collect()` | 0.282111 | 0.280422 | -0.001689 | 37 |
| Public `collect()` | 0.400287 | 0.395150 | -0.005138 | 43 |
| Result delivery | 0.004836 | 0.004946 | +0.000110 | 11 |
| Complete workflow | 1.237176 | 1.272996 | +0.035821 | 4 |

### shuffled (49)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.830928 | 0.875739 | +0.044812 | 2 |
| Engine execution | 1.497387 | 1.426550 | -0.070837 | 49 |
| Other work inside `collect()` | 0.281883 | 0.282262 | +0.000379 | 25 |
| Public `collect()` | 1.779270 | 1.708811 | -0.070458 | 49 |
| Result delivery | 0.005230 | 0.005206 | -0.000024 | 27 |
| Complete workflow | 2.615427 | 2.589757 | -0.025670 | 38 |

### million (49)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.831957 | 0.871785 | +0.039828 | 3 |
| Engine execution | 14.123191 | 13.466894 | -0.656297 | 49 |
| Other work inside `collect()` | 0.282682 | 0.282534 | -0.000148 | 24 |
| Public `collect()` | 14.405873 | 13.749428 | -0.656444 | 49 |
| Result delivery | 0.005812 | 0.005744 | -0.000068 | 34 |
| Complete workflow | 15.243642 | 14.626958 | -0.616684 | 48 |

### scale (12)

| Clock | Prior | Trial | Change | Lower on |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.203123 | 0.212679 | +0.009556 | 0 |
| Engine execution | 13.289912 | 12.662635 | -0.627277 | 12 |
| Other work inside `collect()` | 0.069317 | 0.069305 | -0.000013 | 5 |
| Public `collect()` | 13.359229 | 12.731939 | -0.627290 | 12 |
| Result delivery | 0.001443 | 0.001498 | +0.000055 | 2 |
| Complete workflow | 13.563795 | 12.946117 | -0.617678 | 12 |
