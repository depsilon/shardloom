# ShardLoom

Run SQL and lazy DataFrame queries locally with the ShardLoom engine.
Keep results in a native session, export them to Arrow or write a Vortex file.
ShardLoom is a technical preview. Unsupported operations return an explicit error.

## Install

```sh
python -m pip install --upgrade shardloom
```

The native wheels include the Python extension and CLI. The Windows wheel
uses the bundled CLI. A source distribution requires a separate matching
runtime. See [platform requirements](https://shardloom.io/field-guide/start-local-proof)
for supported Python versions and operating systems.

## Run a query

```python
import shardloom as sl

with sl.context() as ctx:
    result = ctx.sql("SELECT value FROM range(0, 4) WHERE value >= 2 ORDER BY value").collect()
    print(result.to_rows())
```

The two rows contain 2 and 3 in order. For a local query, ShardLoom chooses
a memory budget and a parallelism limit when execution starts. You can set
either one or both explicitly. For example, `sl.context(max_parallelism=2)`
limits parallel work to two lanes.

Use [Python and DataFrames](https://shardloom.io/field-guide/python-surface)
to compose lazy operations. See [SQL](https://shardloom.io/field-guide/sql)
for syntax and [current limitations](https://shardloom.io/field-guide/limitations)
for supported execution and storage boundaries.
