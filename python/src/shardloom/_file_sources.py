# SPDX-License-Identifier: Apache-2.0
"""Format-specific names for the shared lazy file declaration."""

from __future__ import annotations

import os
from typing import Mapping

from .client import ShardLoomClient
from .query import LazyFrame, _read_source


def read_vortex(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy native Vortex source."""

    return _read_source(
        "vortex",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )


def read_csv(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy CSV source; no source data is loaded by this call."""

    return _read_source(
        "csv",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )


def read_tsv(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy quoted TAB-delimited source; no source data is loaded by this call."""

    return _read_source(
        "tsv",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )


def read_json(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy flat JSON, JSONL, or NDJSON source without loading data."""

    return _read_source(
        "json",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )


def read_parquet(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy Parquet source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the Parquet reader is unavailable.
    """

    return _read_source(
        "parquet",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )


def read_arrow_ipc(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy local Arrow IPC file or stream source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the Arrow IPC reader is unavailable. This reader
    accepts local files, not in-memory Arrow tables.
    """

    return _read_source(
        "arrow-ipc",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )


def read_avro(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy Avro source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the Avro reader is unavailable. The embedded schema
    must be representable; general Avro schema evolution is unsupported.
    """

    return _read_source(
        "avro",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )


def read_orc(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy ORC source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the ORC reader is unavailable. The embedded schema
    and compression must be supported by the local adapter.
    """

    return _read_source(
        "orc",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        client_config=client_config,
    )
