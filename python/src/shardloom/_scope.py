# SPDX-License-Identifier: Apache-2.0
"""Shared SQL, file declarations and local registries for contexts and sessions."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Mapping

from .query import LazyFrame, _read_source


class _Registry:
    """Publish one registry per owner, including concurrent first access."""

    def __init__(self, name, factory):
        self.name = name
        self.factory = factory

    def __get__(self, instance, owner=None):
        if instance is None:
            return self
        # Constructors only make an empty container and lock. Concurrent
        # readers must all see the same registration target. As before,
        # callers can assign the instance attributes directly.
        return vars(instance).setdefault(self.name, self.factory(instance.client))


def _catalog(client):
    from ._connected import Catalog

    return Catalog(client)


def _batch_functions(client):
    from ._batch_function import BatchFunctionRegistry

    return BatchFunctionRegistry(client)


class LocalScope:
    """Context and session share a client but have independent registries."""

    __slots__ = ()

    if TYPE_CHECKING:
        from ._batch_function import BatchFunctionRegistry
        from ._connected import Catalog

        catalog: Catalog
        batch_functions: BatchFunctionRegistry
    else:
        catalog = _Registry("catalog", _catalog)
        batch_functions = _Registry("batch_functions", _batch_functions)

    def _action_session(self):
        return None

    def _read_file(self, input_format, uri, schema):
        session = self._action_session()
        return _read_source(
            input_format, uri, schema=schema, client=self.client, engine_mode=self.engine,
            client_config={"resources": self.resources, "resource_limits": self.resource_limits},
            session=session,
        )

    def _sql_frame(self, statement, *, parameters, relations, input=None, input_format=None):
        session = self._action_session()
        from ._sql_sources import workflow_sql

        return workflow_sql(
            statement, self.client, {"resources": self.resources, "resource_limits": self.resource_limits},
            input=input, input_format=input_format, parameters=parameters, relations=relations,
            session=session, catalog=vars(self).get("catalog"),
        )

    def read(
        self,
        uri: str | os.PathLike[str],
        *,
        input_format: str | None = None,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy local source with an optional explicit collection format."""

        return self._read_file(input_format, uri, schema)

    def read_csv(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy CSV source using the current execution settings."""

        return self._read_file("csv", uri, schema)

    def read_tsv(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy quoted TAB-delimited source using the current execution settings."""

        return self._read_file("tsv", uri, schema)

    def read_json(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy JSON/NDJSON source using the current execution settings."""

        return self._read_file("json", uri, schema)

    def read_parquet(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy Parquet source using the current execution settings."""

        return self._read_file("parquet", uri, schema)

    def read_arrow_ipc(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy Arrow IPC source using the current execution settings."""

        return self._read_file("arrow-ipc", uri, schema)

    def read_avro(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy Avro source using the current execution settings."""

        return self._read_file("avro", uri, schema)

    def read_orc(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy ORC source using the current execution settings."""

        return self._read_file("orc", uri, schema)

    def _clear_registries(self):
        # Closing an unused scope must not import either registry owner.
        for name in ("catalog", "batch_functions"):
            registry = vars(self).get(name)
            if registry is not None:
                registry.clear()
