# SPDX-License-Identifier: Apache-2.0
"""Names, snapshots and parameters local to a SQL declaration or explicit registry."""

from __future__ import annotations

import re
import threading
from collections.abc import Mapping
from datetime import datetime, time, timedelta
from decimal import Decimal


def identifier(value, *, label="relation name"):
    if not isinstance(value, str) or re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", value) is None:
        raise ValueError(f"{label} must be an ordinary SQL identifier")
    return value.lower()


def normalize_relations(relations, client):
    from .query import LazyFrame

    if relations is None:
        return ()
    if not isinstance(relations, Mapping):
        raise TypeError("relations must map names to lazy DataFrames")
    values = {}
    for name, frame in relations.items():
        name = identifier(name)
        if name in values:
            raise ValueError(f"duplicate relation name {name!r}")
        if not isinstance(frame, LazyFrame):
            raise TypeError(f"relation {name!r} must be a lazy DataFrame")
        if frame.client is not client:
            raise ValueError("relation belongs to another context; use the same execution owner")
        values[name] = frame
    return tuple(values.items())


def normalize_parameters(parameters):
    from ._connected import _is_typed_parameter, _PLAIN_SCALARS
    from ._temporal import temporal_parts

    if not isinstance(parameters, Mapping):
        raise TypeError("parameters must map names to typed scalar values")
    values = []
    for name, value in parameters.items():
        identifier(name, label="parameter name")
        typed = _is_typed_parameter(value)
        scalar = value.value if typed else value
        temporal_parameter = typed and temporal_parts(value.dtype.name) is not None
        if type(scalar) not in _PLAIN_SCALARS and not (temporal_parameter and type(scalar) in (time, timedelta)):
            raise TypeError(f"parameter {name!r} requires a supported scalar value")
        if type(scalar) is datetime and scalar.tzinfo is not None and not temporal_parameter:
            raise ValueError("timestamp parameters currently require a naive microsecond timestamp; timezone conversion is explicit")
        if type(scalar) is Decimal and not scalar.is_finite():
            raise ValueError("decimal parameters must be finite")
        values.append((name, value))
    return tuple(values)


class Catalog:
    """Temporary immutable plan snapshots owned by one explicit context.

    Registering a view never reads data. Replacement and drop affect future
    bindings; already constructed queries keep their relation/source owners.
    """

    def __init__(self, client):
        self._client = client
        self._views = {}
        self._lock = threading.RLock()

    def register(self, name, frame, *, replace=False):
        if not isinstance(replace, bool):
            raise TypeError("replace must be a bool")
        name, frame = normalize_relations({name: frame}, self._client)[0]
        self._client._ensure_open()
        if self._client.transport != "native":
            raise ValueError("temporary catalogs require the in-process native transport")
        # Parsing and binding are inert; no schema/payload or producer is opened.
        self._client._native_backend_for().declaration(frame)
        with self._lock:
            if name in self._views and not replace:
                raise ValueError(f"relation {name!r} already exists; use replace=True")
            self._views[name] = frame
        return frame

    def table(self, name):
        name = identifier(name)
        self._client._ensure_open()
        with self._lock:
            try:
                return self._views[name]
            except KeyError:
                raise KeyError(f"unknown relation {name!r}") from None

    def list(self):
        self._client._ensure_open()
        with self._lock:
            return tuple(sorted(self._views))

    def drop(self, name, *, if_exists=False):
        name = identifier(name)
        self._client._ensure_open()
        if not isinstance(if_exists, bool):
            raise TypeError("if_exists must be a bool")
        with self._lock:
            if name not in self._views:
                if if_exists:
                    return False
                raise KeyError(f"unknown relation {name!r}")
            del self._views[name]
        return True

    def schema(self, name, **resources):
        """Explicit schema inspection under the selected action's resources."""
        return self.table(name).schema(**resources)

    def bindings(self, relations=None):
        local = normalize_relations(relations, self._client)
        with self._lock:
            result = dict(self._views)
        result.update(local)
        return result

    def clear(self):
        with self._lock:
            self._views.clear()
