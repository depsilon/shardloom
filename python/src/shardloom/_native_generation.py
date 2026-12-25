# SPDX-License-Identifier: Apache-2.0
"""Capture actual file membership through the native declaration and resource owner."""

from __future__ import annotations


def _operation(owner):
    from ._native_backend import native_resources
    from .execution_resources import local_resources

    budget = local_resources(inherited=owner.resources, limits=owner.resource_limits)
    backend = owner.client._native_backend_for(budget)
    return backend, dict(resources=native_resources(backend.module, budget), timeout=backend.timeout)


def _local_sources(frame, *, inspect_only, spill=None):
    from ._native_backend import _checked_native_call

    backend, options = _operation(frame)
    plan = backend.declaration(frame, spill=spill, inspect_only=inspect_only)
    return backend, options, _checked_native_call(plan.local_sources, **options)


def files_covered_by(frame, admitted, *, spill):
    """Check only the declared leaves. Reuse this declaration for the actual action."""
    _, _, sources = _local_sources(frame, inspect_only=False, spill=spill)
    return sources is None or sources.covered_by(admitted)


def local_generation(frame, *, inspect_only):
    """Keep only local roots and their comparison value. Never advance a producer."""
    from ._native_backend import _checked_native_call

    backend, options, sources = _local_sources(frame, inspect_only=inspect_only)
    if sources is None:
        return None
    digest, collection = _checked_native_call(sources.capture, backend.session, **options)
    return sources, digest, collection, backend.timeout


def generation_matches(sources, digest, timeout, owner=None, destination=None):
    """Check a held source set within its owner or against a newly opened session."""
    from ._native_backend import _checked_native_call

    if owner is None:
        current = _checked_native_call(sources.current_generation, timeout=timeout)
    else:
        backend, options = _operation(owner)
        current, _ = _checked_native_call(sources.capture, backend.session, destination=destination, **options)
    return digest == current
