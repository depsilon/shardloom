# SPDX-License-Identifier: Apache-2.0
"""Load the bounded workflow report models only on first use."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._exports import deferred_exports

if TYPE_CHECKING:
    from ._result_schema import ResultType as ResultType
    from ._unsupported_operation import UnsupportedWorkflowOperationReport as UnsupportedWorkflowOperationReport
    from ._query_reports import (
        WorkflowDataQualityCheckResult as WorkflowDataQualityCheckResult,
        WorkflowDataQualityReport as WorkflowDataQualityReport,
        WorkflowNotebookPreview as WorkflowNotebookPreview,
        WorkflowProfileReport as WorkflowProfileReport,
        WorkflowQuarantineReport as WorkflowQuarantineReport,
        WorkflowSchemaField as WorkflowSchemaField,
        WorkflowSchemaMismatch as WorkflowSchemaMismatch,
        WorkflowSchemaReport as WorkflowSchemaReport,
        WorkflowSchemaValidationReport as WorkflowSchemaValidationReport,
        _WorkflowDataQualityCheckSpec as _WorkflowDataQualityCheckSpec,
    )

_REPORTS = dict.fromkeys((
    "WorkflowDataQualityCheckResult",
    "WorkflowDataQualityReport",
    "WorkflowNotebookPreview",
    "WorkflowProfileReport",
    "WorkflowQuarantineReport",
    "WorkflowSchemaField",
    "WorkflowSchemaMismatch",
    "WorkflowSchemaReport",
    "WorkflowSchemaValidationReport",
    "_WorkflowDataQualityCheckSpec",
), "_query_reports")

_REPORTS["UnsupportedWorkflowOperationReport"] = "_unsupported_operation"
_REPORTS["ResultType"] = "_result_schema"

__getattr__, __dir__, __all__ = deferred_exports(globals(), _REPORTS)
