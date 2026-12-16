//! A later join can reject probes before an earlier join runs only when
//! every skipped key and selected value at that earlier stage is safe.

use super::{
    Metrics, Node, NodeKind, PreparedVortexRelational, ScanSource,
    native_relational_join::Spec,
    native_relational_probe_filter::{ProbeRuntimeFilter, is_infallible_payload_dtype},
    provider,
    source_path::{FactProbeFilterTarget, fact_probe_filter_target},
};
use crate::relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side};
use vortex::array::dtype::{DType, PType};

pub(super) struct ProbeValidation<'a> {
    prepared: &'a PreparedVortexRelational,
    fact: &'a Node,
    typed_fact: bool,
    detached_build: bool,
    used_footer: bool,
}

impl<'a> ProbeValidation<'a> {
    pub(super) fn new(
        prepared: &'a PreparedVortexRelational,
        fact: &'a Node,
        target: FactProbeFilterTarget,
        metrics: &Metrics<'_>,
    ) -> Self {
        Self {
            prepared,
            fact,
            typed_fact: matches!(target, FactProbeFilterTarget::ColumnarBatch(index)
                if prepared.batch_sources.get(index).is_some_and(|source| !source.external())),
            detached_build: metrics.detaches_join_build(),
            used_footer: false,
        }
    }

    /// Follow the bound ordinal. A same-named value in another input
    /// cannot inherit the file's finite-value or reader's text proof.
    pub(super) fn probe(&mut self, column: usize) -> bool {
        let Some((name, dtype)) = self.fact.fields.get(column) else {
            return false;
        };
        if is_infallible_payload_dtype(dtype) || self.typed_fact && matches!(dtype, DType::Utf8(_))
        {
            return true;
        }
        if matches!(dtype, DType::Primitive(PType::F32 | PType::F64, _))
            && let NodeKind::Scan {
                source: ScanSource::File(index),
                columns,
                residual: None,
                ..
            } = self.fact.semantic_kind()
            && columns.get(column) == Some(name)
            && let Some(file) = self.prepared.sources.get(*index)
            && provider::validated_payload(file.file(), name, dtype)
        {
            self.used_footer = true;
            return true;
        }
        false
    }

    fn probe_name(&mut self, name: &str) -> bool {
        let Some(column) = self.fact.fields.iter().position(|(field, _)| field == name) else {
            return false;
        };
        self.probe(column)
    }

    /// Detaching a streamed build validated its payload. A resident
    /// build can supply additional evidence from its actual held values.
    pub(super) fn build(&self, dtype: &DType) -> bool {
        is_infallible_payload_dtype(dtype) || self.detached_build && matches!(dtype, DType::Utf8(_))
    }

    pub(super) fn record(&self, metrics: &Metrics<'_>) {
        if self.used_footer {
            metrics.pipeline.finite_join_filter.set(true);
        }
    }
}

pub(super) fn extend_probe_filters(
    prepared: &PreparedVortexRelational,
    metrics: &Metrics<'_>,
    left: &Node,
    right: &Node,
    spec: &Spec,
    downstream: &[ProbeRuntimeFilter],
    filters: &mut Vec<ProbeRuntimeFilter>,
) {
    if downstream.is_empty()
        || spec.condition.is_some()
        || spec.asof.is_some()
        || !matches!(
            spec.kind,
            Kind::Inner | Kind::LeftSemi | Kind::Left | Kind::LeftAnti
        )
    {
        return;
    }
    let mut proof = ProbeValidation::new(prepared, left, fact_probe_filter_target(left), metrics);
    // Hidden keys and validation-only fields still belong to this join.
    if !spec.left_keys.iter().all(|name| proof.probe_name(name)) {
        return;
    }
    for (side, name) in &spec.columns {
        let safe = match side {
            Side::Left => proof.probe_name(name),
            Side::Right => right
                .fields
                .iter()
                .find(|(field, _)| field == name)
                .is_some_and(|(_, dtype)| proof.build(dtype)),
        };
        if !safe {
            return;
        }
    }
    let previous = filters.len();
    filters.extend(downstream.iter().filter_map(|filter| {
        filter.remap(|name| {
            spec.visible_columns().find_map(|(output, side, input)| {
                (side == Side::Left && output == name).then(|| input.to_owned())
            })
        })
    }));
    if filters.len() > previous {
        proof.record(metrics);
    }
}
