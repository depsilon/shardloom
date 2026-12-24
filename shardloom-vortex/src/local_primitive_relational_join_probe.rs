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
        // The previous join's checked gather owns its values. It still
        // decides independently which filters may cross its own inputs.
        if safe_storage(dtype)
            || (self.typed_fact || matches!(self.fact.semantic_kind(), NodeKind::Join { .. }))
                && intake_validated(dtype)
        {
            return true;
        }
        let float = matches!(dtype, DType::Primitive(PType::F32 | PType::F64, _));
        if (float || matches!(dtype, DType::Decimal(..)))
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
            self.used_footer |= float;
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
        safe_storage(dtype) || self.detached_build && intake_validated(dtype)
    }

    pub(super) fn record(&self, metrics: &Metrics<'_>) {
        if self.used_footer {
            metrics.pipeline.finite_join_filter.set(true);
        }
    }
}

fn safe_storage(dtype: &DType) -> bool {
    is_infallible_payload_dtype(dtype) || crate::native_temporal::accepts_all_storage_values(dtype)
}

/// Private batch intake and checked copies validate text and decimals.
/// Floating point and restricted temporal values need stronger evidence.
pub(super) fn intake_validated(dtype: &DType) -> bool {
    safe_storage(dtype) || matches!(dtype, DType::Utf8(_) | DType::Decimal(..))
}

fn validated_input(prepared: &PreparedVortexRelational, node: &Node, probe: bool) -> bool {
    let NodeKind::Scan {
        source,
        plan,
        columns,
        residual: None,
        ..
    } = node.semantic_kind()
    else {
        // A previous join still validates its own input in declaration order.
        // Build filters are limited to direct scans.
        return probe
            && matches!(node.semantic_kind(), NodeKind::Join { .. })
            && node.fields.iter().all(|(_, dtype)| intake_validated(dtype));
    };
    if plan.source_order_limit.is_some()
        || plan.residual_predicate.is_some()
        || !plan.embedded_derived_column_rewrites.is_empty()
    {
        return false;
    }
    match source {
        ScanSource::Batch { index, .. } => {
            prepared
                .batch_sources
                .get(*index)
                .is_some_and(|source| !source.external())
                && node.fields.iter().all(|(_, dtype)| intake_validated(dtype))
        }
        ScanSource::File(index) => {
            let Some(file) = prepared.sources.get(*index) else {
                return false;
            };
            let file = file.file();
            node.fields.iter().enumerate().all(|(i, (name, dtype))| {
                columns.get(i) == Some(name)
                    && (safe_storage(dtype)
                        || matches!(dtype, DType::Decimal(..))
                            && file
                                .dtype()
                                .as_struct_fields_opt()
                                .and_then(|fields| fields.field(name))
                                .as_ref()
                                == Some(dtype)
                            && provider::validated_payload(file, name, dtype))
            })
        }
        _ => false,
    }
}

fn remap(filter: &ProbeRuntimeFilter, spec: &Spec, target: Side) -> Option<ProbeRuntimeFilter> {
    filter.remap(|name| {
        spec.visible_columns().find_map(|(output, side, input)| {
            (side == target && output == name).then(|| input.to_owned())
        })
    })
}

/// Filter the actual right input before indexing only after proving that
/// skipped matches cannot suppress an error. A failed optional proof leaves
/// the original rows for selected-value validation in the join.
#[derive(Default)]
pub(super) struct InputFilters {
    pub(super) probe: Vec<ProbeRuntimeFilter>,
    restrict_build: bool,
    check_text: bool,
}

impl InputFilters {
    pub(super) fn select(
        &mut self,
        spec: &Spec,
        fields: &[(String, DType)],
        array: super::ArrayRef,
        context: &super::NativeExecutionContext<'_>,
    ) -> super::Result<Option<super::ArrayRef>> {
        if self.check_text {
            for (name, dtype) in fields {
                if !matches!(dtype, DType::Utf8(_)) {
                    continue;
                }
                let column = super::super::logical_field_from_native_array(&array, name)?;
                if super::super::native_payload::validate_selection(&column, None, dtype, context)
                    .is_err()
                {
                    context.check_cancelled()?;
                    // An invalid text value may never be matched. Leave the
                    // normal gather responsible for the original diagnostic.
                    self.probe.clear();
                    self.restrict_build = false;
                    self.check_text = false;
                    return Ok(Some(array));
                }
            }
        }
        if self.restrict_build
            && let Some(predicate) = &spec.build_domain
        {
            return super::transform::filter_array(predicate, fields, &array, context);
        }
        Ok(Some(array))
    }
}

/// A later join can constrain a build column that is unrelated to this
/// join's key. Build the earlier index from the remaining rows, then let
/// that index generate its own probe filters. Both joins still check matches.
pub(super) fn input_filters(
    prepared: &PreparedVortexRelational,
    metrics: &Metrics<'_>,
    left: &Node,
    right: &Node,
    spec: &Spec,
    downstream: &[ProbeRuntimeFilter],
) -> (InputFilters, Vec<ProbeRuntimeFilter>) {
    if downstream.is_empty() && spec.build_domain.is_none()
        || spec.condition.is_some()
        || spec.asof.is_some()
        || !matches!(
            spec.kind,
            Kind::Inner | Kind::LeftSemi | Kind::Left | Kind::LeftAnti
        )
    {
        return Default::default();
    }
    let mut proof = ProbeValidation::new(prepared, left, fact_probe_filter_target(left), metrics);
    // Hidden keys and validation-only fields still belong to this join.
    // Bound opportunistic proof work to one output-sized held build.
    // File projections keep the original scan as their semantic node.
    let small = spec.kind == Kind::Inner
        && matches!(
            right.semantic_kind(),
            NodeKind::Scan {
                source: ScanSource::File(_),
                plan,
                residual: None,
                ..
            } if plan.source_order_limit.is_none()
                && plan.residual_predicate.is_none()
                && plan.embedded_derived_column_rewrites.is_empty()
        )
        && right
            .upper_rows(&prepared.sources)
            .is_some_and(|rows| rows <= super::BATCH_ROWS as u64);
    let mut check_text = false;
    let can_probe = spec.left_keys.iter().all(|name| proof.probe_name(name))
        && spec.columns.iter().all(|(side, name)| match side {
            Side::Left => proof.probe_name(name),
            Side::Right => right
                .fields
                .iter()
                .find(|(field, _)| field == name)
                .is_some_and(|(_, dtype)| {
                    if proof.build(dtype) {
                        return true;
                    }
                    if small && matches!(dtype, DType::Utf8(_)) {
                        check_text = true;
                        return true;
                    }
                    false
                }),
        });
    let mut probe = Vec::new();
    let mut build = Vec::new();
    let mut can_build = None;
    for filter in downstream {
        if can_probe && let Some(mapped) = remap(filter, spec, Side::Left) {
            probe.push(mapped);
        } else if spec.kind == Kind::Inner
            && !spec.right_keys.is_empty()
            && filter.selective_for_build()
            && *can_build.get_or_insert_with(|| {
                validated_input(prepared, right, false) && validated_input(prepared, left, true)
            })
            && let Some(mapped) = remap(filter, spec, Side::Right)
        {
            build.push(mapped);
        }
    }
    if !probe.is_empty() {
        proof.record(metrics);
    }
    let restrict_build = can_probe && small && spec.build_domain.is_some();
    (
        InputFilters {
            check_text: restrict_build || check_text && !probe.is_empty(),
            restrict_build,
            probe,
        },
        build,
    )
}
