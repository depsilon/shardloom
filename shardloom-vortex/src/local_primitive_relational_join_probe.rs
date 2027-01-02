//! A later join can reject probes before an earlier join runs only when
//! every skipped key and selected value at that earlier stage is safe.

use super::{
    Metrics, Node, NodeKind, PreparedVortexRelational, ScanSource,
    native_relational_join::Spec,
    native_relational_probe_filter::{
        ProbeRuntimeFilter, apply_membership_mask, is_infallible_payload_dtype,
    },
    provider,
    source_path::{FactProbeFilterTarget, fact_probe_filter_target},
};
use crate::relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side};
use vortex::array::dtype::{DType, PType};

#[path = "local_primitive_relational_join_build_domains.rs"]
mod build_domains;
pub(super) use build_domains::Domains;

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
        // A previous join validates its own gather. It still decides
        // independently which filters may cross its inputs.
        let checked = self.typed_fact || matches!(self.fact.semantic_kind(), NodeKind::Join { .. });
        self.field(self.fact, column, checked)
    }

    pub(super) fn build(&mut self, right: &Node, column: usize) -> bool {
        self.field(right, column, self.detached_build)
    }

    /// A later filter can cross either side only with evidence from
    /// that field's actual owner. A checked copy proves text and decimal
    /// validity. A held file can instead prove exact numeric bounds.
    fn field(&mut self, node: &Node, column: usize, checked: bool) -> bool {
        let Some((name, dtype)) = node.fields.get(column) else {
            return false;
        };
        if safe_storage(dtype) || checked && intake_validated(dtype) {
            return true;
        }
        let Some(proof) = file_proof(self.prepared, node.semantic_kind(), column, name, dtype)
        else {
            return false;
        };
        self.used_footer |= matches!(proof, FileProof::Finite);
        true
    }

    fn probe_name(&mut self, name: &str) -> bool {
        let Some(column) = self.fact.fields.iter().position(|(field, _)| field == name) else {
            return false;
        };
        self.probe(column)
    }

    pub(super) fn record(&self, metrics: &Metrics<'_>) {
        if self.used_footer {
            metrics.pipeline.finite_join_filter.set(true);
        }
    }
}

/// A file proves only the named physical root of the held scan. Neither
/// a rewritten field nor a similarly named join result inherits that proof.
fn file_proof(
    prepared: &PreparedVortexRelational,
    kind: &NodeKind,
    column: usize,
    name: &str,
    dtype: &DType,
) -> Option<FileProof> {
    let proof = match dtype {
        DType::Utf8(_) => FileProof::SelectedText,
        DType::Primitive(PType::F32 | PType::F64, _) => FileProof::Finite,
        DType::Decimal(..) => FileProof::Precision,
        _ => return None,
    };
    let NodeKind::Scan {
        source: ScanSource::File(index),
        columns,
        residual: None,
        plan,
        ..
    } = kind
    else {
        return None;
    };
    if columns.get(column).is_none_or(|field| field != name)
        || !plan.embedded_derived_column_rewrites.is_empty()
    {
        return None;
    }
    let file = prepared.sources.get(*index)?.file();
    if let FileProof::SelectedText = proof {
        return (file.dtype().as_struct_fields_opt()?.field(name).as_ref() == Some(dtype)
            && super::bind::selected_text_proved(plan, name))
        .then_some(proof);
    }
    provider::validated_payload(file, name, dtype).then_some(proof)
}

enum FileProof {
    SelectedText,
    Finite,
    Precision,
}

pub(super) fn safe_storage(dtype: &DType) -> bool {
    is_infallible_payload_dtype(dtype) || crate::native_temporal::accepts_all_storage_values(dtype)
}

/// Private batch intake and checked copies validate text and decimals.
/// Floating point and restricted temporal values need stronger evidence.
pub(super) fn intake_validated(dtype: &DType) -> bool {
    safe_storage(dtype) || matches!(dtype, DType::Utf8(_) | DType::Decimal(..))
}

fn validated_input(prepared: &PreparedVortexRelational, node: &Node, probe: bool) -> bool {
    if probe && matches!(node.semantic_kind(), NodeKind::Join { .. }) {
        // A previous join validates its own input in declaration order.
        return node.fields.iter().all(|(_, dtype)| intake_validated(dtype));
    }
    validated_scan(prepared, node.semantic_kind(), &node.fields)
}

pub(super) fn validated_scan(
    prepared: &PreparedVortexRelational,
    kind: &NodeKind,
    fields: &[(String, DType)],
) -> bool {
    let NodeKind::Scan {
        source,
        plan,
        columns,
        residual: None,
        ..
    } = kind
    else {
        return false;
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
                && fields.iter().all(|(_, dtype)| intake_validated(dtype))
        }
        ScanSource::File(index) => {
            prepared.sources.get(*index).is_some()
                && fields.iter().enumerate().all(|(i, (name, dtype))| {
                    columns.get(i) == Some(name)
                        && (safe_storage(dtype)
                            || file_proof(prepared, kind, i, name, dtype).is_some())
                })
        }
        ScanSource::Memory(_) => false,
        #[cfg(feature = "vortex-write")]
        ScanSource::OwnedArray { .. } => false,
    }
}

fn remap(filter: &ProbeRuntimeFilter, spec: &Spec, target: Side) -> Option<ProbeRuntimeFilter> {
    filter.remap(|name| {
        spec.visible_columns().find_map(|(output, side, input)| {
            (side == target && output == name).then(|| input.to_owned())
        })
    })
}

// Valid only for this binding and its sealed build.
struct SealedProbe {
    remap: bool,
    used_footer: bool,
}

#[derive(Default)]
pub(super) struct Filters {
    pub(super) probe: Vec<ProbeRuntimeFilter>,
    pub(super) build: Vec<ProbeRuntimeFilter>,
    pub(super) after_match: Option<ProbeRuntimeFilter>,
    deferred: Option<ProbeRuntimeFilter>,
    check_text: bool,
    /// All retained decimal fields were already proved against their original
    /// immutable source. A temporary credit for checking text is insufficient.
    pub(super) proved_build_decimals: bool,
    sealed_probe: Option<SealedProbe>,
    pub(super) domains: Option<Domains>,
    #[cfg(feature = "native-plan-observation")]
    pub(super) bindings: crate::native_physical_observation::JoinFilters,
}

impl Filters {
    /// A coordinator that must validate text or narrow a batch needs
    /// to see the original sequence before the join retains it.
    pub(super) fn requires_build_callback(&self) -> bool {
        self.check_text || self.deferred.is_some()
    }

    // A previously completed build did not run this filter's optional
    // validation pass. Only unconditional evidence can cross it.
    pub(super) fn into_proven_probes(self) -> Vec<ProbeRuntimeFilter> {
        if self.check_text {
            Vec::new()
        } else {
            self.probe
        }
    }

    /// A completed inner join selection has already checked every build
    /// value. Rebind only the original downstream restrictions on the left.
    /// No validation, scan or build work is repeated here.
    pub(super) fn after_seal(
        &mut self,
        join: &super::native_relational_join::Join<'_>,
        spec: &Spec,
        downstream: &[ProbeRuntimeFilter],
        metrics: &Metrics<'_>,
        own_filters: &mut [ProbeRuntimeFilter],
    ) {
        let Some(proof) = &self.sealed_probe else {
            return;
        };
        if !join.checked_output_build() {
            return;
        }
        if proof.remap {
            self.probe.extend(
                downstream
                    .iter()
                    .chain(spec.domains.as_deref().unwrap_or_default())
                    .filter_map(|filter| remap(filter, spec, Side::Left)),
            );
        }
        let lent = join.lend_restricted_interval(own_filters);
        if proof.used_footer && (lent || !self.probe.is_empty()) {
            metrics.pipeline.finite_join_filter.set(true);
        }
        #[cfg(feature = "native-plan-observation")]
        {
            self.bindings.sealed_intervals = u64::from(lent);
            self.bindings.sealed_probe = if proof.remap {
                self.probe.len() as u64
            } else {
                0
            };
        }
    }

    /// Never use unproved build values to remove earlier matches. Invalid
    /// bytes may appear on a row that is never selected, so an inconclusive
    /// proof must leave both the original build and its diagnostics intact.
    pub(super) fn select(
        &mut self,
        fields: &[(String, DType)],
        array: super::ArrayRef,
        context: &super::NativeExecutionContext<'_>,
    ) -> super::Result<super::ArrayRef> {
        if let Some(domains) = &self.domains {
            return domains.select(array, context);
        }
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
                    self.probe.clear();
                    self.deferred = None;
                    self.check_text = false;
                    return Ok(array);
                }
            }
        }
        let Some(filter) = &self.deferred else {
            return Ok(array);
        };
        if filter.membership.is_none() {
            return super::scan::filter_checked_build(filter, array, context);
        }
        // The complete page passed its text checks. The sealed membership
        // can reject keys on this page before the index or its summary
        // sees them. Keep every possible match and the downstream lookup.
        let mask =
            apply_membership_mask(&array, std::slice::from_ref(filter), None, context)?.into_mask();
        if mask.true_count() > array.len() / 2 {
            return Ok(array);
        }
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            let b = &mut work.join_filters;
            b.checked_build_inputs = b.checked_build_inputs.saturating_add(array.len() as u64);
            b.checked_build_selected = b
                .checked_build_selected
                .saturating_add(mask.true_count() as u64);
        })?;
        array.filter(mask).map_err(super::vortex_error)
    }
}

fn held_text_build(right: &Node) -> bool {
    matches!(
        right.semantic_kind(),
        NodeKind::Scan {
            source: ScanSource::File(_),
            plan,
            residual: None,
            ..
        } if plan.source_order_limit.is_none()
            && plan.source_order_offset == 0
            && plan.residual_predicate.is_none()
            && plan.embedded_derived_column_rewrites.is_empty()
    ) && right
        .fields
        .iter()
        .all(|(_, dtype)| safe_storage(dtype) || matches!(dtype, DType::Utf8(_)))
        && right
            .fields
            .iter()
            .any(|(_, dtype)| matches!(dtype, DType::Utf8(_)))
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
) -> Filters {
    if downstream.is_empty() && spec.domains.is_none()
        || spec.condition.is_some()
        || spec.asof.is_some()
        || !matches!(
            spec.kind,
            Kind::Inner | Kind::LeftSemi | Kind::Left | Kind::LeftAnti
        )
    {
        return Filters::default();
    }
    let mut proof = ProbeValidation::new(prepared, left, fact_probe_filter_target(left), metrics);
    let held_text =
        spec.kind == Kind::Inner && !spec.right_keys.is_empty() && held_text_build(right);
    let small = held_text
        && right
            .upper_rows(&prepared.sources)
            .is_some_and(|rows| rows <= super::BATCH_ROWS as u64);
    let mut filters = Filters::default();
    // Hidden keys and validation-only fields still belong to this join.
    let probe_valid = spec.left_keys.iter().all(|name| proof.probe_name(name))
        && spec
            .columns
            .iter()
            .all(|(side, name)| *side != Side::Left || proof.probe_name(name));
    let can_probe = probe_valid
        && spec.columns.iter().all(|(side, name)| match side {
            Side::Left => true,
            Side::Right => right
                .fields
                .iter()
                .enumerate()
                .find(|(_, (field, _))| field == name)
                .is_some_and(|(column, (_, dtype))| {
                    let text = matches!(dtype, DType::Utf8(_));
                    let proved = proof.build(right, column) || small && text;
                    #[cfg(feature = "native-plan-observation")]
                    if !proved {
                        filters.bindings.unproved_build_text = u64::from(text);
                        filters.bindings.unproved_build_other = u64::from(!text);
                    }
                    proved
                }),
        });
    // Reuse the field proofs above when a later composite key spans
    // both sides. Detached intake still owes its actual checked copy.
    filters.proved_build_decimals = can_probe && !small && !metrics.detaches_join_build();
    let mut can_build = None;
    let probe_checked = || {
        validated_input(prepared, left, true)
            || proof.typed_fact && left.fields.iter().all(|(_, dtype)| intake_validated(dtype))
    };
    for filter in downstream
        .iter()
        .chain(spec.domains.as_deref().unwrap_or_default())
    {
        if can_probe && let Some(mapped) = remap(filter, spec, Side::Left) {
            filters.probe.push(mapped);
        } else if spec.kind == Kind::Inner
            && !spec.right_keys.is_empty()
            && filter.selective_for_build()
            && let Some(mapped) = remap(filter, spec, Side::Right)
        {
            if *can_build
                .get_or_insert_with(|| validated_input(prepared, right, false) && probe_checked())
            {
                filters.build.push(mapped);
            } else if small
                && can_probe
                && filters.deferred.is_none()
                && (mapped.membership.is_some() || mapped.key_predicate.is_some())
            {
                filters.deferred = Some(mapped);
            } else if filters.after_match.is_none() && mapped.membership.is_some() {
                // The match still owes its validation. Keep the existing
                // build and restrict only the final payload transfer.
                filters.after_match = Some(mapped);
            }
        }
    }
    // A bound disjunction can also be proved by the actual encoded
    // build while visiting its codes. Never publish probe restrictions
    // on the assumption that a later batch will have this representation.
    if held_text && !small && can_build == Some(false) && spec.domains.is_some() && probe_checked()
    {
        filters.domains = Domains::bind(spec, right);
    }
    #[cfg(feature = "native-plan-observation")]
    {
        let b = &mut filters.bindings;
        b.considered = 1;
        b.unproved_probe =
            u64::from(!can_probe && b.unproved_build_text == 0 && b.unproved_build_other == 0);
        b.unproved_build_filter = u64::from(can_build == Some(false));
        b.probe = filters.probe.len() as u64;
        b.build = filters.build.len() as u64;
        b.after_match = u64::from(filters.after_match.is_some());
    }
    if filters.after_match.is_some() && probe_valid {
        filters.sealed_probe = Some(SealedProbe {
            remap: !can_probe,
            used_footer: proof.used_footer,
        });
    }
    filters.check_text = small && (filters.deferred.is_some() || !filters.probe.is_empty());
    if !filters.probe.is_empty() {
        proof.record(metrics);
    }
    filters
}
