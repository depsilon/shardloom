//! The key of an inner equijoin is a necessary condition for every row on
//! the preserving side of a later left join. If its build groups the same
//! input by that key, we can use the completed dimension index twice.
//! A later inner join on that same key may use the evidence to restrict
//! its own build, including one component of a composite equality.
//! Repeated dimension keys multiply rows only at the original join.

use super::{
    ArrayRef, DType, LocalSelection, NativeExecutionContext, Node, NodeKind,
    PreparedVortexRelational, Result, ScanSource,
    native_relational_aggregate::{Function, Program},
    native_relational_join::Spec,
    native_relational_probe_filter::{ProbeRuntimeFilter, apply_membership_mask},
};
use crate::{
    local_primitives::{logical_field_from_native_array, native_payload},
    relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side},
};
use vortex::array::dtype::PType;

pub(super) fn plain(join: &Spec, kind: Kind) -> bool {
    join.kind == kind
        && join.asof.is_none()
        && join.condition.is_none()
        && join.domains.is_none()
        && join.left_keys.len() == 1
        && join.right_keys.len() == 1
}

#[derive(PartialEq, Eq)]
enum Source {
    File(usize),
    Batch(usize),
}

fn source(prepared: &PreparedVortexRelational, node: &Node, filtered: bool) -> Option<Source> {
    let NodeKind::Scan {
        source,
        plan,
        columns,
        residual: None,
        ..
    } = node.semantic_kind()
    else {
        return None;
    };
    if plan.source_order_limit.is_some()
        || plan.source_order_offset != 0
        || plan.residual_predicate.is_some()
        || !plan.embedded_derived_column_rewrites.is_empty()
        || filtered != (plan.filter.is_some() || plan.pushdown_predicate.is_some())
        || !node.fields.iter().map(|(name, _)| name).eq(columns)
    {
        return None;
    }
    match source {
        ScanSource::File(index) => Some(Source::File(*index)),
        ScanSource::Batch { index, .. } if !prepared.batch_sources.get(*index)?.external() => {
            Some(Source::Batch(*index))
        }
        _ => None,
    }
}

pub(super) fn column<'a>(node: &'a Node, name: &str) -> Option<&'a DType> {
    node.fields
        .iter()
        .find(|(field, _)| field == name)
        .map(|(_, dtype)| dtype)
}

// A scan supplies at most u64::MAX contributions. Signed i64 sums fit
// i128. At most 18 coefficient digits plus 20 count digits fit decimal38.
// Default averages add at most twelve digits to a mean within the input
// range. Declared rounding, filters, floats and distincts remain barriers.
fn key<'a>(program: &'a Program, input: &Node) -> Option<&'a str> {
    let [(key, DType::Primitive(PType::I64, _))] = program.groups.as_ref() else {
        return None;
    };
    if !program.mergeable
        || program.prefix.is_some()
        || program.group_names.as_ref() != [key.as_str()]
        || program.fields.first()?.0 != *key
        || program.measures.is_empty()
    {
        return None;
    }
    for m in &program.measures {
        if m.filter_column.is_some() || m.decimal_output.is_some() || !m.distinct_fields.is_empty()
        {
            return None;
        }
        let numeric = m.column.as_deref().and_then(|name| column(input, name));
        match m.function {
            Function::Count if m.column.is_none() || numeric.is_some_and(DType::is_int) => {}
            Function::Min | Function::Max if numeric.is_some_and(DType::is_int) => {}
            Function::Avg | Function::Sum
                if m.decimal_source.is_some_and(|dt| {
                    dt.precision() <= 18
                        && dt.scale() >= 0
                        && i16::from(dt.scale()) <= i16::from(dt.precision())
                }) || m.input_ptype.is_some_and(|p| p.is_int() && p != PType::U64) => {}
            _ => return None,
        }
    }
    Some(key)
}

pub(super) fn upstream<'a>(
    prepared: &PreparedVortexRelational,
    left: &'a Node,
    right: &Node,
    outer: &Spec,
) -> Option<(&'a Node, &'a Node, &'a Spec)> {
    if !plain(outer, Kind::Left) {
        return None;
    }
    let NodeKind::Aggregate {
        input,
        spec,
        expansion: None,
        count_partial: false,
    } = &right.kind
    else {
        return None;
    };
    let NodeKind::Join {
        left: detail,
        right: dimension,
        spec: inner,
    } = &left.kind
    else {
        return None;
    };
    let group = key(spec, input)?;
    if !plain(inner, Kind::Inner)
        || outer.right_keys[0] != group
        || inner.left_keys[0] != group
        || !matches!(column(detail, group)?, DType::Primitive(PType::I64, _))
        || !matches!(
            column(dimension, &inner.right_keys[0])?,
            DType::Primitive(PType::I64, _)
        )
    {
        return None;
    }
    // Resolve the join output name before trusting it. A same-named
    // payload or an equality over other keys proves nothing.
    let (_, side, name) = inner
        .visible_columns()
        .find(|(name, _, _)| *name == outer.left_keys[0])?;
    let equivalent = match side {
        Side::Left => group,
        Side::Right => &inner.right_keys[0],
    };
    if name != equivalent {
        return None;
    }
    let fact = source(prepared, detail, false)?;
    if fact != source(prepared, input, false)? || fact == source(prepared, dimension, true)? {
        return None;
    }
    Some((detail, dimension, inner))
}

type Earlier<'a> = (&'a Node, &'a Node, &'a Spec);

pub(super) fn schedule<'a>(
    prepared: &PreparedVortexRelational,
    left: &'a Node,
    right: &Node,
    spec: &Spec,
    downstream: &[ProbeRuntimeFilter],
) -> Option<Earlier<'a>> {
    if spec.kind == Kind::Left {
        return downstream
            .is_empty()
            .then(|| upstream(prepared, left, right, spec))
            .flatten();
    }
    let NodeKind::Join {
        left: detail,
        right: dimension,
        spec: inner,
    } = &left.kind
    else {
        return None;
    };
    if !plain(inner, Kind::Inner)
        || !matches!(
            column(detail, &inner.left_keys[0])?,
            DType::Primitive(PType::I64, _)
        )
        || !matches!(
            column(dimension, &inner.right_keys[0])?,
            DType::Primitive(PType::I64, _)
        )
        || !dimension
            .fields
            .iter()
            .all(|(_, t)| t.is_int() || matches!(t, DType::Utf8(_)))
        || !spec
            .right_keys
            .iter()
            .all(|k| column(right, k).is_some_and(DType::is_int))
        || !right
            .fields
            .iter()
            .all(|(_, t)| t.is_int() || matches!(t, DType::Decimal(..)))
    {
        return None;
    }
    let build_name = shared_component(inner, spec)?;
    if !matches!(column(right, build_name)?, DType::Primitive(PType::I64, _)) {
        return None;
    }
    let first = super::probe_domain::scan(dimension, true)?;
    let fact = super::probe_domain::scan(detail, false)?;
    let second = super::probe_domain::scan(right, false)?;
    // Finish the filtered dimension as usual. Its full text condition
    // and match validation remain upstream of the second join. Neither
    // the detail scan nor this dimension is restricted by the new domain.
    let independent = match (first, fact, second) {
        (ScanSource::File(a), ScanSource::File(b), ScanSource::File(c)) => {
            a != b && b != c && a != c
        }
        (
            ScanSource::Batch { index: a, .. },
            ScanSource::Batch { index: b, .. },
            ScanSource::Batch { index: c, .. },
        ) => {
            a != b
                && b != c
                && a != c
                && [a, b, c].into_iter().all(|i| {
                    prepared
                        .batch_sources
                        .get(*i)
                        .is_some_and(|s| !s.external() && !s.usage.requires_replay())
                })
        }
        _ => false,
    };
    independent.then_some((detail, dimension, inner))
}

/// A key must come from the exact equality of the first inner join.
/// A same-named payload on either side is insufficient.
fn shared_component<'a>(inner: &Spec, outer: &'a Spec) -> Option<&'a str> {
    if outer.kind != Kind::Inner
        || outer.condition.is_some()
        || outer.asof.is_some()
        || outer.domains.is_some()
        || outer.left_keys.len() < 2
    {
        return None;
    }
    outer
        .left_keys
        .iter()
        .zip(&outer.right_keys)
        .find_map(|(key, build)| {
            inner
                .visible_columns()
                .any(|(name, side, original)| {
                    name == key
                        && original
                            == match side {
                                Side::Left => &inner.left_keys[0],
                                Side::Right => &inner.right_keys[0],
                            }
                })
                .then_some(build.as_str())
        })
}

#[derive(Clone)]
pub(super) struct Filter {
    join: bool,
    probe: ProbeRuntimeFilter,
    validate: Option<(String, DType)>,
}

impl Filter {
    pub(super) fn for_join(&self) -> bool {
        self.join
    }

    pub(super) fn bind(
        prepared: &PreparedVortexRelational,
        left: &Node,
        right: &Node,
        outer: &Spec,
        filters: &[ProbeRuntimeFilter],
    ) -> Option<Self> {
        let [probe] = filters else {
            return None;
        };
        if (!probe.empty_build && probe.membership.is_none()) || !probe.selective_for_build() {
            return None;
        }
        if outer.kind == Kind::Inner {
            let NodeKind::Join { spec: inner, .. } = &left.kind else {
                return None;
            };
            let name = shared_component(inner, outer)?;
            if probe.probe_columns != inner.left_keys {
                return None;
            }
            let mut validate = None;
            if matches!(
                super::probe_domain::scan(right, false)?,
                ScanSource::File(_)
            ) {
                for (field, dtype) in &right.fields {
                    if matches!(dtype, DType::Decimal(..)) {
                        if validate.is_some() {
                            return None;
                        }
                        validate = Some((field.clone(), dtype.clone()));
                    }
                }
            }
            return Some(Self {
                join: true,
                probe: probe.with_columns(vec![name.to_owned()]),
                validate,
            });
        }
        let NodeKind::Aggregate { input, spec, .. } = &right.kind else {
            return None;
        };
        if probe.probe_columns.as_slice() != [key(spec, input)?] {
            return None;
        }
        let mut validate = None;
        if matches!(source(prepared, input, false)?, Source::File(_)) {
            for m in &spec.measures {
                if m.decimal_source.is_some() {
                    let name = m.column.as_deref()?;
                    if let Some((prior, _)) = &validate {
                        if prior != name {
                            return None;
                        }
                    } else {
                        validate = Some((name.to_owned(), column(input, name)?.clone()));
                    }
                }
            }
        }
        Some(Self {
            join: false,
            probe: probe.clone(),
            validate,
        })
    }
}

pub(super) fn select(
    domain: Option<&Filter>,
    array: ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let Some(domain) = domain else {
        return Ok(Some(array));
    };
    // Local batch intake already validated declared decimals. A held
    // file must prove the full coefficient domain before pruning any
    // rows. If proof fails the ordinary reduction owns its diagnostics.
    if let Some((name, dtype)) = &domain.validate {
        let source = logical_field_from_native_array(&array, name)?;
        if native_payload::validate_selection(&source, None, dtype, context).is_err() {
            context.check_cancelled()?;
            return Ok(Some(array));
        }
    }
    let mask = if domain.probe.empty_build {
        vortex::mask::Mask::new_false(array.len())
    } else {
        apply_membership_mask(&array, std::slice::from_ref(&domain.probe), None, context)?
            .into_mask()
    };
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|c| {
        if domain.join {
            c.adjacent_build_rows += array.len() as u64;
            c.adjacent_build_kept += mask.true_count() as u64;
        } else {
            c.group_domain_rows += array.len() as u64;
            c.group_domain_kept += mask.true_count() as u64;
        }
    });
    if mask.all_false() {
        return context.check_cancelled().map(|()| None);
    }
    if mask.all_true() {
        return Ok(Some(array));
    }
    LocalSelection::from_mask(&mask, context)?
        .select(&array, context)
        .map(Some)
}
