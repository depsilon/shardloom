//! A successful inner or semi equijoin proves a necessary key domain on
//! the preserving side of a later left join. A grouped build can use it
//! to remove entire groups, even when the equality has more components.
//! A later inner join on that same key may use the evidence to restrict
//! its own build, including one component of a composite equality.
//! A separate signed field in that dimension can bound a later build
//! after every retained key has been observed. Duplicates multiply rows
//! only at their original joins.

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
fn safe_groups(program: &Program, input: &Node) -> Option<()> {
    if !program.mergeable
        || program.prefix.is_some()
        || program.group_names.len() != program.groups.len()
        || program.groups.iter().enumerate().any(|(i, (name, t))| {
            !matches!(t, DType::Primitive(PType::I64, _))
                || program.group_names[i] != *name
                || program.fields.get(i).is_none_or(|(field, _)| field != name)
        })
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
    Some(())
}

/// Borrow the original inputs, the exact name on the consumer and the
/// field that still owes a full decimal check. Nothing is rebound after
/// the first build completes.
pub(super) struct Earlier<'a> {
    pub(super) detail: &'a Node,
    pub(super) dimension: &'a Node,
    pub(super) inner: &'a Spec,
    target: &'a str,
    source: Evidence<'a>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Target {
    Join,
    IndependentGroups,
    RepeatedGroups,
}

enum Evidence<'a> {
    Key {
        consumer: Target,
        validate: Option<(&'a str, &'a DType)>,
    },
    Projected {
        column: &'a str,
        rows: Option<u64>,
    },
}

fn grouped<'a>(right: &'a Node, outer: &Spec) -> Option<(&'a Node, &'a Program)> {
    let NodeKind::Aggregate {
        input,
        spec,
        expansion: None,
        count_partial: false,
        ..
    } = &right.kind
    else {
        return None;
    };
    safe_groups(spec, input)?;
    // Every equality must compare a group key. Restrict whole groups,
    // never just some of the contributions to a surviving group.
    if outer.right_keys.len() != spec.group_names.len()
        || !spec
            .group_names
            .iter()
            .all(|k| outer.right_keys.contains(k))
    {
        return None;
    }
    Some((input, spec))
}

// Retain the original repeated-input proof. Two unrelated scans that
// happen to use the same column name are not equivalent.
fn repeated(
    prepared: &PreparedVortexRelational,
    detail: &Node,
    dimension: &Node,
    input: &Node,
) -> Option<bool> {
    let fact = source(prepared, detail, false)?;
    if fact != source(prepared, input, false)? || fact == source(prepared, dimension, true)? {
        return None;
    }
    Some(matches!(fact, Source::File(_)))
}

// Finish the filtered dimension as usual. Its full text condition
// and match validation remain upstream of the second join.
fn independent(
    prepared: &PreparedVortexRelational,
    detail: &Node,
    dimension: &Node,
    second: &ScanSource,
) -> Option<bool> {
    let first = super::probe_domain::scan(dimension, true)?;
    let fact = super::probe_domain::scan(detail, false)?;
    independent_sources(prepared, first, fact, second)
}

fn independent_sources(
    prepared: &PreparedVortexRelational,
    first: &ScanSource,
    fact: &ScanSource,
    second: &ScanSource,
) -> Option<bool> {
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

    independent.then_some(matches!(second, ScanSource::File(_)))
}

// Both join keys must borrow the same signed representation. Resolve
// the output alias back to its source before considering either build.
fn producer<'a>(
    left: &'a Node,
    spec: &'a Spec,
    downstream: &[ProbeRuntimeFilter],
) -> Option<(&'a Node, &'a Node, &'a Spec, &'a str)> {
    if !matches!(spec.kind, Kind::Inner | Kind::Left)
        || (spec.kind == Kind::Left && !downstream.is_empty())
        || spec.condition.is_some()
        || spec.asof.is_some()
        || spec.domains.is_some()
        || spec.left_keys.is_empty()
    {
        return None;
    }
    let single = spec.left_keys.len() == 1;
    if single && spec.kind != Kind::Left {
        return None;
    }
    let NodeKind::Join {
        left: detail,
        right: dimension,
        spec: inner,
    } = &left.kind
    else {
        return None;
    };
    if !(plain(inner, Kind::Inner)
        || (!single && spec.kind == Kind::Left && plain(inner, Kind::LeftSemi)))
        || !matches!(
            column(detail, &inner.left_keys[0])?,
            DType::Primitive(PType::I64, _)
        )
        || !matches!(
            column(dimension, &inner.right_keys[0])?,
            DType::Primitive(PType::I64, _)
        )
        || (!single
            && !dimension
                .fields
                .iter()
                .all(|(_, t)| t.is_int() || matches!(t, DType::Utf8(_))))
    {
        return None;
    }
    Some((detail, dimension, inner, shared_component(inner, spec)?))
}

/// In (A join B on a=b) join C on B.p=C.q, every surviving q
/// must occur in the filtered B.p, even when A never matches that B
/// row. The converse need not hold. Do not substitute the b index.
fn projected<'a>(
    prepared: &PreparedVortexRelational,
    left: &'a Node,
    right: &'a Node,
    outer: &'a Spec,
) -> Option<Earlier<'a>> {
    use super::{join_probe, probe_domain};
    let NodeKind::Join {
        left: detail,
        right: dimension,
        spec: inner,
    } = &left.kind
    else {
        return None;
    };
    if !plain(inner, Kind::Inner) {
        return None;
    }
    let (_, Side::Right, column_name) = inner
        .visible_columns()
        .find(|(name, _, _)| *name == outer.left_keys[0])?
    else {
        return None;
    };
    let target = outer.right_keys[0].as_str();
    if column_name == inner.right_keys[0]
        || !matches!(
            column(dimension, column_name)?,
            DType::Primitive(PType::I64, _)
        )
        || !matches!(column(right, target)?, DType::Primitive(PType::I64, _))
        || !matches!(
            column(detail, &inner.left_keys[0])?,
            DType::Primitive(PType::I64, _)
        )
        || !matches!(
            column(dimension, &inner.right_keys[0])?,
            DType::Primitive(PType::I64, _)
        )
    {
        return None;
    }
    let first = probe_domain::unrestricted(dimension)?;
    let next = probe_domain::unrestricted(right)?;
    if !first.filtered
        || !join_probe::validated_scan(prepared, next.leaf.kind, next.leaf.fields)
        || !right
            .fields
            .iter()
            .all(|(_, t)| join_probe::intake_validated(t))
    {
        return None;
    }
    independent_sources(
        prepared,
        first.source,
        probe_domain::group_input(detail)?,
        next.source,
    )?;
    let rows = probe_domain::extent(prepared, next.source);
    if rows.is_some_and(|n| n < super::ranges::MIN_PARALLEL_ROWS)
        || matches!((probe_domain::extent(prepared, first.source), rows),
            (Some(m), Some(n)) if m > n / 2)
    {
        return None;
    }
    Some(Earlier {
        detail,
        dimension,
        inner,
        target,
        source: Evidence::Projected {
            column: column_name,
            rows,
        },
    })
}

pub(super) fn schedule<'a>(
    prepared: &PreparedVortexRelational,
    left: &'a Node,
    right: &'a Node,
    spec: &'a Spec,
    downstream: &[ProbeRuntimeFilter],
) -> Option<Earlier<'a>> {
    if plain(spec, Kind::Inner) {
        return projected(prepared, left, right, spec);
    }
    let (detail, dimension, inner, target) = producer(left, spec, downstream)?;
    let single = spec.left_keys.len() == 1;
    if !matches!(column(right, target)?, DType::Primitive(PType::I64, _)) {
        return None;
    }
    let mut validate = None;
    let join = spec.kind == Kind::Inner;
    if join {
        if !spec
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
        if independent(
            prepared,
            detail,
            dimension,
            super::probe_domain::scan(right, false)?,
        )? {
            for (name, t) in &right.fields {
                if matches!(t, DType::Decimal(..)) && validate.replace((name.as_str(), t)).is_some()
                {
                    return None;
                }
            }
        }
    } else {
        let (input, groups) = grouped(right, spec)?;
        let held = if single {
            if inner.left_keys[0] != target {
                return None;
            }
            repeated(prepared, detail, dimension, input)?
        } else {
            independent(
                prepared,
                detail,
                dimension,
                super::probe_domain::group_input(input)?,
            )?
        };
        if held {
            for m in &groups.measures {
                if m.decimal_source.is_some() {
                    let name = m.column.as_deref()?;
                    if validate.is_some_and(|(prior, _)| prior != name) {
                        return None;
                    }
                    validate = Some((name, column(input, name)?));
                }
            }
        }
    }
    Some(Earlier {
        detail,
        dimension,
        inner,
        target,
        source: Evidence::Key {
            consumer: if join {
                Target::Join
            } else if single {
                Target::RepeatedGroups
            } else {
                Target::IndependentGroups
            },
            validate,
        },
    })
}

/// A key must come from the exact equality of the first inner or semi join.
/// A same-named payload on either side is insufficient.
fn shared_component<'a>(inner: &Spec, outer: &'a Spec) -> Option<&'a str> {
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
    consumer: Target,
    probe: ProbeRuntimeFilter,
    validate: Option<(String, DType)>,
}

impl Filter {
    /// Only a shared, unfiltered key on two scans of the same input can
    /// restrict the recorded population. Grouping still precedes fanout.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn restrict_replay(
        &self,
        prepared: &PreparedVortexRelational,
        input: &Node,
        metrics: &super::Metrics<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.consumer == Target::RepeatedGroups
            && self.validate.is_none()
            && let Some(Source::Batch(index)) = source(prepared, input, false)
            && let Some(reader) = metrics.input
        {
            reader.with_execution(&mut |execution| {
                execution.restrict_replay(index, &self.probe, context)
            })?;
        }
        Ok(())
    }

    pub(super) fn for_join(&self) -> bool {
        self.consumer == Target::Join
    }
}

pub(super) enum Restriction {
    Retained(ProbeRuntimeFilter),
    Checked(Filter),
}

impl Restriction {
    /// A key from a different field can only compact a retained table.
    /// It cannot discharge a scan predicate or replace input validation.
    pub(super) fn for_build(
        restriction: Option<&Self>,
    ) -> (Option<&Filter>, Option<&ProbeRuntimeFilter>) {
        match restriction {
            Some(Self::Retained(filter)) => (None, Some(filter)),
            Some(Self::Checked(domain)) => (Some(domain), None),
            None => (None, None),
        }
    }
}

impl Earlier<'_> {
    pub(super) fn needs_key_filter(&self) -> bool {
        matches!(self.source, Evidence::Key { .. })
    }

    pub(super) fn bind(
        &self,
        build: &super::native_relational_join::Join<'_>,
        filters: &[ProbeRuntimeFilter],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Restriction>> {
        match self.source {
            Evidence::Projected { column, rows } => Ok(build
                .projected_filter(column, self.target, rows, context)?
                .map(Restriction::Retained)),
            Evidence::Key { consumer, validate } => Ok(self
                .checked(filters, consumer, validate)
                .map(Restriction::Checked)),
        }
    }

    fn checked(
        &self,
        filters: &[ProbeRuntimeFilter],
        consumer: Target,
        validate: Option<(&str, &DType)>,
    ) -> Option<Filter> {
        let [probe] = filters else {
            return None;
        };
        if probe.probe_columns != self.inner.left_keys
            || (!probe.empty_build && probe.membership.is_none())
            || !probe.selective_for_build()
        {
            return None;
        }
        Some(Filter {
            consumer,
            probe: if probe.probe_columns[0] == self.target {
                probe.clone()
            } else {
                probe.with_columns(vec![self.target.to_owned()])
            },
            validate: validate.map(|(name, t)| (name.to_owned(), t.clone())),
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
        if domain.for_join() {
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
