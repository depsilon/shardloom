// SPDX-License-Identifier: Apache-2.0
//! A membership build can supply the exact contribution to a later SUM.
//! One grouped row per non-NULL join key replaces the second detail read.
//! Keep the outer grouping: two matching probe rows must add the total twice.

use super::super::{
    PipelineKind,
    group_domain::{column, plain, whole_scan},
    native_relational_aggregate::{Function, Program},
    native_relational_expression::Kind,
};
use super::{
    Binder, DType, JoinKind, Node, NodeKind, PType, Result, ScanSource, Side, SourceIndex,
};
use vortex::array::dtype::DecimalDType;

fn index(node: &Node) -> Option<SourceIndex> {
    let source = whole_scan(node, false)?;
    if !matches!(
        &node.kind,
        NodeKind::Scan {
            predicate: None,
            ..
        }
    ) {
        return None;
    }
    match source {
        ScanSource::File(i) => Some(SourceIndex::File(*i)),
        ScanSource::Batch { index, .. } => Some(SourceIndex::Batch(*index)),
        ScanSource::Memory(_) => None,
        #[cfg(feature = "vortex-write")]
        ScanSource::OwnedArray { .. } => None,
    }
}

fn sum(program: &Program) -> Option<(&str, DecimalDType)> {
    let [m] = program.plain_measures()?.measures.as_slice() else {
        return None;
    };
    let input = m.decimal_source?;
    // A complete u64 population of 18-digit coefficients fits in 38
    // digits. Rounding, distinctness and conditional measures do not
    // commute with this transformation. An integer SUM returns a float.
    if m.function != Function::Sum
        || m.filter_column.is_some()
        || m.decimal_output.is_some()
        || input.precision() > 18
        || input.scale() < 0
        || !program.mergeable
        || program.groups.is_empty()
    {
        return None;
    }
    Some((m.column.as_deref()?, input))
}

fn key_projection(
    exprs: &[crate::local_primitives::native_relational_expression::Expression],
) -> Option<&str> {
    let [expr] = exprs else { return None };
    let Kind::Column(name) = &expr.kind else {
        return None;
    };
    Some(name)
}

// Both streamed and nested declarations can project away the total.
// Only drop that projection. Leave the original predicate on its owner.
fn completed<'a>(node: &'a Node, name: &str) -> Option<(&'a Node, &'a Program)> {
    if !matches!(node.fields.as_slice(),[(field,_)] if field == name) {
        return None;
    }
    let (key, filter, groups) = match &node.kind {
        NodeKind::Project { input, expressions } => {
            let NodeKind::Filter { input, predicate } = &input.kind else {
                return None;
            };
            (key_projection(expressions)?, predicate, input)
        }
        NodeKind::Pipeline { input, stages } => {
            let [filter, project] = stages.as_slice() else {
                return None;
            };
            let (PipelineKind::Filter(predicate), PipelineKind::Project(expressions)) =
                (&filter.kind, &project.kind)
            else {
                return None;
            };
            (key_projection(expressions)?, predicate, input)
        }
        _ => return None,
    };
    let NodeKind::Aggregate {
        input,
        spec,
        expansion: None,
        count_partial: false,
        ..
    } = &groups.kind
    else {
        return None;
    };
    if !filter.is_infallible_for_join_pushdown(true)
        || spec.prefix.is_some()
        || !matches!(spec.groups.as_ref(),[(k, DType::Primitive(PType::I64, _))] if k==key)
        || spec.fields.first()?.0 != key
        || spec.fields.len() != 2
        || groups.fields != spec.fields
    {
        return None;
    }
    Some((input, spec))
}

struct Reuse {
    source: SourceIndex,
    nested: bool,
    partial: DecimalDType,
}

fn probe_owner(node: &Node, fact: SourceIndex) -> Option<()> {
    match &node.kind {
        NodeKind::Scan { .. } => (index(node)? != fact).then_some(()),
        NodeKind::Join { left, right, spec } if plain(spec, JoinKind::Inner) => {
            (index(left)? != fact && index(right)? != fact).then_some(())
        }
        _ => None,
    }
}

impl Reuse {
    fn prove(input: &Node, program: &Program) -> Option<Self> {
        let NodeKind::Join {
            left,
            right,
            spec: join,
        } = &input.kind
        else {
            return None;
        };
        if !plain(join, JoinKind::Inner) || join.retained.is_some() {
            return None;
        }
        let (amount, dtype) = sum(program)?;
        let (last, fields) = input.fields.split_last()?;
        if fields != left.fields
            || last.0 != amount
            || program.groups.iter().any(|(k, _)| k == amount)
            || join.columns.len() != input.fields.len()
            || !join
                .columns
                .iter()
                .zip(fields)
                .all(|((s, n), (k, _))| *s == Side::Left && n == k)
            || !matches!(
                column(left, &join.left_keys[0])?,
                DType::Primitive(PType::I64, _)
            )
        {
            return None;
        }
        let (Side::Right, detail) = join.columns.last()? else {
            return None;
        };
        let source = index(right)?;
        let (membership, key, nested) = match &left.kind {
            NodeKind::Join {
                left: peer,
                right: member,
                spec,
            } if plain(spec, JoinKind::Inner) => {
                let (_, Side::Right, k) = spec
                    .visible_columns()
                    .find(|(k, _, _)| *k == join.left_keys[0])?
                else {
                    return None;
                };
                if spec.retained.is_some()
                    || index(peer)? == source
                    || member.fields.iter().any(|(k, _)| k == amount)
                {
                    return None;
                }
                (member.as_ref(), k, true)
            }
            _ => (left.as_ref(), join.left_keys[0].as_str(), false),
        };
        let NodeKind::Join {
            left: probe,
            right: build,
            spec: semi,
        } = &membership.kind
        else {
            return None;
        };
        if !plain(semi, JoinKind::LeftSemi)
            || semi.left_keys[0] != key
            || semi.retained.is_some()
            || semi.fields != membership.fields
            || !semi
                .visible_columns()
                .any(|(n, s, c)| n == key && s == Side::Left && c == key)
        {
            return None;
        }
        probe_owner(probe, source)?;
        let (original, groups) = completed(build, &semi.right_keys[0])?;
        let (value, original_type) = sum(groups)?;
        // Same descriptor, generation, extent, projection and validation.
        // A third reference to this source cannot occur in the proved tree.
        if source != index(original)?
            || original.fields.len() != 2
            || original.fields != right.fields
            || groups.group_names[0] != join.right_keys[0]
            || value != detail
            || original_type != dtype
            || groups.measures[0].dtype != program.measures[0].dtype
            || groups.fields.iter().any(|(n, _)| n.len() > 256)
        {
            return None;
        }
        let DType::Decimal(partial, _) = groups.fields[1].1 else {
            return None;
        };
        Some(Self {
            source,
            nested,
            partial,
        })
    }
}

// The ordinary SUM consumes the original coefficient for every duplicate
// probe. All-NULL detail groups still join, with a NULL contribution.
// Preserve all declared fields outside the removed detail projection.
fn attach(member: &mut Node, name: &str, dtype: &DType) {
    let NodeKind::Join {
        right: build, spec, ..
    } = &mut member.kind
    else {
        unreachable!()
    };
    let kind = std::mem::replace(&mut build.kind, NodeKind::Unadmitted);
    **build = match kind {
        NodeKind::Project { input, .. } => *input,
        NodeKind::Pipeline { input, mut stages } => {
            let PipelineKind::Filter(predicate) = stages.remove(0).kind else {
                unreachable!()
            };
            Node {
                fields: input.fields.clone(),
                kind: NodeKind::Filter { input, predicate },
            }
        }
        _ => unreachable!(),
    };
    spec.kind = JoinKind::Inner;
    spec.right_keys[0].clone_from(&build.fields[0].0);
    spec.right_key_fields.clear();
    spec.columns.push((Side::Right, build.fields[1].0.clone()));
    spec.fields.push((name.to_owned(), dtype.clone()));
    member.fields.push((name.to_owned(), dtype.clone()));
}

impl Binder<'_> {
    /// A checked upper bound ensures that changing the granularity of
    /// additions cannot mask a row-count overflow in either reduction.
    /// Unknown sizes retain the original plan.
    fn contribution_bound(&mut self, probe: &Node, rows: u64) -> Result<Option<u64>> {
        if let NodeKind::Join { left, right, spec } = &probe.kind {
            if spec.kind == JoinKind::LeftSemi {
                return self.contribution_bound(left, rows);
            }
            let Some(n) = self.contribution_bound(left, rows)? else {
                return Ok(None);
            };
            return self.contribution_bound(right, n);
        }
        let bound = match index(probe) {
            Some(SourceIndex::File(i)) => self.sources.values[i].file().row_count(),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Some(SourceIndex::Batch(i)) => {
                let input = &mut self.batch_sources.values[i];
                if !input.usage.admits_independent_read() {
                    return Ok(None);
                }
                let Some(source) = &mut input.local else {
                    return Ok(None);
                };
                let Some(n) = source.hold_complete_extent(self.session, &self.cancellation)? else {
                    return Ok(None);
                };
                n
            }
            _ => return Ok(None),
        };
        Ok(rows.checked_mul(bound))
    }

    pub(super) fn share_completed_sum(&mut self, consumer: &mut Node) -> Result<bool> {
        let NodeKind::Aggregate {
            input,
            spec,
            count_partial: false,
            expansion: None,
            ..
        } = &mut consumer.kind
        else {
            return Ok(false);
        };
        let Some(reuse) = Reuse::prove(input, spec) else {
            return Ok(false);
        };
        if self.projection_scope(input).is_none() {
            return Ok(false);
        }
        let Some((rows, single)) = self.shared_extent(reuse.source)? else {
            return Ok(false);
        };
        let NodeKind::Join { left, .. } = &input.kind else {
            unreachable!()
        };
        // With an intervening join the membership result can be a build
        // input itself. Charge its payload at the probe's full extent,
        // even when many probes refer to a single group.
        let additional = match &left.kind {
            NodeKind::Join {
                left: peer,
                right: member,
                ..
            } if reuse.nested => {
                let Some(probes) = self.contribution_bound(member, 1)? else {
                    return Ok(false);
                };
                let Some(matches) = rows.checked_mul(probes) else {
                    return Ok(false);
                };
                if self.contribution_bound(peer, matches)?.is_none() {
                    return Ok(false);
                }
                rows.max(probes)
            }
            _ if self.contribution_bound(left, rows)?.is_some() => rows,
            _ => return Ok(false),
        };
        let amount = &input.fields.last().expect("proved terminal measure").0;
        let dtype = spec.measures[0].dtype.clone();
        // Two existing join owners can gain one fixed-width payload. No
        // new aggregate, state directory or source is allocated.
        let headroom = self.session.memory().snapshot();
        let available = headroom.limit_bytes.saturating_sub(headroom.reserved_bytes);
        let metadata = (amount.len() as u64)
            .saturating_mul(16)
            .saturating_add(32768);
        if additional.saturating_mul(64).saturating_add(metadata) > available / 2 {
            return Ok(false);
        }
        let Some(mut credit) = self.session.memory().try_reserve(metadata)? else {
            return Ok(false);
        };
        if !spec.rebind_partial_sum(reuse.partial) {
            return Ok(false);
        }
        self.metadata.absorb(&mut credit)?;
        let NodeKind::Join { mut left, .. } =
            std::mem::replace(&mut input.kind, NodeKind::Unadmitted)
        else {
            unreachable!()
        };
        if reuse.nested {
            let NodeKind::Join {
                right: member,
                spec: join,
                ..
            } = &mut left.kind
            else {
                unreachable!()
            };
            attach(member, amount, &dtype);
            join.columns.push((Side::Right, amount.clone()));
            join.fields.push((amount.clone(), dtype.clone()));
            left.fields.push((amount.clone(), dtype.clone()));
        } else {
            attach(&mut left, amount, &dtype);
        }
        *input = left;
        if let Some((i, usage)) = single {
            self.batch_sources.values[i].usage = usage;
        } else if let SourceIndex::File(i) = reuse.source {
            self.repeated_files.retain(|&slot| slot != i);
            self.bound_file_scans -= 1;
        }
        Ok(true)
    }
}
