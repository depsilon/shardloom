//! Only exact, type-compatible primitive facts can exclude source regions.
use super::{ArrowReaderMetadata, DataType, PredicateExpr};
use parquet::file::statistics::Statistics;
use shardloom_core::{
    PredicateProof, SegmentStats, StatValue, StatisticsExactness, prove_predicate_from_stats,
};

/// Table field IDs and physical names have already been resolved by the
/// snapshot owner. A missing table proof must never consult names or Hive paths.
#[derive(Clone, Copy)]
pub(super) enum Mapping<'a> {
    File(&'a [(String, Option<String>)]),
    Table(&'a super::generic::FileMapping),
}

/// Exclusion needs a disproof for each consumer. Predicates, virtual
/// fields and trusted complete facts have the same meaning for every
/// physical region, irrespective of its directory and encoding.
#[derive(Clone, Copy)]
pub(super) struct Region<'a> {
    pub(super) facts: super::generic::HeldFacts<'a>,
    pub(super) physical: &'a arrow_schema::Schema,
    pub(super) logical: &'a arrow_schema::Schema,
    pub(super) mapping: Mapping<'a>,
}

impl super::LocalColumnarSource {
    pub(super) fn exclusion(&self, index: usize, projection: &[usize]) -> Option<Region<'_>> {
        let file = &self.files[index];
        let mapping = match &self.table {
            Some(_) => Mapping::Table(self.table_mapping(index, projection)?),
            None => Mapping::File(&self.collection.files[index].partitions),
        };
        Some(Region {
            facts: file.held_facts()?,
            physical: &file.schema,
            logical: &self.schema,
            mapping,
        })
    }
}

impl super::generic::Reader {
    /// The bound order is shared by every decoder. A prefix is defined over
    /// source rows, so runtime predicates cannot move its endpoint.
    pub(super) fn next_selected_group(
        &mut self,
        prepared: &super::PreparedColumnarSource,
        cancellation: &super::CancellationToken,
    ) -> super::Result<Option<super::SourceGroup>> {
        while self.next_group < self.group_end {
            let Some(&group) = prepared.row_groups.get(self.next_group) else {
                break;
            };
            cancellation.check()?;
            self.next_group += 1;
            if prepared.max_rows.is_none()
                && (self.mandatory_predicate.is_some() || self.runtime_predicate.is_some())
                && let Some(region) = prepared.source.exclusion(group.file, &prepared.projection)
                && (self
                    .mandatory_predicate
                    .as_ref()
                    .is_some_and(|(p, _)| region.excluded(group, p))
                    || self
                        .runtime_predicate
                        .as_ref()
                        .is_some_and(|p| region.excluded(group, p)))
            {
                self.row_groups_pruned += 1;
                continue;
            }
            return Ok(Some(group));
        }
        Ok(None)
    }
}

impl Region<'_> {
    pub(super) fn excluded(self, group: super::SourceGroup, predicate: &PredicateExpr) -> bool {
        match predicate {
            PredicateExpr::AlwaysFalse => true,
            PredicateExpr::And(children) => {
                children.iter().any(|child| self.excluded(group, child))
            }
            _ => predicate
                .column()
                .and_then(|column| self.field(group, column.as_str()))
                .is_some_and(|stats| excluded_by_stats(predicate, &stats)),
        }
    }

    fn field(self, group: super::SourceGroup, name: &str) -> Option<SegmentStats> {
        match self.mapping {
            Mapping::Table(file) => {
                let index = self.logical.index_of(name).ok()?;
                constant_stats(file.constant(index)?, group.rows)
            }
            Mapping::File(partitions) => {
                mapped_stats(name, self.physical, self.logical, partitions, group.rows).or_else(
                    || {
                        self.facts
                            .stats(group.index, self.physical, name, group.rows)
                    },
                )
            }
        }
    }
}

/// Read exactly one projected leaf. Nested or uncertain roots cannot
/// prove a value bound, and no auxiliary leaf list is needed.
pub(super) fn chunk_stats(
    metadata: &ArrowReaderMetadata,
    group: usize,
    name: &str,
    rows: u64,
) -> Option<SegmentStats> {
    let index = metadata.schema().index_of(name).ok()?;
    let descriptor = metadata.parquet_schema();
    let mut leaves =
        (0..descriptor.num_columns()).filter(|&leaf| descriptor.get_column_root_idx(leaf) == index);
    let leaf = leaves.next()?;
    if leaves.next().is_some() || descriptor.column(leaf).max_rep_level() != 0 {
        return None;
    }
    let field = metadata.schema().field(index);
    if !matches!(
        field.data_type(),
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    ) {
        return None;
    }

    let statistics = metadata
        .metadata()
        .row_group(group)
        .column(leaf)
        .statistics()?;
    let mut stats = SegmentStats::with_row_count(rows);
    stats.null_count = statistics.null_count_opt();
    stats.exactness = StatisticsExactness::Exact;
    if !statistics.is_min_max_deprecated() && statistics.min_is_exact() && statistics.max_is_exact()
    {
        (stats.min_value, stats.max_value) = bounds(statistics, field.data_type());
    }
    Some(stats)
}

fn constant_stats(value: &shardloom_core::ScalarValue, rows: u64) -> Option<SegmentStats> {
    use shardloom_core::ScalarValue;
    let mut stats = SegmentStats::with_row_count(rows);
    stats.exactness = StatisticsExactness::Exact;
    stats.null_count = Some(if value.is_null() { rows } else { 0 });
    if !value.is_null() {
        // Keep both bounds within the existing 4 KiB per-field demand grant.
        match value {
            ScalarValue::Int64(_) | ScalarValue::Boolean(_) => {}
            ScalarValue::Utf8(text) if text.len() <= 1024 => {}
            _ => return None,
        }
        stats.min_value = Some(crate::query_primitive::primitive_scalar_literal(value).ok()?);
        stats.max_value.clone_from(&stats.min_value);
    }
    Some(stats)
}

pub(super) fn mapped_stats(
    column: &str,
    physical: &arrow_schema::Schema,
    logical: &arrow_schema::Schema,
    partitions: &[(String, Option<String>)],
    rows: u64,
) -> Option<SegmentStats> {
    let mut stats = SegmentStats::with_row_count(rows);
    stats.exactness = StatisticsExactness::Exact;
    if let Some((_, value)) = partitions.iter().find(|(name, _)| name == column) {
        stats.null_count = Some(if value.is_some() { 0 } else { rows });
        stats.min_value = value.clone().map(StatValue::Utf8);
        stats.max_value.clone_from(&stats.min_value);
    } else if physical.index_of(column).is_err()
        && logical
            .field_with_name(column)
            .is_ok_and(arrow_schema::Field::is_nullable)
    {
        stats.null_count = Some(rows);
    } else {
        return None;
    }
    Some(stats)
}

pub(super) fn excluded_by_stats(predicate: &PredicateExpr, stats: &SegmentStats) -> bool {
    // SQL comparisons cannot select null rows, including typed-null missing
    // fields and the admitted Hive null partition. No invented min/max is used.
    if let PredicateExpr::Compare { column, .. } = predicate
        && matches!(
            prove_predicate_from_stats(
                &PredicateExpr::IsNotNull {
                    column: column.clone()
                },
                stats,
            ),
            PredicateProof::AlwaysFalse { .. }
        )
    {
        return true;
    }
    matches!(
        prove_predicate_from_stats(predicate, stats),
        PredicateProof::AlwaysFalse { .. }
    )
}

/// Parquet supplies no sum. Equal, exact extrema and a present null count
/// determine a group's sum without decoding a constant plain or dictionary page.
pub(super) fn integer_facts(
    metadata: &ArrowReaderMetadata,
    field: &arrow_schema::Field,
    needs_sum: bool,
    cancellation: &shardloom_exec::compute_pool::CancellationToken,
) -> shardloom_core::Result<Option<super::IntegerFacts>> {
    let Ok(root) = metadata.schema().index_of(field.name()) else {
        return Ok(None);
    };
    let descriptor = metadata.parquet_schema();
    let mut leaves =
        (0..descriptor.num_columns()).filter(|&leaf| descriptor.get_column_root_idx(leaf) == root);
    let Some(leaf) = leaves.next() else {
        return Ok(None);
    };
    if leaves.next().is_some() || descriptor.column(leaf).max_rep_level() != 0 {
        return Ok(None);
    }
    let mut total = super::IntegerFacts::default();
    for group in metadata.metadata().row_groups() {
        cancellation.check()?;
        let chunk = group.column(leaf);
        let Some(stats) = chunk.statistics() else {
            return Ok(None);
        };
        let Ok(rows) = u64::try_from(group.num_rows()) else {
            return Ok(None);
        };
        let Some(count) = stats.null_count_opt().and_then(|n| rows.checked_sub(n)) else {
            return Ok(None);
        };
        if chunk.num_values() != group.num_rows() {
            return Ok(None);
        }
        let range = match bounds(stats, field.data_type()) {
            (Some(StatValue::Int64(lo)), Some(StatValue::Int64(hi)))
                if !stats.is_min_max_deprecated()
                    && stats.min_is_exact()
                    && stats.max_is_exact() =>
            {
                Some((lo, hi))
            }
            (None, None) if count == 0 => None,
            _ => return Ok(None),
        };
        let Some(part) = super::IntegerFacts::checked(field, rows, count, range, None) else {
            return Ok(None);
        };
        if (needs_sum && part.sum.is_none()) || total.merge(part).is_none() {
            return Ok(None);
        }
    }
    Ok(Some(total))
}

fn bounds(statistics: &Statistics, dtype: &DataType) -> (Option<StatValue>, Option<StatValue>) {
    match (statistics, dtype) {
        (Statistics::Boolean(s), DataType::Boolean) => (
            s.min_opt().copied().map(StatValue::Boolean),
            s.max_opt().copied().map(StatValue::Boolean),
        ),
        // Arrow Date32 and Parquet DATE both count signed epoch days.
        // Require a complete ordered interval before using either bound.
        (Statistics::Int32(s), DataType::Date32) => match (s.min_opt(), s.max_opt()) {
            (Some(&lo), Some(&hi)) if lo <= hi => (
                Some(StatValue::Int64(i64::from(lo))),
                Some(StatValue::Int64(i64::from(hi))),
            ),
            _ => (None, None),
        },
        (Statistics::Int32(s), DataType::Int8 | DataType::Int16 | DataType::Int32) => (
            s.min_opt().map(|&n| StatValue::Int64(i64::from(n))),
            s.max_opt().map(|&n| StatValue::Int64(i64::from(n))),
        ),
        (Statistics::Int64(s), DataType::Int64) => (
            s.min_opt().copied().map(StatValue::Int64),
            s.max_opt().copied().map(StatValue::Int64),
        ),
        (Statistics::Int32(s), DataType::UInt8 | DataType::UInt16 | DataType::UInt32) => (
            s.min_opt()
                .map(|&n| StatValue::UInt64(u64::from(u32::from_ne_bytes(n.to_ne_bytes())))),
            s.max_opt()
                .map(|&n| StatValue::UInt64(u64::from(u32::from_ne_bytes(n.to_ne_bytes())))),
        ),
        (Statistics::Int64(s), DataType::UInt64) => (
            s.min_opt()
                .map(|&n| StatValue::UInt64(u64::from_ne_bytes(n.to_ne_bytes()))),
            s.max_opt()
                .map(|&n| StatValue::UInt64(u64::from_ne_bytes(n.to_ne_bytes()))),
        ),
        (Statistics::ByteArray(s), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => (
            s.min_opt()
                .and_then(|v| std::str::from_utf8(v.data()).ok())
                .map(|v| StatValue::Utf8(v.to_owned())),
            s.max_opt()
                .and_then(|v| std::str::from_utf8(v.data()).ok())
                .map(|v| StatValue::Utf8(v.to_owned())),
        ),
        _ => (None, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_core::{ColumnRef, ComparisonOp, ScalarValue};

    #[test]
    fn singleton_proofs_are_typed_and_bounded() {
        let not_equal = |value| PredicateExpr::Compare {
            column: ColumnRef::new("partition").unwrap(),
            op: ComparisonOp::NotEq,
            value,
        };
        let stats = constant_stats(&ScalarValue::Int64(i64::MIN), 3).unwrap();
        assert!(excluded_by_stats(
            &not_equal(StatValue::Int64(i64::MIN)),
            &stats
        ));
        assert!(!excluded_by_stats(
            &not_equal(StatValue::Int64(i64::MAX)),
            &stats
        ));
        let flag = constant_stats(&ScalarValue::Boolean(true), 3).unwrap();
        assert!(excluded_by_stats(
            &not_equal(StatValue::Boolean(true)),
            &flag
        ));
        assert!(constant_stats(&ScalarValue::Float64(0.0), 3).is_none());
        assert!(constant_stats(&ScalarValue::Utf8("x".repeat(1024)), 3).is_some());
        assert!(constant_stats(&ScalarValue::Utf8("x".repeat(1025)), 3).is_none());
    }
}
