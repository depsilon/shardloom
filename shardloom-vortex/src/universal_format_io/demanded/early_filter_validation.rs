//! Price the complete retained selection before splitting validation from late reads.

use super::super::{ProjectionMask, batch_work};
use super::{
    DataType, EarlyFilterPlan, FloatPolicy, NativeExecutionContext, PreparedColumnarSource,
    SourceGroup,
};

/// A validation field joins the filter read only when both physical schemas
/// describe the same admitted leaf. Its values never participate in the mask.
/// Its full native intake must succeed before any selection can drop a row.
pub(super) fn needs_validation(
    physical: &arrow_schema::Field,
    decoded: &arrow_schema::Field,
    policy: FloatPolicy,
) -> bool {
    physical == decoded
        && physical.metadata().is_empty()
        && crate::native_payload_schema::arrow_field_metadata_admitted(physical)
        && match physical.data_type() {
            DataType::Decimal128(precision, scale) => {
                (1..=38).contains(precision) && *scale >= 0 && scale.unsigned_abs() <= *precision
            }
            DataType::Float32 | DataType::Float64 => policy == FloatPolicy::Strict,
            _ => false,
        }
}

/// Compare the late payload with the values we must validate and retain.
/// Do not pay for splitting a narrow projection unless a point predicate
/// or a selective sealed probe makes a sparse result plausible. These
/// signals are cost hints only, never proofs that rows can be excluded.
pub(super) fn worthwhile(
    validation_fields: usize,
    payload_fields: usize,
    mandatory: Option<&shardloom_core::PredicateExpr>,
    runtime: Option<&shardloom_core::PredicateExpr>,
    probes: &[super::ProbeRuntimeFilter],
) -> bool {
    use shardloom_core::{ComparisonOp, PredicateExpr};
    validation_fields == 0
        || payload_fields > validation_fields
        || [mandatory, runtime].into_iter().flatten().any(|expr| {
            matches!(
                expr,
                PredicateExpr::Compare {
                    op: ComparisonOp::Eq,
                    ..
                } | PredicateExpr::InList { negated: false, .. }
            )
        })
        || probes
            .iter()
            .any(super::ProbeRuntimeFilter::selective_for_build)
}

impl EarlyFilterPlan {
    /// When a checked field accompanies the keys, the staged owner can retain
    /// a full group before the payload decoder is opened. Decline up front if
    /// the mixed read would crowd out ordinary decoder or composition work.
    /// The actual buffers still require their normal leases.
    pub(in crate::universal_format_io::demanded) fn fits(
        &self,
        prepared: &PreparedColumnarSource,
        group: SourceGroup,
        context: &NativeExecutionContext<'_>,
    ) -> bool {
        if self.validation_fields == 0 {
            return true;
        }
        let grant = context.memory().snapshot();
        self.mixed_overlap(prepared, group).is_some_and(|required| {
            required <= grant.limit_bytes.saturating_sub(grant.reserved_bytes)
        })
    }

    fn mixed_overlap(&self, prepared: &PreparedColumnarSource, group: SourceGroup) -> Option<u64> {
        let file = prepared.source.parquet_file(group.file);
        let metadata = file.encoded_metadata.unwrap_or(file.metadata);
        let physical = metadata.metadata().row_group(group.index);
        let mask = ProjectionMask::roots(
            metadata.parquet_schema(),
            self.key_indices
                .iter()
                .chain(&self.payload_indices)
                .copied(),
        );
        let workspace = batch_work::parquet_workspace(physical, &mask).ok()?;
        let compressed = physical
            .columns()
            .iter()
            .enumerate()
            .filter(|(index, _)| mask.leaf_included(*index))
            .try_fold(0_u64, |sum, (_, col)| {
                sum.checked_add(u64::try_from(col.compressed_size()).ok()?)
            })?;
        let estimate = |columns: &[usize], rows: u64| {
            let cost = batch_work::projected_cost(metadata.schema(), columns, None, &[]).ok()?;
            cost.bytes_per_unit
                .checked_mul(rows)?
                .checked_add(cost.fixed_bytes)
        };
        let keys = estimate(&self.key_indices, group.rows)?;
        let delivery = estimate(
            &prepared.projection,
            group.rows.min(batch_work::MAX_ROWS as u64),
        )?;
        workspace
            .checked_add(compressed)?
            .checked_add(keys)?
            .checked_add(delivery)
    }
}
