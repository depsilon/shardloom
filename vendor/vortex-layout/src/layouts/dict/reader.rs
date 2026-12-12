// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::ops::BitAnd;
use std::ops::Range;
use std::sync::Arc;
use std::sync::OnceLock;

use futures::FutureExt;
use futures::TryFutureExt;
use futures::future::BoxFuture;
use futures::try_join;
use vortex_array::ArrayRef;
use vortex_array::IntoArray;
use vortex_array::MaskFuture;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::DictArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::dtype::FieldMask;
use vortex_array::dtype::Nullability;
use vortex_array::expr::BoundExpression;
use vortex_array::expr::ExactBoundExpr;
use vortex_array::expr::bound::pack as bound_pack;
use vortex_array::expr::root;
use vortex_array::optimizer::ArrayOptimizer;
use vortex_array::scalar_fn::is_negative_cost;
use vortex_error::VortexError;
use vortex_error::VortexExpect;
use vortex_error::VortexResult;
use vortex_expr::direct_bound_annotations;
use vortex_expr::label_bound_tree;
use vortex_expr::transform::partition_bound_annotations;
use vortex_mask::Mask;
use vortex_session::VortexSession;
use vortex_utils::aliases::dash_map::DashMap;

use super::DictLayout;
use crate::LayoutReader;
use crate::LayoutReaderRef;
use crate::RowSplits;
use crate::SplitRange;
use crate::arrays::shared::Shared;
use crate::layouts::SharedArrayFuture;
use crate::segments::SegmentSource;

pub struct DictReader {
    layout: DictLayout,
    name: Arc<str>,
    session: VortexSession,
    storage_allocator: Option<vortex_array::memory::HostAllocatorRef>,

    /// Length of the values array
    values_len: usize,
    /// Cached dict values array
    values_array: OnceLock<SharedArrayFuture>,
    /// Cache of expression evaluation results on the values array by expression
    values_evals: DashMap<ExactBoundExpr, SharedArrayFuture>,

    values: LayoutReaderRef,
    codes: LayoutReaderRef,
}

impl DictReader {
    pub(super) fn try_new(
        layout: DictLayout,
        name: Arc<str>,
        segment_source: Arc<dyn SegmentSource>,
        session: VortexSession,
        ctx: crate::LayoutReaderContext,
    ) -> VortexResult<Self> {
        let storage_allocator = ctx.explicit_storage_allocator().cloned();
        let values_layout = layout
            .slot(0)?
            .vortex_expect("DictLayout always has a values child");
        let codes_layout = layout
            .slot(1)?
            .vortex_expect("DictLayout always has a codes child");
        let values_segment_source = match &storage_allocator {
            Some(allocator) => crate::segments::StorageAllocatedSegmentSource::wrap(
                Arc::clone(&segment_source),
                Arc::clone(allocator),
            ),
            None => Arc::clone(&segment_source),
        };
        let values_len = usize::try_from(values_layout.row_count())?;
        let values = values_layout.new_reader(
            format!("{name}.values").into(),
            values_segment_source,
            &session,
            &ctx,
        )?;
        let codes = codes_layout.new_reader(
            format!("{name}.codes").into(),
            segment_source,
            &session,
            &ctx,
        )?;

        Ok(Self {
            layout,
            name,
            session,
            storage_allocator,
            values_len,
            values_array: Default::default(),
            values_evals: DashMap::with_hasher_and_shard_amount(Default::default(), 8),
            values,
            codes,
        })
    }

    // Only the live codes may feed an expression that could fail. Restrict
    // before applying any scalar function, including a fallible descendant
    // of a comparison. The retained domain itself stays in its native layout.
    fn evaluate_selected(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<BoxFuture<'static, VortexResult<ArrayRef>>> {
        let identity = root().bind(self.codes.dtype())?;
        let live = self
            .codes
            .projection_evaluation(row_range, &identity, mask)?;
        let domain = self.values_array();
        let expr = expr.clone();
        Ok(async move {
            let codes = live.await?;
            if codes.is_empty() {
                return Ok(vortex_array::Canonical::empty(expr.dtype()).into_array());
            }
            let selected = domain.await.map_err(VortexError::from)?.take(codes)?;
            selected.apply_bound(&expr)
        }
        .boxed())
    }

    fn values_array(&self) -> SharedArrayFuture {
        // We capture the name, so it may be wrong if we re-use the same reader within multiple
        // different parent readers. But that's rare...
        let values_len = self.values_len;
        let storage_allocator = self.storage_allocator.clone();
        let root = root()
            .bind(self.values.dtype())
            .vortex_expect("root must bind against the dictionary values dtype");
        self.values_array
            .get_or_init(move || {
                self.values
                    .projection_evaluation(
                        &(0..values_len as u64),
                        &root,
                        MaskFuture::new_true(values_len),
                    )
                    .vortex_expect("must construct dict values array evaluation")
                    .map_err(Arc::new)
                    .map(move |array| {
                        Ok(Shared::with_storage_allocator(array?, storage_allocator).into_array())
                    })
                    .boxed()
                    .shared()
            })
            .clone()
    }

    // This is the dict values array without canonicalization, if not already canonical
    fn values_array_uncanonical(&self) -> SharedArrayFuture {
        // We capture the name, so it may be wrong if we re-use the same reader within multiple
        // different parent readers. But that's rare...
        let values_len = self.values_len;
        let root = root()
            .bind(self.values.dtype())
            .vortex_expect("root must bind against the dictionary values dtype");
        self.values_array.get().cloned().unwrap_or_else(|| {
            self.values
                .projection_evaluation(
                    &(0..values_len as u64),
                    &root,
                    MaskFuture::new_true(values_len),
                )
                .vortex_expect("must construct dict values array evaluation")
                .map_err(Arc::new)
                .boxed()
                .shared()
        })
    }

    fn values_eval(&self, expr: BoundExpression) -> SharedArrayFuture {
        // The filter checks the whole expression for fallibility and the code
        // stream for nullability before sharing a value-domain evaluation.

        let key = ExactBoundExpr(expr.clone());

        // Check cache first with read-only lock
        if let Some(fut) = self.values_evals.get(&key) {
            return fut.clone();
        }

        let storage_allocator = self.storage_allocator.clone();
        self.values_evals
            .entry(key)
            .or_insert_with(|| {
                self.values_array_uncanonical()
                    .map(move |array| {
                        let array = array?.apply_bound(&expr)?;
                        Ok(Shared::with_storage_allocator(array, storage_allocator).into_array())
                    })
                    .boxed()
                    .shared()
            })
            .clone()
    }
}

// On expression pushdown, "inner" is packed as field with this name.
// "outer" expects this name as input.
const PUSHDOWN_ANNOTATION: &str = "";

/// Split expression into two parts:
///
/// left is the outer part that we want to apply to array after canonicalizing.
/// right is the optional inner part that we want to apply to array before
/// canonicalizing.
///
/// We want to push to the array only if the expression has a negative cost, is infallible, and is
/// strict. Strictness ensures dictionary null codes still force a null result after pushdown.
fn split_expression_for_pushdown(
    expr: &BoundExpression,
) -> VortexResult<(BoundExpression, Option<BoundExpression>)> {
    let references_root =
        label_bound_tree(expr, BoundExpression::is_root, |acc, &child| acc | child);
    let annotations = direct_bound_annotations(expr, |expr: &BoundExpression| {
        let Some(scalar_fn) = expr.as_scalar() else {
            return vec![];
        };
        let signature = scalar_fn.signature();
        if signature.is_infallible()
            && signature.is_strict()
            && is_negative_cost(scalar_fn.id())
            && references_root
                .get(&ExactBoundExpr(expr.clone()))
                .copied()
                .unwrap_or(true)
        {
            vec![PUSHDOWN_ANNOTATION]
        } else {
            vec![]
        }
    });
    let partition = partition_bound_annotations(expr.clone(), annotations)?;
    if partition.partitions.is_empty() {
        Ok((partition.root, None))
    } else {
        debug_assert_eq!(1, partition.partitions.len());
        Ok((partition.root, Some(partition.partitions[0].clone())))
    }
}

fn needs_selected_rows(expr: &BoundExpression) -> VortexResult<bool> {
    use vortex_array::expr::traversal::{TraversalOrder, pre_order_visit_down};

    if expr.is_root() {
        return Ok(false);
    }
    let mut required = false;
    pre_order_visit_down(expr, |node| {
        if let Some(function) = node.as_scalar()
            && !function.signature().is_infallible()
        {
            required = true;
            return Ok(TraversalOrder::Stop);
        }
        Ok(TraversalOrder::Continue)
    })?;
    Ok(required)
}

impl LayoutReader for DictReader {
    fn name(&self) -> &Arc<str> {
        &self.name
    }

    fn dtype(&self) -> &DType {
        self.layout.dtype()
    }

    fn row_count(&self) -> u64 {
        self.layout.row_count()
    }

    fn register_splits(
        &self,
        field_mask: &[FieldMask],
        split_range: &SplitRange,
        splits: &mut RowSplits,
    ) -> VortexResult<()> {
        self.codes.register_splits(field_mask, split_range, splits)
    }

    fn pruning_evaluation(
        &self,
        _row_range: &Range<u64>,
        _expr: &BoundExpression,
        mask: Mask,
    ) -> VortexResult<MaskFuture> {
        // NOTE: we can get the values here, convert expression to the codes domain, and push down
        // to the codes child. We don't do that here because:
        // - Reading values only for an approx filter is expensive
        // - In practice, all stats based pruning evaluation should be already done upstream of this dict reader
        Ok(MaskFuture::ready(mask))
    }

    fn filter_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<MaskFuture> {
        // A nullable code can contribute a true result for a non-strict
        // predicate. Rebuild the full mask by rank after live-row evaluation.
        if self.codes.dtype().is_nullable() || needs_selected_rows(expr)? {
            let selected = self.evaluate_selected(row_range, expr, mask.clone())?;
            let session = self.session.clone();
            return Ok(MaskFuture::new(mask.len(), async move {
                let original = mask.await?;
                if original.all_false() {
                    return Ok(original);
                }
                let predicate = selected.await?.fill_null(false)?;
                let retained = predicate.execute::<Mask>(&mut session.create_execution_ctx())?;
                Ok(original.intersect_by_rank(&retained))
            }));
        }

        let values_eval = self.values_eval(expr.clone());

        // We register interest on the entire codes row_range for now, there
        // is no straightforward shift into the codes domain we can do to the expression
        // without reading values.
        let root = root().bind(self.codes.dtype())?;
        let codes_eval =
            self.codes
                .projection_evaluation(row_range, &root, MaskFuture::new_true(mask.len()))?;

        let session = self.session.clone();

        Ok(MaskFuture::new(mask.len(), async move {
            // Join on the I/O futures first, before the mask.
            let (codes, values) = try_join!(codes_eval, values_eval.map_err(VortexError::from))?;
            let mask = mask.await?;

            let mut ctx = session.create_execution_ctx();
            let dict_mask = values
                .take(codes)?
                .fill_null(false)?
                .execute::<Mask>(&mut ctx)?;

            Ok(mask.bitand(&dict_mask))
        }))
    }

    fn projection_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<BoxFuture<'static, VortexResult<ArrayRef>>> {
        if needs_selected_rows(expr)? {
            return self.evaluate_selected(row_range, expr, mask);
        }
        let codes_root = root().bind(self.codes.dtype())?;
        let codes_eval = self
            .codes
            .projection_evaluation(row_range, &codes_root, mask)
            .map_err(|err| err.with_context("While evaluating projection on codes"))?;

        let (expr_outer, expr_inner) = split_expression_for_pushdown(expr)?;

        let values_eval = if let Some(inner) = expr_inner {
            // "outer" takes a struct field with PUSHDOWN_ANNOTATION name, so
            // pack inner with this name as well
            let inner = bound_pack([(PUSHDOWN_ANNOTATION, inner)], Nullability::NonNullable);

            // We can't use values_eval as it uses values_array_uncanonical
            // which in turn gets populated from self.values. If
            // self.values_array() is called first, it will populate
            // self.values with uncompressed data. Supply uncached data
            let values_len = self.values_len;
            let values_root = root().bind(self.values.dtype())?;
            let storage_allocator = self.storage_allocator.clone();
            self.values
                .projection_evaluation(
                    &(0..values_len as u64),
                    &values_root,
                    MaskFuture::new_true(values_len),
                )
                .vortex_expect("must construct dict values array evaluation")
                .map_err(Arc::new)
                .map(move |array| {
                    Ok(Shared::with_storage_allocator(
                        array?.apply_bound(&inner)?,
                        storage_allocator,
                    )
                    .into_array())
                })
                .boxed()
                .shared()
        } else {
            self.values_array()
        };
        // The layout describes the full code stream. A projection can only
        // remove positions, so the resolved length also covers pending masks.
        let full_len = self.layout.row_count();
        let full_domain = self.layout.has_all_values_referenced() && *row_range == (0..full_len);
        Ok(async move {
            let (values, codes) = try_join!(values_eval.map_err(VortexError::from), codes_eval)?;

            let all_values_referenced = full_domain && codes.len() as u64 == full_len;
            // SAFETY: Layout was validated at write time.
            //  * The codes dtype is guaranteed to be an integer type from the layout
            //  * The codes child reader ensures the correct dtype.
            //  * The layout stores `all_values_referenced` and if this is malicious then it must
            //    only affect correctness not memory safety.
            let array = unsafe {
                DictArray::new_unchecked(codes, values)
                    .set_all_values_referenced(all_values_referenced)
            }
            .into_array()
            .optimize()?;

            array.apply_bound(&expr_outer)
        }
        .boxed())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::LazyLock;

    use rstest::rstest;
    use vortex_array::ArrayContext;
    use vortex_array::ArrayRef;
    use vortex_array::IntoArray as _;
    use vortex_array::MaskFuture;
    use vortex_array::VortexSessionExecute;
    use vortex_array::arrays::BoolArray;
    use vortex_array::arrays::StructArray;
    use vortex_array::arrays::VarBinArray;
    use vortex_array::assert_arrays_eq;
    use vortex_array::dtype::DType;
    use vortex_array::dtype::FieldName;
    use vortex_array::dtype::FieldNames;
    use vortex_array::dtype::Nullability;
    use vortex_array::dtype::PType;
    use vortex_array::dtype::StructFields;
    use vortex_array::expr::BoundExpression;
    use vortex_array::expr::Expression;
    use vortex_array::expr::bound::pack as bound_pack;
    use vortex_array::expr::byte_length;
    use vortex_array::expr::cast;
    use vortex_array::expr::eq;
    use vortex_array::expr::get_item;
    use vortex_array::expr::is_not_null;
    use vortex_array::expr::like;
    use vortex_array::expr::lit;
    use vortex_array::expr::pack;
    use vortex_array::expr::root;
    use vortex_array::validity::Validity;
    use vortex_btrblocks::BtrBlocksCompressorBuilder;
    use vortex_error::VortexResult;
    use vortex_io::runtime::Handle;
    use vortex_io::runtime::single::block_on;
    use vortex_io::session::RuntimeSession;
    use vortex_io::session::RuntimeSessionExt;
    use vortex_session::VortexSession;

    use crate::LayoutId;
    use crate::LayoutRef;
    use crate::LayoutStrategy;
    use crate::layouts::dict::reader::PUSHDOWN_ANNOTATION;
    use crate::layouts::dict::reader::split_expression_for_pushdown;
    use crate::layouts::dict::writer::DictLayoutOptions;
    use crate::layouts::dict::writer::DictStrategy;
    use crate::layouts::flat::writer::FlatLayoutStrategy;
    use crate::segments::TestSegments;
    use crate::sequence::SequenceId;
    use crate::sequence::SequentialArrayStreamExt;
    use crate::sequence::SequentialStreamAdapter;
    use crate::sequence::SequentialStreamExt;
    use crate::session::LayoutSession;

    static SESSION: LazyLock<VortexSession> = LazyLock::new(VortexSession::empty);

    // FIXME(ngates): Deprecate the global `runtime::single::block_on` helper and require tests
    // to call `block_on` on an explicit runtime instance.
    fn session_with_handle(handle: Handle) -> VortexSession {
        VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with_handle(handle)
    }

    async fn write_dict_layout(
        array: ArrayRef,
        session: &VortexSession,
    ) -> (LayoutRef, Arc<TestSegments>) {
        let strategy = DictStrategy::new(
            FlatLayoutStrategy::default(),
            FlatLayoutStrategy::default(),
            FlatLayoutStrategy::default(),
            DictLayoutOptions::default(),
            Arc::new(
                BtrBlocksCompressorBuilder::from_session(session)
                    .unrestricted()
                    .build(),
            ),
        );
        let segments = Arc::new(TestSegments::default());
        let (ptr, eof) = SequenceId::root().split();
        let dtype = array.dtype().clone();
        let layout = strategy
            .write_stream(
                ArrayContext::empty().into(),
                Arc::<TestSegments>::clone(&segments),
                SequentialStreamAdapter::new(dtype, array.to_array_stream().sequenced(ptr))
                    .sendable(),
                eof,
                session,
            )
            .await
            .unwrap();
        (layout, segments)
    }

    #[expect(clippy::disallowed_methods, reason = "test-only id")]
    #[test]
    fn reading_nested_packs_works() {
        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let mut ctx = session.create_execution_ctx();
            let strategy = DictStrategy::new(
                FlatLayoutStrategy::default(),
                FlatLayoutStrategy::default(),
                FlatLayoutStrategy::default(),
                DictLayoutOptions::default(),
                Arc::new(
                    BtrBlocksCompressorBuilder::from_session(&session)
                        .unrestricted()
                        .build(),
                ),
            );

            let array = VarBinArray::from_iter(
                [
                    Some("abc"),
                    Some("def"),
                    None,
                    Some("abc"),
                    Some("def"),
                    None,
                    Some("abc"),
                    Some("def"),
                    None,
                ],
                DType::Utf8(Nullability::Nullable),
            )
            .into_array();
            let array_to_write = array.clone();
            let array_ctx = ArrayContext::empty();
            let segments = Arc::new(TestSegments::default());
            let (ptr, eof) = SequenceId::root().split();
            let layout: LayoutRef = strategy
                .write_stream(
                    array_ctx.into(),
                    Arc::<TestSegments>::clone(&segments),
                    SequentialStreamAdapter::new(
                        DType::Utf8(Nullability::Nullable),
                        array_to_write.to_array_stream().sequenced(ptr),
                    )
                    .sendable(),
                    eof,
                    &session,
                )
                .await
                .unwrap();

            let expression = pack(
                [(
                    "top",
                    pack([("one", root()), ("two", root())], Nullability::NonNullable),
                )],
                Nullability::NonNullable,
            );
            assert!(layout.encoding_id() == LayoutId::new("vortex.dict"));
            let reader = layout
                .new_reader("".into(), segments, &session, &Default::default())
                .unwrap();
            let expression = expression.bind(reader.dtype()).unwrap();
            let actual = reader
                .projection_evaluation(
                    &(0..layout.row_count()),
                    &expression,
                    MaskFuture::new_true(layout.row_count().try_into().unwrap()),
                )
                .unwrap()
                .await
                .unwrap();
            let expected = StructArray::try_new(
                FieldNames::from([FieldName::from("top")]),
                vec![
                    StructArray::try_new(
                        FieldNames::from([FieldName::from("one"), FieldName::from("two")]),
                        vec![array.clone(), array],
                        9,
                        Validity::NonNullable,
                    )
                    .unwrap()
                    .into_array(),
                ],
                9,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            assert_arrays_eq!(actual, expected, &mut ctx);
        })
    }

    #[rstest]
    #[case::all_true_case(
        vec![Some(""), None, Some("")], // Dict values: [""]
        "", // Filter for empty string
        vec![true, false, true], // Expected: nulls excluded, all dict values match
    )]
    #[case::all_false_case(
        vec![Some("x"), None, Some("x")], // Dict values: ["x"]
        "", // Filter for empty string
        vec![false, false, false], // Expected: all false, no dict values match
    )]
    fn shortpathes_filtering(
        #[case] data: Vec<Option<&str>>,
        #[case] filter_value: &str,
        #[case] expected: Vec<bool>,
    ) {
        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let mut ctx = session.create_execution_ctx();
            let strategy = DictStrategy::new(
                FlatLayoutStrategy::default(),
                FlatLayoutStrategy::default(),
                FlatLayoutStrategy::default(),
                DictLayoutOptions::default(),
                Arc::new(
                    BtrBlocksCompressorBuilder::from_session(&session)
                        .unrestricted()
                        .build(),
                ),
            );

            let array =
                VarBinArray::from_iter(data, DType::Utf8(Nullability::Nullable)).into_array();
            let array_ctx = ArrayContext::empty();
            let segments = Arc::new(TestSegments::default());
            let (ptr, eof) = SequenceId::root().split();
            let layout: LayoutRef = strategy
                .write_stream(
                    array_ctx.into(),
                    Arc::<TestSegments>::clone(&segments),
                    SequentialStreamAdapter::new(
                        DType::Utf8(Nullability::Nullable),
                        array.to_array_stream().sequenced(ptr),
                    )
                    .sendable(),
                    eof,
                    &session,
                )
                .await
                .unwrap();

            let filter = eq(
                root(),
                lit(vortex_array::scalar::Scalar::utf8(
                    filter_value,
                    Nullability::Nullable,
                )),
            );
            let reader = layout
                .new_reader("".into(), segments, &session, &Default::default())
                .unwrap();
            let filter = filter.bind(reader.dtype()).unwrap();
            let mask = reader
                .filter_evaluation(&(0..3), &filter, MaskFuture::new_true(3))
                .unwrap()
                .await
                .unwrap();

            assert_arrays_eq!(mask.into_array(), BoolArray::from_iter(expected), &mut ctx);
        })
    }

    #[expect(clippy::disallowed_methods, reason = "test-only id")]
    #[test]
    fn reading_is_null_works() {
        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let mut ctx = session.create_execution_ctx();
            let strategy = DictStrategy::new(
                FlatLayoutStrategy::default(),
                FlatLayoutStrategy::default(),
                FlatLayoutStrategy::default(),
                DictLayoutOptions::default(),
                Arc::new(
                    BtrBlocksCompressorBuilder::from_session(&session)
                        .unrestricted()
                        .build(),
                ),
            );

            let array = VarBinArray::from_iter(
                [
                    Some("abc"),
                    Some("def"),
                    None,
                    Some("abc"),
                    Some("def"),
                    None,
                    Some("abc"),
                    Some("def"),
                    None,
                ],
                DType::Utf8(Nullability::Nullable),
            )
            .into_array();
            let array_to_write = array.clone();
            let array_ctx = ArrayContext::empty();

            let segments = Arc::new(TestSegments::default());
            let (ptr, eof) = SequenceId::root().split();
            let layout: LayoutRef = strategy
                .write_stream(
                    array_ctx.into(),
                    Arc::<TestSegments>::clone(&segments),
                    SequentialStreamAdapter::new(
                        DType::Utf8(Nullability::Nullable),
                        array_to_write.to_array_stream().sequenced(ptr),
                    )
                    .sendable(),
                    eof,
                    &session,
                )
                .await
                .unwrap();

            let expression = is_not_null(root());
            assert_eq!(layout.encoding_id(), LayoutId::new("vortex.dict"));
            let reader = layout
                .new_reader("".into(), segments, &session, &Default::default())
                .unwrap();
            let expression = expression.bind(reader.dtype()).unwrap();
            let actual = reader
                .projection_evaluation(
                    &(0..layout.row_count()),
                    &expression,
                    MaskFuture::new_true(layout.row_count().try_into().unwrap()),
                )
                .unwrap()
                .await
                .unwrap();
            let expected = array
                .validity()
                .unwrap()
                .execute_mask(array.len(), &mut ctx)
                .unwrap()
                .into_array();
            assert_arrays_eq!(actual, expected, &mut ctx);
        })
    }

    #[expect(clippy::disallowed_methods, reason = "test-only id")]
    #[test]
    fn reading_byte_length_pushdown_works() {
        let array = VarBinArray::from_iter(
            [
                Some("abc"),
                Some("defg"),
                None,
                Some("abc"),
                Some("defg"),
                None,
                Some("abc"),
                Some("defg"),
                None,
            ],
            DType::Utf8(Nullability::Nullable),
        )
        .into_array();

        let expected = array
            .clone()
            .apply(&byte_length(root()))
            .unwrap()
            .into_array();

        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let mut ctx = session.create_execution_ctx();
            let (layout, segments) = write_dict_layout(array, &session).await;
            assert_eq!(layout.encoding_id(), LayoutId::new("vortex.dict"));
            let reader = layout
                .new_reader("".into(), segments, &session, &Default::default())
                .unwrap();
            let expression = byte_length(root()).bind(reader.dtype()).unwrap();
            let actual = reader
                .projection_evaluation(
                    &(0..layout.row_count()),
                    &expression,
                    MaskFuture::new_true(layout.row_count().try_into().unwrap()),
                )
                .unwrap()
                .await
                .unwrap()
                .into_array();
            assert_arrays_eq!(actual, expected, &mut ctx);
        })
    }

    // Writers may omit the optional reference fact. Model an incoming layout
    // where the complete file truthfully declares every dictionary entry used.
    async fn complete_domain_reader(session: &VortexSession) -> crate::LayoutReaderRef {
        use vortex_array::arrays::PrimitiveArray;

        dict_reader(
            session,
            PrimitiveArray::from_iter([0_i32, 7]).into_array(),
            PrimitiveArray::from_iter([0_u8, 1, 1, 1, 1, 1, 1, 1]).into_array(),
        )
        .await
    }

    async fn dict_reader(
        session: &VortexSession,
        values: ArrayRef,
        codes: ArrayRef,
    ) -> crate::LayoutReaderRef {
        let segments = Arc::new(TestSegments::default());
        let child = async |input: ArrayRef| {
            let (start, end) = SequenceId::root().split();
            FlatLayoutStrategy::default()
                .write_stream(
                    ArrayContext::empty().into(),
                    Arc::<TestSegments>::clone(&segments),
                    SequentialStreamAdapter::new(
                        input.dtype().clone(),
                        input.to_array_stream().sequenced(start),
                    )
                    .sendable(),
                    end,
                    session,
                )
                .await
                .unwrap()
        };
        let values = child(values).await;
        let codes = child(codes).await;
        let complete =
            super::DictLayout::new_with_all_values_referenced(values, codes, true).into_layout();
        complete
            .new_reader("numbers".into(), segments, session, &Default::default())
            .unwrap()
    }

    #[test]
    fn dict_selection_null_codes_and_null_values_recover_their_original_positions() {
        use vortex_array::arrays::PrimitiveArray;
        use vortex_array::expr::is_null;
        use vortex_mask::Mask;

        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let values = PrimitiveArray::from_option_iter([Some(0_i32), Some(7), None]);
            let codes = PrimitiveArray::from_option_iter([
                Some(0_u8),
                None,
                Some(1),
                Some(2),
                None,
                Some(0),
                Some(1),
                None,
            ]);
            let reader = dict_reader(&session, values.into_array(), codes.into_array()).await;
            let expression = is_null(root()).bind(reader.dtype()).unwrap();
            // Select physical positions 1, 2, 3, 6 and 7. Positions 1 and 7
            // have null codes. Position 3 has a valid code for a null value.
            // The null at position 4 is not live and must never reappear.
            let selected = MaskFuture::new(7, async {
                Ok(Mask::from_iter([
                    true, true, true, false, false, true, true,
                ]))
            });
            let filtered = reader
                .filter_evaluation(&(1..8), &expression, selected.clone())
                .unwrap()
                .await
                .unwrap();
            assert_eq!(
                filtered,
                Mask::from_iter([true, false, true, false, false, false, true])
            );
            let projected = reader
                .projection_evaluation(&(1..8), &expression, selected)
                .unwrap()
                .await
                .unwrap();
            let expected = BoolArray::from_iter([true, false, true, false, true]);
            assert_arrays_eq!(projected, expected, &mut session.create_execution_ctx());
        });
    }

    #[test]
    fn dict_selection_extrema_obey_the_returned_codes() {
        use vortex_array::aggregate_fn::NumericalAggregateOpts;
        use vortex_array::aggregate_fn::fns::min_max::min_max;
        use vortex_mask::Mask;

        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let reader = complete_domain_reader(&session).await;
            let mut ctx = session.create_execution_ctx();
            let expr = root().bind(reader.dtype()).unwrap();
            for (range, mask, minimum) in [
                (0..8, MaskFuture::new_true(8), 0),
                (1..8, MaskFuture::new_true(7), 7),
                (
                    0..8,
                    MaskFuture::new(8, async { Ok(Mask::from_iter((0..8).map(|i| i > 0))) }),
                    7,
                ),
            ] {
                let selected = reader
                    .projection_evaluation(&range, &expr, mask)
                    .unwrap()
                    .await
                    .unwrap();
                let stats = min_max(&selected, &mut ctx, NumericalAggregateOpts::default())
                    .unwrap()
                    .unwrap();
                assert_eq!(i32::try_from(&stats.min).unwrap(), minimum, "{range:?}");
                assert_eq!(i32::try_from(&stats.max).unwrap(), 7);
            }
        });
    }

    #[test]
    fn dict_selection_filter_validates_only_live_rows() {
        use vortex_array::expr::binary;
        use vortex_array::scalar_fn::fns::operators::Operator;
        use vortex_mask::Mask;

        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let reader = complete_domain_reader(&session).await;
            let quotient = binary(Operator::Div, lit(49_i32), root());
            let expr = eq(quotient, lit(7_i32)).bind(reader.dtype()).unwrap();
            let selected = Mask::from_iter((0..8).map(|i| i % 2 == 1));
            let filtered = reader
                .filter_evaluation(&(0..8), &expr, MaskFuture::ready(selected.clone()))
                .unwrap()
                .await
                .unwrap();
            assert_eq!(filtered, selected);
            let complete = reader
                .filter_evaluation(&(0..8), &expr, MaskFuture::new_true(8))
                .unwrap()
                .await;
            assert!(
                complete.is_err(),
                "selecting zero must restore the division failure"
            );
        });
    }

    #[test]
    fn dict_selection_projection_handles_empty_sparse_and_complete_masks() {
        use vortex_array::arrays::PrimitiveArray;
        use vortex_array::expr::binary;
        use vortex_array::scalar_fn::fns::operators::Operator;
        use vortex_mask::Mask;

        block_on(|handle| async move {
            let session = session_with_handle(handle);
            let reader = complete_domain_reader(&session).await;
            let quotient = binary(Operator::Div, lit(42_i32), root())
                .bind(reader.dtype())
                .unwrap();
            let mut ctx = session.create_execution_ctx();
            for (mask, expected) in [
                (Mask::new_false(8), vec![]),
                (
                    Mask::from_iter((0..8).map(|i| i == 1 || i == 7)),
                    vec![6_i32, 6],
                ),
            ] {
                let projected = reader
                    .projection_evaluation(&(0..8), &quotient, MaskFuture::ready(mask))
                    .unwrap()
                    .await
                    .unwrap();
                assert_arrays_eq!(projected, PrimitiveArray::from_iter(expected), &mut ctx);
            }
            let selected = reader
                .projection_evaluation(&(0..8), &quotient, MaskFuture::new_true(8))
                .unwrap()
                .await;
            let result =
                selected.and_then(|array| array.execute::<vortex_array::Canonical>(&mut ctx));
            assert!(
                result.is_err(),
                "the full projection must evaluate the zero"
            );
        });
    }

    fn pushed_inner(exprs: impl IntoIterator<Item = Expression>) -> Expression {
        pack(
            exprs
                .into_iter()
                .enumerate()
                .map(|(idx, e)| (format!("_{idx}"), e)),
            Nullability::NonNullable,
        )
    }

    fn pushed_ref(idx: usize) -> Expression {
        get_item(format!("_{idx}"), get_item("", root()))
    }

    fn test_apply(
        original: Expression,
        outer: BoundExpression,
        inner: BoundExpression,
    ) -> VortexResult<()> {
        let mut ctx = SESSION.create_execution_ctx();
        let array = VarBinArray::from_iter(
            [Some("abc"), Some("def"), None],
            DType::Utf8(Nullability::Nullable),
        )
        .into_array();

        let pushed_expr = bound_pack(
            [(FieldName::from(PUSHDOWN_ANNOTATION), inner)],
            Nullability::NonNullable,
        );
        let pushed = array.clone().apply_bound(&pushed_expr)?;
        let actual = pushed.apply_bound(&outer)?;
        let expected = array.apply(&original)?;
        assert_arrays_eq!(actual, expected, &mut ctx);
        Ok(())
    }

    fn split_bound(
        expr: Expression,
        dtype: &DType,
    ) -> VortexResult<(BoundExpression, Option<BoundExpression>)> {
        let bound = expr.bind(dtype)?;
        split_expression_for_pushdown(&bound)
    }

    fn pushed_scope(inner: &BoundExpression) -> DType {
        DType::Struct(
            StructFields::from_iter([(PUSHDOWN_ANNOTATION, inner.dtype().clone())]),
            Nullability::NonNullable,
        )
    }

    #[test]
    fn split_expr_root() {
        let (outer, inner) = split_bound(root(), &DType::Null).unwrap();
        assert_eq!(outer, root().bind(&DType::Null).unwrap());
        assert_eq!(inner, None);
    }

    #[test]
    fn split_expr_partial_pushdown() -> VortexResult<()> {
        // cast is fallible, thus not pushed
        let target = DType::Primitive(PType::I64, Nullability::Nullable);
        let expr = cast(byte_length(root()), target.clone());
        let dtype = DType::Utf8(false.into());
        let (outer, inner) = split_bound(expr.clone(), &dtype)?;
        let inner = inner.unwrap();
        // [0] = cast([1], dtype)
        // [1] = byte_length(root)
        assert_eq!(
            outer,
            cast(pushed_ref(0), target).bind(&pushed_scope(&inner))?
        );
        assert_eq!(inner, pushed_inner([byte_length(root())]).bind(&dtype)?);
        test_apply(expr, outer, inner)
    }

    #[test]
    fn split_expr_full_pushdown() -> VortexResult<()> {
        let expr = byte_length(root());
        let dtype = DType::Utf8(false.into());
        let (outer, inner) = split_bound(expr.clone(), &dtype)?;
        let inner = inner.unwrap();
        assert_eq!(outer, pushed_ref(0).bind(&pushed_scope(&inner))?);
        assert_eq!(inner, pushed_inner([byte_length(root())]).bind(&dtype)?);
        test_apply(expr, outer, inner)
    }

    #[test]
    fn split_expr_no_pushdown() {
        // like is fallible, thus not pushed. lit() does not reference root()
        let expr = like(root(), lit("abc"));
        let dtype = DType::Utf8(true.into());
        let (outer, inner) = split_bound(expr.clone(), &dtype).unwrap();
        assert_eq!(outer, expr.bind(&dtype).unwrap());
        assert_eq!(inner, None);
    }
}
