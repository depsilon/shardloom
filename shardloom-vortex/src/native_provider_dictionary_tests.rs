use super::*;
use vortex::{
    VortexSessionDefault as _,
    array::{
        Canonical, VortexSessionExecute as _,
        arrays::{ChunkedArray, DictArray, VarBinArray},
        dtype::Nullability,
        memory::HostMemorySessionExt as _,
        optimizer::ArrayOptimizer as _,
    },
    buffer::buffer,
    encodings::fsst::{fsst_compress, fsst_train_compressor},
};

fn session(memory: &LiveMemoryPool) -> VortexSession {
    let session = VortexSession::default().with_host_allocator(Arc::new(
        crate::owned_buffers::ReservedHostAllocator::new(memory.clone()),
    ));
    install(&session, memory.clone());
    session
}

#[derive(Clone, Debug, Default)]
struct SuspendedCalls(Arc<std::sync::atomic::AtomicUsize>);

impl SessionVar for SuspendedCalls {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

fn suspended_only(
    child: &ArrayRef,
    parent: &ArrayRef,
    child_idx: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    vortex_ensure!(child_idx == 0, "expected the dictionary code slot");
    vortex_ensure!(
        ArrayRef::ptr_eq(parent.as_::<Dict>().codes(), child),
        "dictionary codes must be attached on both probes"
    );
    let prior = ctx
        .session()
        .get::<SuspendedCalls>()
        .0
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if prior == 0 {
        // Decline the eager probe so the executor has to request the codes.
        return Ok(None);
    }
    vortex_ensure!(prior == 1, "dictionary re-entered the same code child");
    chunked::execute_shared_dictionary(child, parent, child_idx, ctx)
}

/// Exercise the resumed callback through the provider's own `ExecuteSlot` loop.
/// The provider now restores the codes before calling the kernel a second time.
fn suspended_session(memory: &LiveMemoryPool) -> VortexSession {
    let session = VortexSession::empty()
        .with_some(vortex::array::optimizer::kernels::KernelSession::empty())
        .with_host_allocator(Arc::new(crate::owned_buffers::ReservedHostAllocator::new(
            memory.clone(),
        )));
    session.register(ProviderMemory {
        memory: memory.clone(),
    });
    session.kernels().register_execute_parent(
        Dict.id(),
        Chunked.id(),
        &[suspended_only as ExecuteParentFn],
    );
    session.kernels().register_execute_parent(
        Chunked.id(),
        Primitive.id(),
        &[chunked::execute as ExecuteParentFn],
    );
    session
}

fn assert_values(actual: &ArrayRef, expected: &ArrayRef) {
    assert_eq!(actual.dtype(), expected.dtype());
    assert_eq!(actual.len(), expected.len());
    let mut ctx = VortexSession::default().create_execution_ctx();
    for row in 0..expected.len() {
        assert_eq!(
            actual.execute_scalar(row, &mut ctx).unwrap(),
            expected.execute_scalar(row, &mut ctx).unwrap(),
            "row {row}",
        );
    }
}

fn code_chunks(rows: usize, nullable: bool) -> ArrayRef {
    let codes = (0..rows).map(|row| [2u32, 0, 2, 1][row % 4]);
    let codes = if nullable {
        PrimitiveArray::from_option_iter(
            codes
                .enumerate()
                .map(|(row, code)| (row % 4 != 1).then_some(code)),
        )
        .into_array()
    } else {
        PrimitiveArray::from_iter(codes).into_array()
    };
    // This session deliberately registers no slice kernels. Give it physical code chunks.
    let session = VortexSession::default();
    chunks(vec![
        codes
            .slice(0..rows / 2)
            .unwrap()
            .optimize_ctx(&session)
            .unwrap(),
        codes
            .slice(rows / 2..rows)
            .unwrap()
            .optimize_ctx(&session)
            .unwrap(),
    ])
}

#[test]
fn native_dictionary_suspended_fixed_width_preserves_admission_and_last_owner() {
    use vortex::array::{arrays::BoolArray, dtype::DecimalDType};
    let decimal = DecimalDType::new(18, 2);
    for rows in [1usize, 7, 8, 65] {
        for (values, expected, output_bytes, gather_bytes) in [
            (
                buffer![7i64, -17, 91].into_array(),
                PrimitiveArray::from_iter((0..rows).map(|row| [91i64, 7, 91, -17][row % 4]))
                    .into_array(),
                rows as u64 * 8 + 256,
                rows as u64 * 8 + 256,
            ),
            (
                BoolArray::from_iter([true, false, true]).into_array(),
                BoolArray::from_iter((0..rows).map(|row| row % 4 != 3)).into_array(),
                rows.div_ceil(8) as u64 + 256,
                rows.div_ceil(64) as u64 * 8 + 256 + 8,
            ),
            (
                crate::native_provider_memory::decimal::fixture(
                    buffer![123i128, -456, 789],
                    decimal,
                    Validity::NonNullable,
                ),
                crate::native_provider_memory::decimal::fixture(
                    (0..rows)
                        .map(|row| [789i128, 123, 789, -456][row % 4])
                        .collect(),
                    decimal,
                    Validity::NonNullable,
                ),
                rows as u64 * 8 + 256,
                rows as u64 * 16 + 256,
            ),
        ] {
            // Independent bounds for output/finish, gather scratch and the
            // separately owned u32 code builder/finish, all live at the peak.
            let outer = output_bytes + 256;
            let grant = outer + gather_bytes + rows as u64 * 4 + 256 + 256;
            for shared in [false, true] {
                for limit in [outer - 1, grant - 1, grant] {
                    let input = DictArray::try_new(code_chunks(rows, false), values.clone())
                        .unwrap()
                        .into_array();
                    let held = shared.then(|| input.clone());
                    let memory = LiveMemoryPool::new(limit).unwrap();
                    let session = suspended_session(&memory);
                    let result = input.execute::<Canonical>(&mut session.create_execution_ctx());
                    assert_eq!(
                        session
                            .get::<SuspendedCalls>()
                            .0
                            .load(std::sync::atomic::Ordering::Relaxed),
                        2,
                    );
                    if limit < grant {
                        let error = result.unwrap_err();
                        assert!(
                            crate::owned_buffers::is_owned_reservation_denial(&error),
                            "{error}"
                        );
                        assert_eq!(memory.snapshot().reserved_bytes, 0);
                        assert_eq!(memory.snapshot().denied_reservations, 1);
                    } else {
                        let output = result.unwrap().into_array();
                        assert_values(&output, &expected);
                        assert_eq!(memory.snapshot().peak_reserved_bytes, grant);
                        assert_eq!(memory.snapshot().reserved_bytes, output_bytes);
                        let retained = output.buffers()[0].clone();
                        drop(output);
                        assert_eq!(memory.snapshot().reserved_bytes, output_bytes);
                        drop(retained);
                        assert_eq!(memory.snapshot().reserved_bytes, 0);
                    }
                    if let Some(original) = held {
                        assert_eq!(original.as_::<Dict>().codes().len(), rows);
                    }
                }
            }
        }
    }
}

#[test]
fn native_dictionary_suspended_nullable_and_empty_preserve_values_and_release() {
    for rows in [0usize, 1, 7, 65] {
        for nullable_codes in [false, true] {
            for values in [
                buffer![7i64, -17, 91].into_array(),
                PrimitiveArray::from_option_iter([Some(7i64), None, Some(91)]).into_array(),
                PrimitiveArray::from_option_iter([None::<i64>, None, None]).into_array(),
            ] {
                let input = DictArray::try_new(code_chunks(rows, nullable_codes), values.clone())
                    .unwrap()
                    .into_array();
                let mut reference = VortexSession::default().create_execution_ctx();
                let expected = input
                    .clone()
                    .execute::<Canonical>(&mut reference)
                    .unwrap()
                    .into_array();
                for limit in [1u64, 1 << 20] {
                    let memory = LiveMemoryPool::new(limit).unwrap();
                    let session = suspended_session(&memory);
                    let result = input
                        .clone()
                        .execute::<Canonical>(&mut session.create_execution_ctx());
                    assert_eq!(
                        session
                            .get::<SuspendedCalls>()
                            .0
                            .load(std::sync::atomic::Ordering::Relaxed),
                        1 + usize::from(rows != 0),
                    );
                    if rows != 0 && limit == 1 {
                        let error = result.unwrap_err();
                        assert!(
                            crate::owned_buffers::is_owned_reservation_denial(&error),
                            "{error}"
                        );
                    } else {
                        let output = result.unwrap().into_array();
                        assert_values(&output, &expected);
                        drop(output);
                    }
                    assert_eq!(memory.snapshot().reserved_bytes, 0);
                }
            }
        }
    }
}

fn chunks(values: Vec<ArrayRef>) -> ArrayRef {
    let dtype = values[0].dtype().clone();
    ChunkedArray::try_new(values, dtype).unwrap().into_array()
}

/// A sparse dictionary append can ask the provider to execute the original
/// dictionary. Catch a second visit to the same unfinished code child before
/// it can exhaust the process stack.
#[test]
fn native_dictionary_sparse_chunked_codes_make_progress_before_gather() {
    for nullable in [false, true] {
        for rows in [1_usize, 7, 64] {
            let values = Sequence::try_new_typed(-17i64, 3, Nullability::NonNullable, 1024)
                .unwrap()
                .into_array();
            let input = DictArray::try_new(code_chunks(rows, nullable), values)
                .unwrap()
                .into_array();
            let expected = (0..rows).map(|i| [-11i64, -17, -11, -14][i % 4]);
            let expected = if nullable {
                PrimitiveArray::from_option_iter(
                    expected.enumerate().map(|(i, v)| (i % 4 != 1).then_some(v)),
                )
                .into_array()
            } else {
                PrimitiveArray::from_iter(expected).into_array()
            };
            for limit in [1, 1 << 20] {
                let memory = LiveMemoryPool::new(limit).unwrap();
                let isolated = suspended_session(&memory);
                let result = input
                    .clone()
                    .execute::<Canonical>(&mut isolated.create_execution_ctx());
                assert_eq!(
                    isolated
                        .get::<SuspendedCalls>()
                        .0
                        .load(std::sync::atomic::Ordering::Relaxed),
                    2
                );
                if limit == 1 {
                    assert!(crate::owned_buffers::is_owned_reservation_denial(
                        &result.unwrap_err()
                    ));
                } else {
                    let output = result.unwrap().into_array();
                    assert_values(&output, &expected);
                    let held = output.buffers()[0].clone();
                    drop(output);
                    assert_eq!(memory.snapshot().reserved_bytes, rows as u64 * 8 + 256);
                    drop(held);
                    let actual = input
                        .clone()
                        .execute::<Canonical>(&mut session(&memory).create_execution_ctx())
                        .unwrap()
                        .into_array();
                    assert_values(&actual, &expected);
                }
                assert_eq!(memory.snapshot().reserved_bytes, 0);
            }
        }
    }
}

#[test]
fn native_dictionary_text_codes_execute_outside_fixed_width_decoder() {
    let source = VarBinArray::from_iter(
        [
            Some("first long dictionary value"),
            None,
            Some("third long dictionary value"),
        ],
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let mut setup = VortexSession::default().create_execution_ctx();
    let compressor = fsst_train_compressor(&source, &mut setup).unwrap();
    let values = fsst_compress(&source, &compressor, &mut setup)
        .unwrap()
        .into_array();
    let expected = [
        Some("third long dictionary value"),
        Some("first long dictionary value"),
        None,
        Some("third long dictionary value"),
    ];
    for shared in [false, true] {
        let input = DictArray::try_new(
            chunks(vec![
                buffer![2u32, 0].into_array(),
                buffer![1u32, 2].into_array(),
            ]),
            values.clone(),
        )
        .unwrap()
        .into_array();
        let held = shared.then(|| input.clone());
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let output = input
            .execute::<Canonical>(&mut session(&memory).create_execution_ctx())
            .unwrap()
            .into_array();
        assert_eq!(output.dtype(), source.dtype());
        assert_eq!(output.len(), expected.len());
        for (row, value) in expected.iter().enumerate() {
            assert_eq!(
                output.execute_scalar(row, &mut setup).unwrap(),
                vortex::array::scalar::Scalar::from(*value),
            );
        }
        drop(output);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        if let Some(original) = held {
            assert_eq!(original.as_::<Dict>().codes().len(), expected.len());
        }
    }
}
