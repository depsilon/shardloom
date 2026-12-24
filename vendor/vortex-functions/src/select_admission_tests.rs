// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 ShardLoom contributors

//! The select function now lives outside vortex-array. Exercise its fallible
//! binding here, without making the array provider depend on its consumers.

use std::sync::Arc;

use parking_lot::Mutex;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, PType, StructFields};
use vortex_array::flatbuffers::{FlatBuffer, WriteFlatBufferExt};
use vortex_array::memory::{
    DefaultHostAllocator, HostAllocator, HostMemoryReservation, HostMemorySessionExt,
    WritableHostBuffer,
};
use vortex_array::scalar_fn::{ExpressionReduceNode, ScalarFnVTable};
use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::root;
use vortex_session::VortexSession;

use super::{FieldSelection, Select};
use crate::expr::select;

#[derive(Debug, Default)]
struct State {
    limit: usize,
    live: usize,
}

#[derive(Debug, Clone, Default)]
struct Admission(Arc<Mutex<State>>);

struct Credit {
    admission: Admission,
    bytes: usize,
}

impl Drop for Credit {
    fn drop(&mut self) {
        self.admission.0.lock().live -= self.bytes;
    }
}

impl HostAllocator for Admission {
    fn allocate(&self, len: usize, alignment: Alignment) -> VortexResult<WritableHostBuffer> {
        DefaultHostAllocator.allocate(len, alignment)
    }

    fn reserve_external(&self, len: usize) -> VortexResult<HostMemoryReservation> {
        let mut state = self.0.lock();
        let live = state
            .live
            .checked_add(len)
            .ok_or_else(|| vortex_err!("test overflow"))?;
        if live > state.limit {
            return Err(vortex_err!("test schema grant denied"));
        }
        state.live = live;
        drop(state);
        let credit = HostMemoryReservation::new(Credit {
            admission: self.clone(),
            bytes: len,
        });

        Ok(credit)
    }
}

fn fixture() -> VortexResult<FlatBuffer> {
    let payload = DType::Struct(
        StructFields::from_iter((0..1025).map(|index| {
            (
                format!("field_{index}"),
                DType::Primitive(PType::I64, Nullability::Nullable),
            )
        })),
        Nullability::Nullable,
    );
    let dtype = DType::Struct(
        StructFields::from_iter([("payload", payload)]),
        Nullability::NonNullable,
    );
    Ok(FlatBuffer::from(dtype.write_flatbuffer_bytes()?))
}

#[test]
fn lazy_schema_expression_binding_propagates_admission_errors() -> VortexResult<()> {
    let admission = Admission::default();
    admission.0.lock().limit = 32 << 20;
    let session = VortexSession::empty().with_host_allocator(Arc::new(admission.clone()));
    let dtype = DType::from_flatbuffer(fixture()?, &session)?;
    let root_bytes = admission.0.lock().live;
    admission.0.lock().limit = root_bytes;
    let name = FieldName::from("payload");
    let included = FieldSelection::Include(FieldNames::from(["payload"]));
    let selected = select(vec![name], root()).bind(&dtype)?;
    // An ordinary root is neither a pack nor a mask. Simplification
    // declines the rewrite without forcing any lazy field under pressure.
    assert!(
        Select
            .simplify(&included, &ExpressionReduceNode::new(&selected))?
            .is_none()
    );
    assert_eq!(admission.0.lock().live, root_bytes);
    let exclude = FieldSelection::Exclude(FieldNames::empty());
    let error = Select
        .return_dtype(&exclude, std::slice::from_ref(&dtype))
        .unwrap_err();
    assert!(error.to_string().contains("test schema grant denied"));
    assert_eq!(admission.0.lock().live, root_bytes);
    assert!(
        dtype
            .as_struct_fields_opt()
            .unwrap()
            .try_field("missing")?
            .is_none()
    );
    admission.0.lock().limit = 32 << 20;
    Select.return_dtype(&exclude, std::slice::from_ref(&dtype))?;
    drop((selected, dtype, session));
    assert_eq!(admission.0.lock().live, 0);
    Ok(())
}
