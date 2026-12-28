// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom. See README.shardloom.md for the local changes.

use arrow_schema::{DataType, UnionMode};

use super::{EqualFrame, EqualSlice};

pub(super) fn push_union_equal<'a>(
    slice: EqualSlice<'a>,
    stack: &mut Vec<EqualFrame<'a>>,
) -> bool {
    let EqualSlice {
        lhs,
        rhs,
        lhs_start,
        rhs_start,
        len,
    } = slice;
    let lhs_type_ids = lhs.buffer::<i8>(0);
    let rhs_type_ids = rhs.buffer::<i8>(0);

    let lhs_type_id_range = &lhs_type_ids[lhs_start..lhs_start + len];
    let rhs_type_id_range = &rhs_type_ids[rhs_start..rhs_start + len];

    match (lhs.data_type(), rhs.data_type()) {
        (DataType::Union(_, UnionMode::Dense), DataType::Union(_, UnionMode::Dense)) => {
            if lhs_type_id_range != rhs_type_id_range {
                return false;
            }
            step_dense_union_rows(slice, 0, stack)
        }
        (DataType::Union(_, UnionMode::Sparse), DataType::Union(_, UnionMode::Sparse)) => {
            if lhs_type_id_range != rhs_type_id_range {
                return false;
            }
            step_sparse_union_runs(slice, 0, stack)
        }
        _ => unimplemented!(
            "Logical equality not yet implemented between dense and sparse union arrays"
        ),
    }
}

pub(super) fn step_dense_union_rows<'a>(
    slice: EqualSlice<'a>,
    row_idx: usize,
    stack: &mut Vec<EqualFrame<'a>>,
) -> bool {
    if row_idx >= slice.len {
        return true;
    }
    let EqualSlice {
        lhs,
        rhs,
        lhs_start,
        rhs_start,
        len,
    } = slice;
    let (DataType::Union(lhs_fields, UnionMode::Dense), DataType::Union(rhs_fields, UnionMode::Dense)) =
        (lhs.data_type(), rhs.data_type())
    else {
        unreachable!()
    };
    let l_type_id = lhs.buffer::<i8>(0)[lhs_start + row_idx];
    let r_type_id = rhs.buffer::<i8>(0)[rhs_start + row_idx];
    let l_offset = lhs.buffer::<i32>(1)[lhs_start + row_idx];
    let r_offset = rhs.buffer::<i32>(1)[rhs_start + row_idx];
    let lhs_child_index = lhs_fields.iter().position(|(r, _)| r == l_type_id).unwrap();
    let rhs_child_index = rhs_fields.iter().position(|(r, _)| r == r_type_id).unwrap();
    if row_idx + 1 < len {
        stack.push(EqualFrame::DenseUnionRows {
            slice,
            row_idx: row_idx + 1,
        });
    }
    stack.push(EqualFrame::Range(EqualSlice {
        lhs: &lhs.child_data()[lhs_child_index],
        rhs: &rhs.child_data()[rhs_child_index],
        lhs_start: l_offset as usize,
        rhs_start: r_offset as usize,
        len: 1,
    }));
    true
}

pub(super) fn step_sparse_union_runs<'a>(
    slice: EqualSlice<'a>,
    row_idx: usize,
    stack: &mut Vec<EqualFrame<'a>>,
) -> bool {
    if row_idx >= slice.len {
        return true;
    }
    let EqualSlice { lhs, rhs, lhs_start, rhs_start, len } = slice;
    let DataType::Union(fields, UnionMode::Sparse) = lhs.data_type() else {
        unreachable!()
    };
    // Only the active child is logical data. Both tags and field types
    // already matched. Compare an entire contiguous run in one frame.
    let tags = &lhs.buffer::<i8>(0)[lhs_start + row_idx..lhs_start + len];
    let run = tags.iter().take_while(|tag| **tag == tags[0]).count();
    let index = fields.iter().position(|(id, _)| id == tags[0]).unwrap();
    if row_idx + run < len {
        stack.push(EqualFrame::SparseUnionRuns { slice, row_idx: row_idx + run });
    }
    stack.push(EqualFrame::Range(EqualSlice {
        lhs: &lhs.child_data()[index],
        rhs: &rhs.child_data()[index],
        lhs_start: lhs_start + lhs.offset() + row_idx,
        rhs_start: rhs_start + rhs.offset() + row_idx,
        len: run,
    }));
    true
}
