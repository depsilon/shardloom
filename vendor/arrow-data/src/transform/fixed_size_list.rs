// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom. See README.shardloom.md for the local changes.

use crate::ArrayData;
use arrow_schema::{ArrowError, DataType};

use super::{_MutableArrayData, ChildExtendNullsTask, ChildExtendTask, Extend};

pub(super) fn build_extend(array: &ArrayData) -> Extend<'_> {
    let size = match array.data_type() {
        DataType::FixedSizeList(_, i) => *i as usize,
        _ => unreachable!(),
    };
    let offset = array.offset();

    Box::new(
        move |mutable: &mut _MutableArrayData,
              index: usize,
              start: usize,
              len: usize,
              tasks: &mut Vec<ChildExtendTask>| {
            let start = start.checked_add(offset).ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "fixed size list offset {offset} with start {start} overflows usize"
                ))
            })?;
            let end = start.checked_add(len).ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "fixed size list start {start} with length {len} overflows usize"
                ))
            })?;
            let (child_start, child_end) = start
                .checked_mul(size)
                .zip(end.checked_mul(size))
                .ok_or_else(|| {
                    ArrowError::InvalidArgumentError(format!(
                        "fixed size list range {start}..{end} with size {size} overflows usize"
                    ))
                })?;
            for child_idx in 0..mutable.child_data.len() {
                tasks.push(ChildExtendTask {
                    child_idx,
                    array_idx: index,
                    start: child_start,
                    end: child_end,
                    wrap_struct_col: false,
                });
            }
            Ok(())
        },
    )
}

pub(super) fn extend_nulls(
    mutable: &mut _MutableArrayData,
    len: usize,
    tasks: &mut Vec<ChildExtendNullsTask>,
) -> Result<(), ArrowError> {
    let size = match mutable.data_type {
        DataType::FixedSizeList(_, i) => i as usize,
        _ => unreachable!(),
    };

    for child_idx in 0..mutable.child_data.len() {
        tasks.push(ChildExtendNullsTask {
            child_idx,
            len: len * size,
            wrap_struct_col: false,
        });
    }
    Ok(())
}
