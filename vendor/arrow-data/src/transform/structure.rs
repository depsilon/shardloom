// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom. See README.shardloom.md for the local changes.

use super::{_MutableArrayData, ChildExtendNullsTask, ChildExtendTask, Extend};
use crate::ArrayData;
use arrow_schema::{ArrowError, DataType};

pub(super) fn build_extend(array: &ArrayData) -> Extend<'_> {
    let offset = array.offset();
    Box::new(
        move |mutable: &mut _MutableArrayData,
              index: usize,
              start: usize,
              len: usize,
              tasks: &mut Vec<ChildExtendTask>| {
            let start = start.checked_add(offset).ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "struct offset {offset} with start {start} overflows usize"
                ))
            })?;
            let end = start.checked_add(len).ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "struct start {start} with length {len} overflows usize"
                ))
            })?;
            for col_idx in 0..mutable.child_data.len() {
                tasks.push(ChildExtendTask {
                    child_idx: col_idx,
                    array_idx: index,
                    start,
                    end,
                    wrap_struct_col: true,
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
    for col_idx in 0..mutable.child_data.len() {
        tasks.push(ChildExtendNullsTask {
            child_idx: col_idx,
            len,
            wrap_struct_col: true,
        });
    }
    Ok(())
}

pub(super) fn wrap_column_error(e: ArrowError, col_idx: usize, data_type: &DataType) -> ArrowError {
    let name_ctx = if let DataType::Struct(fields) = data_type {
        fields
            .get(col_idx)
            .map(|f| format!(" (\"{}\")", f.name()))
            .unwrap_or_default()
    } else {
        String::new()
    };
    ArrowError::InvalidArgumentError(format!("struct column {col_idx}{name_ctx} failed: {e}"))
}
