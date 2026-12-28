// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom. See README.shardloom.md for the local changes.

use super::{
    _MutableArrayData, ChildExtendNullsTask, ChildExtendTask, Extend,
    utils::{get_last_offset, try_extend_offsets},
};
use crate::ArrayData;
use arrow_buffer::ArrowNativeType;
use arrow_schema::ArrowError;
use num_integer::Integer;
use num_traits::CheckedAdd;

pub(super) fn build_extend<T: ArrowNativeType + Integer + CheckedAdd>(
    array: &ArrayData,
) -> Extend<'_> {
    let offsets = array.buffer::<T>(0);
    Box::new(
        move |mutable: &mut _MutableArrayData,
              index: usize,
              start: usize,
              len: usize,
              tasks: &mut Vec<ChildExtendTask>| {
            let offset_buffer = &mut mutable.buffer1;

            // this is safe due to how offset is built. See details on `get_last_offset`
            let last_offset: T = unsafe { get_last_offset(offset_buffer) };

            // offsets
            try_extend_offsets::<T>(offset_buffer, last_offset, &offsets[start..start + len + 1])?;

            tasks.push(ChildExtendTask {
                child_idx: 0,
                array_idx: index,
                start: offsets[start].as_usize(),
                end: offsets[start + len].as_usize(),
                wrap_struct_col: false,
            });
            Ok(())
        },
    )
}

pub(super) fn extend_nulls<T: ArrowNativeType>(
    mutable: &mut _MutableArrayData,
    len: usize,
    _: &mut Vec<ChildExtendNullsTask>,
) -> Result<(), ArrowError> {
    let offset_buffer = &mut mutable.buffer1;

    // this is safe due to how offset is built. See details on `get_last_offset`
    let last_offset: T = unsafe { get_last_offset(offset_buffer) };

    (0..len).for_each(|_| offset_buffer.push(last_offset));
    Ok(())
}
