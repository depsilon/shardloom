// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom. See README.shardloom.md for the local changes.

use super::{_MutableArrayData, ChildExtendNullsTask, Extend, utils::resize_for_bits};
use crate::ArrayData;
use crate::bit_mask::set_bits;

pub(super) fn build_extend(array: &ArrayData) -> Extend<'_> {
    let values = array.buffers()[0].as_slice();
    Box::new(
        move |mutable: &mut _MutableArrayData, _, start: usize, len: usize, _| {
            let buffer = &mut mutable.buffer1;
            resize_for_bits(buffer, mutable.len + len);
            set_bits(
                buffer.as_slice_mut(),
                values,
                mutable.len,
                array.offset() + start,
                len,
            );
            Ok(())
        },
    )
}

pub(super) fn extend_nulls(
    mutable: &mut _MutableArrayData,
    len: usize,
    _: &mut Vec<ChildExtendNullsTask>,
) -> Result<(), arrow_schema::ArrowError> {
    let buffer = &mut mutable.buffer1;
    resize_for_bits(buffer, mutable.len + len);
    Ok(())
}
