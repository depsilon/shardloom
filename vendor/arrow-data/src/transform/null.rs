// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom. See README.shardloom.md for the local changes.

use super::{_MutableArrayData, ChildExtendNullsTask, ChildExtendTask, Extend};
use crate::ArrayData;

pub(super) fn build_extend(_: &ArrayData) -> Extend<'_> {
    Box::new(move |_, _, _, _, _| Ok(()))
}

pub(super) fn extend_nulls(
    _: &mut _MutableArrayData,
    _: usize,
    _: &mut Vec<ChildExtendNullsTask>,
) -> Result<(), arrow_schema::ArrowError> {
    Ok(())
}

// Keep ChildExtendTask imported cleanly via signature
const _: fn(&mut Vec<ChildExtendTask>) = |_| {};
