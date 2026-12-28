// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom on 2026-10-16: preserve shared buffer-table ownership.

use vortex_error::VortexResult;

use crate::ArrayRef;
use crate::IntoArray;
use crate::array::ArrayView;
use crate::arrays::VarBinView;
use crate::arrays::varbinview::VarBinViewArrayExt;
use crate::scalar_fn::builtin::mask::MaskReduce;
use crate::validity::Validity;

impl MaskReduce for VarBinView {
    const VALIDITY_IS_METADATA_ONLY: bool = true;

    fn mask(array: ArrayView<'_, VarBinView>, mask: &ArrayRef) -> VortexResult<Option<ArrayRef>> {
        Ok(Some(
            array
                .with_views_and_validity(
                    array.views_handle().clone(),
                    array.dtype().as_nullable(),
                    array.validity()?.and(Validity::Array(mask.clone()))?,
                )?
                .into_array(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use vortex_session::VortexSession;

    use crate::IntoArray;
    use crate::VortexSessionExecute;
    use crate::arrays::VarBinViewArray;
    use crate::compute::conformance::mask::test_mask_conformance;

    static SESSION: LazyLock<VortexSession> = LazyLock::new(VortexSession::empty);

    #[test]
    fn take_mask_var_bin_view_array() {
        test_mask_conformance(
            &VarBinViewArray::from_iter_str(["one", "two", "three", "four", "five"]).into_array(),
            &mut SESSION.create_execution_ctx(),
        );

        test_mask_conformance(
            &VarBinViewArray::from_iter_nullable_str([
                Some("one"),
                None,
                Some("three"),
                Some("four"),
                Some("five"),
            ])
            .into_array(),
            &mut SESSION.create_execution_ctx(),
        );
    }
}
