//! The same extents drive streaming visits and repeated arbitrary-row lookups.

use super::*;
use vortex::{
    VortexSessionDefault as _,
    array::{IntoArray as _, VortexSessionExecute as _, arrays::ConstantArray},
    session::VortexSession,
};

fn check(array: ArrayRef, expected: &[Option<(usize, usize)>], scalar_calls: u64) {
    let mut ctx = VortexSession::default().create_execution_ctx();
    let stream = Column::new(array.clone(), &mut ctx).unwrap();
    let (elements, indexed) = Column::new(array, &mut ctx)
        .unwrap()
        .into_indexed(&mut ctx)
        .unwrap();
    assert_eq!(elements.len(), stream.elements.len());
    #[cfg(debug_assertions)]
    let observations = super::super::native_relational_observation::Session::start();
    for row in (0..expected.len()).rev().chain(0..expected.len()) {
        assert_eq!(stream.coordinates(row, &mut ctx).unwrap(), expected[row]);
        assert_eq!(indexed.at(row).unwrap(), expected[row]);
    }
    let error = stream.coordinates(expected.len(), &mut ctx).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("list row index exceeds native input")
    );
    assert_eq!(
        error.to_string(),
        indexed.at(expected.len()).unwrap_err().to_string()
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        observations.finish().list_coordinate_scalar_calls,
        scalar_calls
    );
    #[cfg(not(debug_assertions))]
    let _ = scalar_calls;
}

#[test]
fn malformed_list_positions_return_an_error_before_child_access() {
    let mut ctx = VortexSession::default().create_execution_ctx();
    for positions in [
        PrimitiveArray::from_iter([-1i64]).into_array(),
        ConstantArray::new(-1i32, 1).into_array(),
    ] {
        let error = coordinate(&positions, 0, &mut ctx).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("list coordinate is not a nonnegative platform index"),
            "{error}"
        );
    }
}

#[test]
fn resident_list_views_read_all_integer_widths_in_place() {
    let mut ctx = VortexSession::default().create_execution_ctx();
    let elements = PrimitiveArray::from_iter(0..8i64).into_array();
    macro_rules! views {
        ($offset:ty, $size:ty) => {{
            let offsets: [$offset; 7] = [0, 5, 1, 8, 3, 1, 0];
            let sizes: [$size; 7] = [0, 2, 4, 0, 3, 2, 0];
            let offsets = PrimitiveArray::from_iter(offsets).into_array();
            let sizes = PrimitiveArray::from_iter(sizes).into_array();
            let array = ListViewArray::try_new(
                elements.clone(),
                offsets,
                sizes,
                Validity::from_iter([false, true, false, true, true, true, false]),
                &mut ctx,
            )
            .unwrap()
            .into_array()
            .slice(1..6)
            .unwrap();
            check(
                array,
                &[Some((5, 2)), None, Some((8, 0)), Some((3, 3)), Some((1, 2))],
                0,
            );
        }};
    }
    views!(u8, i64);
    views!(u16, i32);
    views!(u32, i16);
    views!(u64, i8);
    views!(i8, u64);
    views!(i16, u32);
    views!(i32, u16);
    views!(i64, u8);
}

#[test]
fn extents_reject_overflow_and_allow_an_empty_suffix() {
    let fixed = Layout::<usize>::Fixed(4);
    let view = |offsets, sizes| Layout::View { offsets, sizes };
    let read = |index: &usize| Ok(*index);
    for layout in [view(2, 3), view(5, 0), view(usize::MAX, 1), fixed] {
        let error = layout.extent(1, 4, read).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("list coordinates exceed native elements")
        );
    }
    let overflow = Layout::<usize>::Fixed(2)
        .extent(usize::MAX, usize::MAX, read)
        .unwrap_err();
    assert!(overflow.to_string().contains("list offset overflow"));
    assert_eq!(view(4, 0).extent(0, 4, read).unwrap(), (4, 0));
    assert_eq!(
        Layout::<usize>::Fixed(0)
            .extent(usize::MAX, 0, read)
            .unwrap(),
        (0, 0)
    );
}

#[test]
fn encoded_coordinates_are_observed_only_at_present_parents() {
    let mut ctx = VortexSession::default().create_execution_ctx();
    let elements = PrimitiveArray::from_iter(0..6i64).into_array();
    let array = ListViewArray::try_new(
        elements.clone(),
        ConstantArray::new(1u32, 3).into_array(),
        PrimitiveArray::from_iter([1u16, 2, 3]).into_array(),
        Validity::from_iter([true, false, true]),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    check(array, &[Some((1, 1)), None, Some((1, 3))], 4);
    let fixed =
        FixedSizeListArray::try_new(elements, 2, Validity::from_iter([true, false, true]), 3)
            .unwrap();
    check(fixed.into_array(), &[Some((0, 2)), None, Some((4, 2))], 0);
}
