//! Development-only capture of a synchronous native consumer. Keep the exact
//! frozen declaration and the original, already credited immutable owners.
//! A worker or a different aggregate cannot contribute to this caller's slot.
use super::{Arc, ArrayRef, NativeExecutionContext, Program, ReservedVec, Result, SharedRef, Spec};
use std::cell::RefCell;

thread_local! {
    static CAPTURE: RefCell<Option<(Arc<Spec>, ReservedVec<ArrayRef>)>> = const { RefCell::new(None) };
}

pub(in crate::local_primitives) fn during<T>(
    program: &Program,
    context: &NativeExecutionContext<'_>,
    run: impl FnOnce() -> Result<T>,
) -> Result<(T, ReservedVec<ArrayRef>)> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CAPTURE.take();
        }
    }
    assert_eq!(context.compute_lanes(), 1);
    let input = ReservedVec::new(context.memory())?;
    assert!(
        CAPTURE
            .replace(Some((program.spec.clone(), input)))
            .is_none()
    );
    let _reset = Reset;
    let result = run()?;
    let (_, saved) = CAPTURE.take().expect("active aggregate capture");
    Ok((result, saved))
}

pub(super) fn completed(
    spec: &SharedRef<'_, Spec>,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    CAPTURE.with_borrow_mut(|slot| {
        if let SharedRef::Shared(bound) = spec
            && let Some((expected, saved)) = slot
            && Arc::ptr_eq(bound, expected)
        {
            context.check_cancelled()?;
            saved.push(input.clone())?;
        }
        Ok(())
    })
}
