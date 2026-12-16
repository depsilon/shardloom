//! One resident traversal for a single frame, compatible outputs and ordered error recovery.

use super::{Window, Writer, failed, frame, native_relational_order::Rows};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;

impl Window<'_> {
    pub(super) fn evaluate_frames(
        &self,
        functions: &[usize],
        rows: Rows<'_>,
        peers: &[usize],
        values: &mut Writer<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut start = 0;
        while start < functions.len() {
            let function = functions[start];
            let Some(primary) = &self.spec.frames[function] else {
                start += 1;
                continue;
            };
            let mut end = start + 1;
            while end < functions.len() {
                if (end - start).is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let Some(companion) = &self.spec.frames[functions[end]] else {
                    break;
                };
                if !frame::can_share(primary, companion) {
                    break;
                }
                end += 1;
            }
            let family = &functions[start..end];
            let cutoff = self.evaluate_family(family, rows, peers, values, context)?;
            // Restore function-major error precedence using the same traversal.
            // The first owner's state and temporary observations are gone.
            for member in &family[cutoff..] {
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.window_exceptional_suffix_functions += 1;
                });
                self.evaluate_family(std::slice::from_ref(member), rows, peers, values, context)?;
            }
            start = end;
        }
        Ok(())
    }

    /// Return the earliest companion that needs its own ordered evaluation.
    fn evaluate_family(
        &self,
        functions: &[usize],
        rows: Rows<'_>,
        peers: &[usize],
        values: &mut Writer<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<usize> {
        let shared = functions.len() > 1;
        if shared {
            check_companion_cancelled(context)?;
        }
        let primary = self.bound_frame(functions[0])?;
        let mut cursor = frame::Cursor::default();
        let mut state = frame::State::new(primary, context.memory())?;
        let mut input = frame::Resident::for_frame(rows, &self.table, primary, context)?;
        let mut peer_edge = |index| Ok(peers.get(index).copied().unwrap_or(rows.len()));
        let mut peer = 0;
        let mut cutoff = functions.len();
        let mut companions_since_check = 0usize;
        #[cfg(all(test, debug_assertions))]
        if shared {
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.window_shared_groups += 1;
                counts.window_shared_outputs += functions.len() as u64;
            });
        }
        for position in 0..rows.len() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            while peers[peer + 1] <= position {
                peer += 1;
            }
            let at = frame::Position {
                rows: rows.len(),
                peer_start: peers[peer],
                peer_end: peers[peer + 1],
                peer,
                row: position,
            };
            let range = cursor.advance(&primary.frame, &at, &mut input, &mut peer_edge, context)?;
            let ranges = frame::intervals(range, &at, primary.frame.exclusion);
            let (value, summary) =
                state.advance(ranges, primary, rows.len(), &mut input, context)?;
            let value = value.map_source(
                |at| {
                    rows.get(at)
                        .ok_or_else(|| failed("selected window position exceeds its partition"))
                },
                context,
            )?;
            write(values, functions[0], rows.at(position), value)?;
            for (member, &function) in functions.iter().enumerate().take(cutoff).skip(1) {
                if companions_since_check == 1024 {
                    check_companion_cancelled(context)?;
                    companions_since_check = 0;
                }
                companions_since_check += 1;
                let companion = self.bound_frame(function)?;
                if state
                    .finish_shared(primary, companion, summary, context)
                    .and_then(|value| write(values, function, rows.at(position), value))
                    .is_err()
                {
                    // Retain only the earliest member index, not a diagnostic
                    // allocation. Earlier declarations must finish first.
                    cutoff = member;
                    break;
                }
            }
        }
        Ok(cutoff)
    }

    fn bound_frame(&self, function: usize) -> Result<&frame::Spec> {
        self.spec.frames[function]
            .as_ref()
            .ok_or_else(|| failed("bound window frame is absent"))
    }
}

fn check_companion_cancelled(context: &NativeExecutionContext<'_>) -> Result<()> {
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.window_companion_cancellation_checks += 1;
    });
    context.check_cancelled()
}

fn write(values: &mut Writer<'_>, index: usize, row: usize, value: frame::Value) -> Result<()> {
    values.set_frame(index, row, value)?;
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.window_resident_frame_writes += 1;
    });
    Ok(())
}
