//! One peer traversal for resident and stored analytic groups.
//! Ranking may need ties without a frame ever reading a peer index.

use super::{Function, Group, NativeExecutionContext, PeerRow, Result, Spec, failed};
use crate::relational_query::{
    VortexRelationalFrameExclusion as Exclusion, VortexRelationalFrameUnit as Unit,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Peers {
    PositionsOnly,
    Compare,
    Index,
}

#[derive(Clone, Copy)]
pub(super) struct Evaluation {
    peers: Peers,
    pub(super) ranking: bool,
    pub(super) frames: bool,
}

impl Group {
    pub(super) fn evaluation(
        &self,
        spec: &Spec,
        comparisons_prevalidated: bool,
    ) -> Result<Evaluation> {
        // Preserve fallible comparisons even when no function reads ties.
        let mut compare = !comparisons_prevalidated;
        let mut index = false;
        let mut ranking = false;
        let mut frames = false;
        for &function in &self.functions {
            match spec.functions[function] {
                Function::Rank
                | Function::DenseRank
                | Function::PercentRank
                | Function::CumeDist => {
                    compare = true;
                    ranking = true;
                }
                Function::RowNumber
                | Function::Lag { .. }
                | Function::Lead { .. }
                | Function::Ntile { .. } => {
                    ranking = true;
                }
                Function::Framed(_) => {
                    let frame = &spec.frames[function]
                        .as_ref()
                        .ok_or_else(|| failed("bound window frame is absent"))?
                        .frame;
                    frames = true;
                    index |= !matches!(
                        (frame.unit, frame.exclusion),
                        (Unit::Rows, Exclusion::NoOthers | Exclusion::CurrentRow)
                    );
                }
                // Fill validates strict temporal order itself.
                Function::Fill { .. } => {}
            }
        }
        let peers = if index {
            Peers::Index
        } else if compare {
            Peers::Compare
        } else {
            Peers::PositionsOnly
        };
        Ok(Evaluation {
            peers,
            ranking,
            frames,
        })
    }
}

impl Evaluation {
    pub(super) fn indexed(self) -> bool {
        self.peers == Peers::Index
    }

    pub(super) fn visit(
        self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        mut same_order: impl FnMut(usize, usize) -> Result<bool>,
        mut boundary: impl FnMut(usize) -> Result<()>,
        mut emit: impl FnMut(PeerRow) -> Result<()>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if !self.ranking && self.peers == Peers::PositionsOnly {
            return Ok(());
        }
        let mut start = 0;
        let mut dense_rank = 0_u64;
        while start < rows {
            context.check_cancelled()?;
            let mut end = rows;
            if self.peers != Peers::PositionsOnly {
                end = start + 1;
                while end < rows {
                    #[cfg(all(test, debug_assertions))]
                    crate::local_primitives::native_relational_observation::record(|counts| {
                        counts.window_peer_comparisons += 1;
                    });
                    if !same_order(start, end)? {
                        break;
                    }
                    if end.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    end += 1;
                }
            }
            if self.indexed() {
                boundary(start)?;
            }
            if self.ranking {
                dense_rank = dense_rank
                    .checked_add(1)
                    .ok_or_else(|| failed("window dense rank overflow"))?;
                for position in start..end {
                    if position.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    emit(PeerRow {
                        rows,
                        position,
                        peer_start: start,
                        peer_end: end,
                        dense_rank,
                    })?;
                }
            }
            start = end;
        }
        if self.indexed() {
            boundary(rows)?;
        }
        Ok(())
    }
}
