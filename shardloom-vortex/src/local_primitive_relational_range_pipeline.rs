// SPDX-License-Identifier: Apache-2.0
//! Overlap one physical decoder with one reduction on the same pool.
//! The first lane owns the cursor. The second can only take the ordered
//! stream before delivery starts. A queued peer is never a dependency.
use super::{Result, failed};
use std::sync::{
    Mutex,
    mpsc::{self, Receiver},
};

#[derive(Default)]
enum Stage<T> {
    #[default]
    New,
    Opening(Receiver<T>),
    Paired,
    Inline,
}

pub(super) struct Pair<T>(Mutex<Stage<T>>);

impl<T> Default for Pair<T> {
    fn default() -> Self {
        Self(Mutex::new(Stage::New))
    }
}

pub(super) struct Outcome<R> {
    pub(super) read: Option<R>,
    pub(super) reduce: bool,
}

impl<T> Pair<T> {
    pub(super) fn run<R>(
        &self,
        read: impl FnOnce(&mut dyn FnMut(T) -> Result<()>) -> Result<R>,
        consume: &mut dyn FnMut(T) -> Result<()>,
    ) -> Result<Outcome<R>> {
        let lock = || {
            self.0
                .lock()
                .map_err(|_| failed("range pipeline lock poisoned"))
        };
        let mut stage = lock()?;
        let tx = match std::mem::replace(&mut *stage, Stage::Paired) {
            Stage::New => {
                let (tx, rx) = mpsc::sync_channel(1);
                *stage = Stage::Opening(rx);
                tx
            }
            Stage::Opening(rx) => {
                drop(stage);
                for batch in rx {
                    consume(batch)?;
                }
                return Ok(Outcome {
                    read: None,
                    reduce: true,
                });
            }
            Stage::Inline => {
                return Ok(Outcome {
                    read: None,
                    reduce: false,
                });
            }
            Stage::Paired => return Err(failed("range pipeline claimed more than twice")),
        };
        drop(stage);
        let connected = || -> Result<bool> {
            let mut stage = lock()?;
            let active = matches!(*stage, Stage::Paired);
            if !active {
                *stage = Stage::Inline;
            }
            Ok(active)
        };
        let mut send = None;
        let mut disconnected = false;
        let report = read(&mut |batch| {
            let paired = if let Some(active) = send {
                active
            } else {
                let active = connected()?;
                send = Some(active);
                active
            };
            if paired {
                tx.send(batch).map_err(|_| {
                    disconnected = true;
                    failed("range reduction stopped before decoder")
                })
            } else {
                consume(batch)
            }
        });
        // Empty ranges still have one reduction. Drop the only sender on
        // every exit, including unwind. If the peer failed its own ordered
        // completion carries the original cause, not a channel error.
        let paired = send.map_or_else(connected, Ok)?;
        Ok(Outcome {
            read: if disconnected { None } else { Some(report?) },
            reduce: !paired,
        })
    }
}

#[cfg(test)]
#[path = "local_primitive_relational_range_pipeline_tests.rs"]
mod tests;
