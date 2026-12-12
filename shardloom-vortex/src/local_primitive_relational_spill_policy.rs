//! Keep native run permissions, quota and cancellation attached to the plan.
//! Primitive declarations can have a smaller disk quota than the public
//! relational constructor accepts. Never round it up or silently drop it.

use super::{
    CancellationToken, MemoryLease, NativeExecutionContext, ResidentVortexSession, Result,
    VortexQueryPrimitiveRequest, failed,
};
use crate::{
    local_primitives::native_relational_spill::State, query_spill_quota::Owner,
    relational_query::VortexRelationalSpillPolicy as Policy,
};
use std::sync::{Arc, atomic::AtomicBool};

struct PrimitiveOwner {
    quota: Owner,
    cancellation: Arc<AtomicBool>,
}

pub(super) struct BoundSpill {
    pub(super) policy: Policy,
    primitive: Option<PrimitiveOwner>,
    _metadata: MemoryLease,
}

impl BoundSpill {
    fn bind(
        session: &ResidentVortexSession,
        policy: Policy,
        primitive: Option<PrimitiveOwner>,
    ) -> Result<Self> {
        if policy.buffer_bytes > session.memory().snapshot().limit_bytes {
            return Err(failed(
                "spill buffer threshold exceeds the query memory grant",
            ));
        }
        let metadata = session.memory().reserve(
            (policy.workspace.capacity() as u64)
                .checked_add(1024)
                .ok_or_else(|| failed("spill configuration capacity overflow"))?,
        )?;
        Ok(Self {
            policy,
            primitive,
            _metadata: metadata,
        })
    }

    pub(super) fn relational(session: &ResidentVortexSession, policy: Policy) -> Result<Self> {
        let policy = Policy::new(policy.workspace, policy.quota_bytes, policy.buffer_bytes)?;
        Self::bind(session, policy, None)
    }

    pub(super) fn from_request(
        request: &VortexQueryPrimitiveRequest,
        session: &ResidentVortexSession,
    ) -> Result<Option<Self>> {
        use crate::VortexQueryPrimitiveKind as Kind;
        let (workspace, quota_bytes, buffer_bytes, owner, cancellation) = match request.kind {
            Kind::SortRows => {
                let Some(spill) = request
                    .sort_rows
                    .as_ref()
                    .and_then(|sort| sort.spill.as_ref())
                else {
                    return Ok(None);
                };
                crate::VortexSortSpillPolicy::validate_resources(
                    &spill.workspace,
                    spill.quota_bytes,
                    spill.memory_bytes,
                )?;
                (
                    &spill.workspace,
                    spill.quota_bytes,
                    spill.memory_bytes,
                    &spill.quota_owner,
                    &spill.cancellation,
                )
            }
            Kind::SimpleAggregate => {
                let Some(spill) = request
                    .simple_aggregate
                    .as_ref()
                    .and_then(|aggregate| aggregate.spill.as_ref())
                else {
                    return Ok(None);
                };
                crate::VortexAggregateSpillPolicy::validate_resources(
                    &spill.workspace,
                    spill.quota_bytes,
                    spill.memory_bytes,
                )?;
                (
                    &spill.workspace,
                    spill.quota_bytes,
                    spill.memory_bytes,
                    &spill.quota_owner,
                    &spill.cancellation,
                )
            }
            _ => return Ok(None),
        };
        // The original quota applies even when it cannot hold a single run.
        Self::bind(
            session,
            Policy {
                workspace: workspace.clone(),
                quota_bytes,
                buffer_bytes,
            },
            Some(PrimitiveOwner {
                quota: owner.clone(),
                cancellation: Arc::clone(cancellation),
            }),
        )
        .map(Some)
    }

    pub(super) fn is_primitive(&self) -> bool {
        self.primitive.is_some()
    }

    pub(super) fn token(spill: Option<&Self>, parent: &CancellationToken) -> CancellationToken {
        match spill.and_then(|spill| spill.primitive.as_ref()) {
            Some(owner) => CancellationToken::from_shared_flag_with_parent(
                Arc::clone(&owner.cancellation),
                parent,
            ),
            None => parent.clone(),
        }
    }

    pub(super) fn start(&self, context: &NativeExecutionContext<'_>) -> Result<State> {
        match &self.primitive {
            Some(owner) => State::with_quota_owner(&self.policy, context, owner.quota.clone()),
            None => State::new(&self.policy, context),
        }
    }
}
