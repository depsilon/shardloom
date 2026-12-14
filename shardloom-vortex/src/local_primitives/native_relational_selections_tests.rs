use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;

#[test]
fn selector_groups_keep_only_real_permutations_and_stable_ties() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (ids, expected) in [
                (vec![], vec![]),
                (
                    vec![0, 0, 0, 3, 3, 7],
                    vec![(0, vec![0, 1, 2]), (3, vec![3, 4]), (7, vec![5])],
                ),
                (
                    vec![0, 0, 0, 3, 3, 0],
                    vec![(0, vec![0, 1, 2, 5]), (3, vec![3, 4])],
                ),
                (
                    vec![3, 0, 3, 0, 1, 0],
                    vec![(0, vec![1, 3, 5]), (1, vec![4]), (3, vec![0, 2])],
                ),
            ] {
                let mut values = ReservedVec::new(context.memory())?;
                values.reserve(ids.len())?;
                values.values.extend_from_slice(&ids);
                let ordinals = GroupOrdinals::Grouped(values);
                let before = memory.snapshot().reserved_bytes;
                let groups = Groups::new(&ordinals, context)?;
                assert_eq!(memory.snapshot().reserved_bytes == before, ids.is_sorted());
                let mut visited = Vec::new();
                groups.visit(|group, rows| {
                    visited.push((
                        group,
                        (0..rows.len()).map(|i| rows.at(i)).collect::<Vec<_>>(),
                    ));
                    Ok(())
                })?;
                assert_eq!(visited, expected);
                drop(groups);
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
