//! A necessary branch domain may discard impossible inputs only.
use super::*;

#[test]
fn ranges_on_one_side_allow_complete_membership_on_the_other() {
    use crate::relational_query::VortexRelationalFilter;
    let keys = [
        Some(2),
        Some(2),
        Some(2),
        None,
        Some(4),
        Some(2),
        Some(2),
        Some(2),
    ];
    let left = key_fixture(&keys);
    let right = key_fixture(&keys);
    for (ranges, labels) in [("left_other", "right_other"), ("right_other", "left_other")] {
        let member = |n| cmp_i64(labels, ComparisonOp::Eq, n);
        let predicate = or(
            and_expr(
                cmp_i64(ranges, ComparisonOp::Lt, 2),
                or(member(0), member(1)),
            ),
            and_expr(
                cmp_i64(ranges, ComparisonOp::Gt, 5),
                or(member(1), member(7)),
            ),
        );
        let plan = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: joined(&left, &right, JoinKind::Inner),
            predicate,
        }));
        let prepared = prepare(&[&left, &right], &plan);
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let mut actual = json_rows(&output)
            .into_iter()
            .map(|r| (r[ranges].as_u64().unwrap(), r[labels].as_u64().unwrap()))
            .collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(
            actual,
            [
                (0, 0),
                (0, 1),
                (1, 0),
                (1, 1),
                (6, 1),
                (6, 7),
                (7, 1),
                (7, 7)
            ]
        );
        let report = output.execution.input.as_ref().unwrap();
        assert_eq!(report.columnar_row_groups_total, 8);
        // Only two groups can satisfy membership. Each group on the
        // other side includes a live join key, isolating this proof.
        assert_eq!(report.columnar_row_groups_read, 6);
        assert_eq!(report.columnar_row_groups_pruned, 0);
        super::super::super::decisions_tests::assert_regions(
            &output,
            4,
            2,
            shardloom_core::native_io_decisions::NativeIoDecisionReason::ExclusionNotProved,
        );
    }
}

#[test]
fn incomplete_membership_does_not_publish_a_prefix_of_an_arm() {
    use crate::relational_query::VortexRelationalFilter;
    let keys = [Some(1); 8];
    let left = key_fixture(&keys);
    let right = key_fixture(&keys);
    let member = |n| cmp_i64("right_other", ComparisonOp::Eq, n);
    let tail = (1..=17).fold(member(0), |acc, n| or(acc, member(n * 10)));
    for other in [
        or(member(0), cmp_i64("right_other", ComparisonOp::GtEq, 4)),
        or(member(0), cmp_i64("left_other", ComparisonOp::Lt, 1)),
        or(tail, member(4)),
    ] {
        let predicate = or(
            and_expr(cmp_i64("left_other", ComparisonOp::Lt, 1), other),
            and_expr(cmp_i64("left_other", ComparisonOp::Gt, 6), member(7)),
        );
        let plan = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: joined(&left, &right, JoinKind::Inner),
            predicate,
        }));
        let prepared = prepare(&[&left, &right], &plan);
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&output);
        assert!(
            rows.iter()
                .any(|r| r["left_other"] == 0 && r["right_other"] == 4)
        );
        assert!(
            rows.iter()
                .any(|r| r["left_other"] == 7 && r["right_other"] == 7)
        );
        assert_eq!(
            output
                .execution
                .input
                .as_ref()
                .unwrap()
                .columnar_row_groups_read,
            8
        );
    }
}
