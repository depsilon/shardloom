use super::*;
use shardloom_exec::compute_pool::CancellationToken;

fn star(rows: &[u64]) -> Graph {
    let mut inputs = [Input::default(); LIMIT];
    let n = rows.len();
    for (i, &rows) in rows.iter().enumerate() {
        inputs[i] = Input {
            rows,
            width: 8,
            neighbors: if i == 0 { (1 << n) - 2 } else { 1 },
        };
    }
    Graph {
        inputs,
        len: rows.len(),
        available: u64::MAX,
    }
}

#[test]
fn search_charges_every_connected_order_once_and_preserves_greedy_ties() {
    for n in 3..=LIMIT {
        let g = star(&[19; LIMIT][..n]);
        let greedy = (0..n).rev().collect::<Vec<_>>();
        assert!(g.score(&greedy).is_none());
        let mut path = vec![1, 0];
        path.extend((2..n).rev());
        let original = path.clone();
        let (old, new, considered) = g
            .choose(&mut path, &CancellationToken::default())
            .unwrap()
            .unwrap();
        // A star starts at its center or with any leaf followed by its center.
        let expected = if n <= EXHAUSTIVE {
            2 * (1..n as u64).product::<u64>()
        } else {
            n as u64
        };
        assert_eq!(considered, expected);
        assert_eq!(old, new);
        assert_eq!(path, original);
    }
}

#[test]
fn search_keeps_checked_population_order_if_cancelled_unfunded_or_unrepresentable() {
    let mut g = star(&[512, 4, 128]);
    let mut order = [1, 0, 2];
    let cancel = CancellationToken::default();
    cancel.cancel();
    assert!(g.choose(&mut order, &cancel).is_err());
    assert_eq!(order, [1, 0, 2]);
    let cancel = CancellationToken::default();
    g.available = 1;
    let _ = g.choose(&mut order, &cancel).unwrap();
    assert_eq!(order, [1, 0, 2]);
    g.available = u64::MAX;
    g.inputs[0].rows = u64::MAX;
    assert!(g.choose(&mut order, &cancel).unwrap().is_none());
    assert_eq!(order, [1, 0, 2]);
    g.inputs[0].rows = 512;
    let (old, new, _) = g.choose(&mut order, &cancel).unwrap().unwrap();
    assert_eq!(order, [0, 1, 2]);
    assert_eq!((old.build_rows, new.build_rows), (640, 132));
    assert_eq!((old.probes, new.probes), (8, 516));
    assert!(old.build_bytes > new.build_bytes);
}

#[test]
fn estimate_distinguishes_nulls_extrema_and_unknown_selectivity() {
    use ComparisonOp::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    let lo = i128::from(i64::MIN);
    let hi = i128::from(i64::MAX);
    let all = (lo, hi, u64::MAX);
    assert_eq!(selected(all, Lt, lo), None);
    assert_eq!(selected(all, Gt, hi), None);
    assert_eq!(selected(all, GtEq, hi), Some(1));
    assert_eq!(selected(all, LtEq, hi), Some(u64::MAX));
    assert_eq!(
        selected((0, i128::from(u64::MAX), 100), Eq, i128::from(u64::MAX)),
        Some(1)
    );
    assert_eq!(selected((-8, 7, 5), Lt, 0), Some(3));
    assert_eq!(selected((8, 8, 15), Eq, 8), Some(15));
    assert_eq!(selected((8, 8, 15), NotEq, 8), None);
    assert_eq!(selected((1, 3, 3), Eq, 7), None);
}

#[test]
fn complete_integer_domains_reveal_unavoidable_repetition() {
    assert_eq!(forced_duplicates(None), Some(false));
    assert_eq!(forced_duplicates(Some((7, 7, 1))), Some(false));
    assert_eq!(forced_duplicates(Some((7, 7, 2))), Some(true));
    assert_eq!(forced_duplicates(Some((-2, 4, 7))), Some(false));
    assert_eq!(forced_duplicates(Some((-2, 4, 8))), Some(true));
    assert_eq!(forced_duplicates(Some((2, 1, 3))), None);
    assert_eq!(
        forced_duplicates(Some((i128::from(i64::MIN), i128::from(i64::MAX), u64::MAX))),
        Some(false)
    );
}
