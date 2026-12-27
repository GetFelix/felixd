use std::cell::Cell;
use std::convert::Infallible;

use felixd_core::gaps::after_last;

use super::*;

/// What [`after_last`] finds below `end`, and how many reads it took.
async fn find(records: &[u64], end: u64) -> (u64, u32) {
    let reads = Cell::new(0);
    let found = after_last(end, |from| {
        reads.set(reads.get() + 1);
        let first = records.iter().copied().find(|&at| at >= from && at < end);
        async move { Ok::<_, Infallible>(first) }
    });
    let Ok(found) = found.await;
    (found, reads.get())
}

#[tokio::test]
async fn the_last_record_is_found_wherever_it_lies() {
    assert_eq!(find(&[], 0).await.0, 0);
    assert_eq!(find(&[], 1000).await.0, 0);
    for last in [0, 1, 15, 16, 17, 500, 998, 999] {
        assert_eq!(find(&[0, last], 1000).await.0, last + 1, "{last}");
    }
    let dense: Vec<u64> = (0..=700).collect();
    assert_eq!(find(&dense, 1000).await.0, 701);
}

#[tokio::test]
async fn millions_of_empty_offsets_take_few_reads() {
    let (found, reads) = find(&[3, 13], 8 << 20).await;
    assert_eq!(found, 14);
    assert!(reads < 60, "{reads}");
}

#[test]
fn a_noted_stretch_is_crossed_at_once() {
    let gaps = Gaps::default();
    assert_eq!(gaps.below("out", 900), 900);
    gaps.note("out", 14, 900);
    assert_eq!(gaps.below("out", 900), 14);
    assert_eq!(gaps.below("out", 500), 14);
    assert_eq!(gaps.below("out", 14), 14);
    assert_eq!(gaps.below("out", 10), 10);
    assert_eq!(gaps.below("out", 901), 901);
    assert_eq!(gaps.below("snap", 500), 500);
}

#[test]
fn stretches_that_touch_become_one_and_the_lowest_go_first() {
    let gaps = Gaps::default();
    gaps.note("out", 14, 900);
    gaps.note("out", 900, 1800);
    assert_eq!(gaps.below("out", 1800), 14);
    gaps.note("out", 20, 20);
    for n in 1..=KEPT as u64 {
        gaps.note("out", n * 10_000, n * 10_000 + 5);
    }
    assert_eq!(gaps.below("out", 1800), 1800);
    assert_eq!(gaps.below("out", 10_005), 10_000);
}

#[test]
fn a_stream_made_again_under_its_name_starts_over() {
    let gaps = Gaps::default();
    gaps.note("out", 14, 900);
    gaps.seen_tail("out", 900);
    gaps.seen_tail("snap", 3);
    assert_eq!(gaps.below("out", 20), 14);
    gaps.seen_tail("out", 20);
    assert_eq!(gaps.below("out", 20), 20);
}
