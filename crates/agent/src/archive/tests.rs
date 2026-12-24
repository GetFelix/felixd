use super::*;

fn kept(offset: u64, step: u64, chunks: &[u64]) -> Kept {
    Kept {
        offset,
        epoch: 1,
        step,
        chunks: chunks.to_vec(),
    }
}

fn archived(step: u64, micros: Option<u64>) -> Archived {
    Archived {
        kept: kept(0, step, &[]),
        micros,
    }
}

#[test]
fn the_floor_keeps_every_chunk_of_a_kept_snapshot_written_out_of_order() {
    // A superseded holder's chunks (10..12), the new holder's chunks and
    // manifest (12..15), then the superseded holder's manifest (15). The
    // new holder's is the older manifest of the two kept, and the other's
    // chunks sit below it.
    let found = [
        kept(15, 40, &[10, 11]),
        kept(14, 38, &[12, 13]),
        kept(9, 30, &[6, 7, 8]),
    ];
    assert_eq!(floor(&found, 2), Some(10));
    assert_eq!(floor(&found, 3), Some(6));
}

#[test]
fn a_second_copy_of_one_snapshot_does_not_push_out_an_older_one() {
    let found = [
        kept(20, 50, &[18, 19]),
        kept(17, 50, &[15, 16]),
        kept(14, 40, &[12, 13]),
    ];
    // Two inputs kept: both copies of 50, and 40.
    assert_eq!(floor(&found, 2), Some(12));
    assert_eq!(floor(&found, 1), Some(15));
}

#[test]
fn no_floor_until_the_archive_covers_enough_inputs() {
    let found = [kept(20, 50, &[18, 19]), kept(17, 50, &[15, 16])];
    assert_eq!(floor(&found, 2), None);
    assert_eq!(floor(&[], 1), None);
    assert_eq!(floor(&found, 0), None);
}

#[test]
fn a_first_snapshot_is_archived_by_inputs_behind() {
    let every_ten = Interval {
        inputs: 10,
        ms: None,
    };
    assert!(first_is_due(None, 3, every_ten, 5, None));
    let newest = archived(100, None);
    assert!(!first_is_due(Some(&newest), 3, every_ten, 129, None));
    assert!(first_is_due(Some(&newest), 3, every_ten, 130, None));
}

#[test]
fn a_first_snapshot_is_archived_by_time_when_snapshots_are_by_time() {
    // Snapshots every second by time; few inputs arrive, so the inputs
    // behind never reach 3 x 1000.
    let by_time = Interval {
        inputs: 1000,
        ms: Some(1000),
    };
    let newest = archived(100, Some(5_000_000));
    assert!(!first_is_due(
        Some(&newest),
        3,
        by_time,
        104,
        Some(7_999_999)
    ));
    assert!(first_is_due(
        Some(&newest),
        3,
        by_time,
        104,
        Some(8_000_000)
    ));
    // Without the time on either side, only the inputs count.
    assert!(!first_is_due(
        Some(&archived(100, None)),
        3,
        by_time,
        104,
        Some(9_000_000)
    ));
    assert!(!first_is_due(Some(&newest), 3, by_time, 104, None));
}
