use felixd_core::snapshot::{self, Manifest, SnapshotHeader, Taken};

use super::{Finder, Found, Rendered};

fn manifest(epoch: u64, input_offset: u64) -> Vec<u8> {
    snapshot::encode_manifest(&Manifest {
        taken: Taken {
            header: SnapshotHeader {
                input_offset,
                output_tail: input_offset + 1,
                outstanding: 0,
                alarm: None,
            },
            epoch,
        },
        chunks: Vec::new(),
        abi: None,
        addresses: Vec::new(),
    })
}

/// What a finder makes of `records`, oldest first, read newest first.
fn find(at: Option<u64>, records: &[Vec<u8>]) -> Option<Found> {
    let mut finder = Finder::new(at);
    records
        .iter()
        .enumerate()
        .rev()
        .find_map(|(offset, record)| finder.see(offset as u64, record).unwrap())
}

fn rendered(input: u64, snapshot: u64, text: &str) -> Option<Found> {
    Some(Found::Rendered(Rendered {
        input,
        stream: String::new(),
        snapshot,
        text: text.to_owned(),
        appended: None,
    }))
}

#[test]
fn the_latest_snapshot_is_read_with_the_rendering_after_it() {
    let records = [
        snapshot::encode_chunk(1, &snapshot::sha256(b"a"), b"a"),
        manifest(1, 4),
        snapshot::encode_rendering(1, 4, "{\"n\":4}"),
        manifest(1, 9),
        snapshot::encode_rendering(1, 9, "{\"n\":9}"),
    ];
    assert_eq!(find(None, &records), rendered(9, 3, "{\"n\":9}"));
}

#[test]
fn an_input_picks_the_latest_snapshot_at_or_below_it() {
    let records = [
        manifest(1, 4),
        snapshot::encode_rendering(1, 4, "{\"n\":4}"),
        manifest(1, 9),
        snapshot::encode_rendering(1, 9, "{\"n\":9}"),
    ];
    assert_eq!(find(Some(8), &records), rendered(4, 0, "{\"n\":4}"));
    assert_eq!(find(Some(9), &records), rendered(9, 2, "{\"n\":9}"));
    assert_eq!(find(Some(3), &records), None);
}

#[test]
fn a_snapshot_without_a_rendering_after_it_has_none() {
    let records = [
        manifest(1, 4),
        snapshot::encode_rendering(1, 4, "{\"n\":4}"),
        manifest(1, 9),
    ];
    assert_eq!(
        find(None, &records),
        Some(Found::Unrendered {
            input: 9,
            snapshot: 2
        })
    );
}

#[test]
fn a_rendering_of_another_writer_or_input_is_not_the_snapshots() {
    // A later owner's chunks may land between a manifest and anything after
    // it; only the record right after, from the same writer and of the same
    // input, renders it.
    for after in [
        snapshot::encode_rendering(2, 9, "{}"),
        snapshot::encode_rendering(1, 8, "{}"),
    ] {
        let records = [manifest(1, 9), after];
        assert_eq!(
            find(None, &records),
            Some(Found::Unrendered {
                input: 9,
                snapshot: 0
            })
        );
    }
    let records = [
        manifest(1, 9),
        snapshot::encode_chunk(2, &snapshot::sha256(b"a"), b"a"),
        snapshot::encode_rendering(1, 9, "{}"),
    ];
    assert_eq!(
        find(None, &records),
        Some(Found::Unrendered {
            input: 9,
            snapshot: 0
        })
    );
}
