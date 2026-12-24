//! The archive tier (#76): every Nth snapshot copied whole to `wl.<id>.arch`
//! and kept under its own retention.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::{ID, INPUT, eventually, test_felix};
use felixd_core::names;
use felixd_core::snapshot::{self, Manifest};

const SOON: Duration = Duration::from_secs(60);

fn inputs(payloads: &[&str]) -> Vec<Vec<u8>> {
    payloads.iter().map(|p| p.as_bytes().to_vec()).collect()
}

/// The manifests on `stream`, by offset, and the offsets of its chunk
/// records.
async fn manifests(t: &common::TestFelix, stream: &str) -> (Vec<(u64, Manifest)>, Vec<u64>) {
    let mut manifests = Vec::new();
    let mut chunks = Vec::new();
    for (offset, record) in t.read_readable(stream).await {
        match snapshot::decode(&record).unwrap() {
            snapshot::Record::Manifest(m) => manifests.push((offset, m)),
            snapshot::Record::Chunk { .. } => chunks.push(offset),
            _ => {}
        }
    }
    (manifests, chunks)
}

#[tokio::test(flavor = "multi_thread")]
async fn every_second_snapshot_is_archived_whole_and_the_archive_keeps_its_own_count() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1",
            "--archive-every",
            "2",
            "--keep-archive",
            "2",
        ],
    )
    .await;
    let _agent = t.start_agent();
    // Four chunks, then one changed chunk at a time: `.snap` writes only
    // the changed one, the archive every chunk.
    t.publish_all(
        INPUT,
        inputs(&["chunks:4", "touch:1", "touch:2", "touch:3", "touch:0", "x"]),
    )
    .await;
    let archive = names::archive_stream(ID);
    eventually("six snapshots", SOON, || async {
        let (snapshots, _) = manifests(&t, &names::snapshot_stream(ID)).await;
        (snapshots.len() >= 6).then_some(())
    })
    .await;
    // The first snapshot, the third and the fifth were archived, and the
    // first was trimmed once the archive held three.
    let (archived, chunks) = eventually("a trimmed archive", SOON, || async {
        let (archived, chunks) = manifests(&t, &archive).await;
        (archived.len() == 2).then_some((archived, chunks))
    })
    .await;
    let (snapshots, _) = manifests(&t, &names::snapshot_stream(ID)).await;
    let by_input: HashMap<u64, &Manifest> = snapshots
        .iter()
        .map(|(_, m)| (m.taken.header.input_offset, m))
        .collect();
    let steps: Vec<u64> = archived
        .iter()
        .map(|(_, m)| m.taken.header.input_offset)
        .collect();
    let mut stepped: Vec<u64> = by_input.keys().copied().collect();
    stepped.sort_unstable();
    assert_eq!(steps, [stepped[2], stepped[4]], "{stepped:?}");
    for (offset, archived) in &archived {
        // The same state as the snapshot on `.snap`, every chunk of it on
        // the archive, below its manifest.
        let on_snap = by_input[&archived.taken.header.input_offset];
        let hashes = |m: &Manifest| m.chunks.iter().map(|c| c.sha256).collect::<Vec<_>>();
        assert_eq!(hashes(archived), hashes(on_snap));
        assert_eq!(archived.chunks.len(), 4);
        for chunk in &archived.chunks {
            assert!(chunks.contains(&chunk.offset) && chunk.offset < *offset);
        }
    }
    // A stamp follows each archived manifest, with when its last input was
    // appended.
    let appended: HashMap<u64, u64> = t
        .felix
        .read_range(INPUT, 0, t.felix.tail(INPUT).await.unwrap())
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.offset, r.timestamp_micros))
        .collect();
    let records: HashMap<u64, Vec<u8>> = t.read_readable(&archive).await.into_iter().collect();
    for (offset, archived) in &archived {
        let input = archived.taken.header.input_offset;
        assert_eq!(
            snapshot::decode(&records[&(offset + 1)]).unwrap(),
            snapshot::Record::Stamp {
                epoch: archived.taken.epoch,
                input_offset: input,
                micros: appended[&input],
            }
        );
    }
}
