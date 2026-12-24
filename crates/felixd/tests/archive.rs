//! The archive tier (#76): every Nth snapshot copied whole to `wl.<id>.arch`
//! and kept under its own retention.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;

use common::{ID, INPUT, TestFelix, eventually, test_felix};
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

fn at(t: &TestFelix, args: &[&str]) -> (bool, String, String) {
    let out = t
        .felixd(&["at", ID])
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).trim().to_owned(),
        String::from_utf8_lossy(&out.stderr).trim().to_owned(),
    )
}

/// `felixd at` reads a past state from the archive once `.snap` no longer
/// holds a snapshot of it, and from `.snap` while that is newer.
#[tokio::test(flavor = "multi_thread")]
async fn at_reads_a_past_state_from_the_archive_after_the_snapshot_stream_drops_it() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1",
            "--render",
            "--keep-snapshots",
            "1",
            "--archive-every",
            "3",
        ],
    )
    .await;
    let _agent = t.start_agent();
    t.publish_all(
        INPUT,
        inputs(&["chunks:2", "touch:0", "touch:1", "touch:0"]),
    )
    .await;
    let offsets: Vec<u64> = t.read_all(INPUT).await.iter().map(|(o, _)| *o).collect();
    let snapshots = names::snapshot_stream(ID);
    // The first and the fourth snapshot are archived. Once `.snap` trims, it
    // holds none of the first two inputs: the newest snapshot keeps the
    // chunks it shares with the third.
    eventually("a trimmed snapshot stream", SOON, || async {
        let (kept, _) = manifests(&t, &snapshots).await;
        let (archived, _) = manifests(&t, &names::archive_stream(ID)).await;
        (archived.len() == 2
            && !kept.is_empty()
            && kept
                .iter()
                .all(|(_, m)| m.taken.header.input_offset > offsets[1]))
        .then_some(())
    })
    .await;
    let (ok, past, said) = at(&t, &["--to", &offsets[1].to_string()]);
    assert!(ok, "{said}");
    assert!(
        said.contains(&format!(
            "after input {}, from the snapshot at {}:",
            offsets[0],
            names::archive_stream(ID)
        )),
        "{said}"
    );
    let (ok, latest, said) = at(&t, &[]);
    assert!(ok, "{said}");
    // The fourth is on both: `.snap` is read.
    assert!(
        said.contains(&format!(
            "after input {}, from the snapshot at {snapshots}:",
            offsets[3]
        )),
        "{said}"
    );
    assert_ne!(past, latest);
}
