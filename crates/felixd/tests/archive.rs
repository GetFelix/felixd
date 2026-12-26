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
/// holds a snapshot of it, and from `.snap` while that is newer. A replay
/// restores the archived snapshot.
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
    // A replay to that input restores the archived snapshot and finds the
    // same state. With the inputs up to it gone, as `keep_snapshots` may
    // leave them, it could not start from the initial state.
    let tail = t.felix.tail(INPUT).await.unwrap();
    t.felix
        .trim_before(INPUT, offsets[1], tail)
        .await
        .expect("trim the first inputs");
    let (ok, replayed) = t.replay(&["--id", ID, "--to", &offsets[0].to_string()]);
    assert!(ok, "{replayed}");
    assert_eq!(replayed, past);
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

/// Once Felix has deleted the inputs that show which were appended before a
/// time, `felixd at --to` that time is answered from the times the archive
/// recorded beside its snapshots: the latest archived state whose last
/// input was appended before it, with a note that later inputs may be
/// missing.
#[tokio::test(flavor = "multi_thread")]
async fn at_a_time_whose_inputs_are_deleted_reads_the_archive_by_its_own_times() {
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
            "2",
        ],
    )
    .await;
    // Deletes the inputs below the snapshot kept.
    let _agent = t.start_agent_with_faults("skip-shared-deletion=0");
    // The first, third and fifth snapshots are archived; the fourth input
    // is appended well after the third.
    t.publish_all(INPUT, inputs(&["chunks:2", "touch:0", "touch:1"]))
        .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    t.publish_all(INPUT, inputs(&["touch:0", "touch:1", "touch:0"]))
        .await;
    let archive = names::archive_stream(ID);
    let stamps = eventually("three archived snapshots", SOON, || async {
        let stamps: Vec<(u64, u64)> = t
            .read_readable(&archive)
            .await
            .iter()
            .filter_map(|(_, record)| match snapshot::decode(record).unwrap() {
                snapshot::Record::Stamp {
                    input_offset,
                    micros,
                    ..
                } => Some((input_offset, micros)),
                _ => None,
            })
            .collect();
        (stamps.len() == 3).then_some(stamps)
    })
    .await;
    let (third, appended) = stamps[1];
    let (fifth, _) = stamps[2];
    eventually("the inputs deleted", SOON, || async {
        (t.readable_from(INPUT).await >= fifth).then_some(())
    })
    .await;
    let to = time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(appended + 1) * 1000)
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    let (ok, _, said) = at(&t, &["--to", &to]);
    assert!(ok, "{said}");
    assert!(
        said.contains(&format!(
            "after input {third}, from the snapshot at {archive}:"
        )),
        "{said}"
    );
    assert!(said.contains("may be missing"), "{said}");
}

/// With the namespace's chunk secret, an archived snapshot keeps its chunks
/// in the `chunks` cache under keyed addresses, and the archive holds only
/// its manifest, rendering and stamp (#77). `at` and a replay read it as
/// before, and `gc --modules` keeps the chunks it names.
#[tokio::test(flavor = "multi_thread")]
async fn an_archived_snapshot_keeps_its_chunks_in_the_chunks_cache() {
    let Some(t) = test_felix().await else { return };
    let kind = felixd_agent::admin::StreamKind {
        replication_factor: common::replication_factor(),
    };
    felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
        .await
        .unwrap();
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
    let archive = names::archive_stream(ID);
    let snapshots = names::snapshot_stream(ID);
    let archived = eventually("two archived snapshots", SOON, || async {
        let (kept, _) = manifests(&t, &snapshots).await;
        let (archived, chunks) = manifests(&t, &archive).await;
        (archived.len() == 2
            && kept
                .iter()
                .all(|(_, m)| m.taken.header.input_offset > offsets[1]))
        .then_some((archived, chunks))
    })
    .await;
    let (archived, chunk_records) = archived;
    assert!(chunk_records.is_empty(), "chunks on the archive");
    for (_, manifest) in &archived {
        assert!(manifest.keyed());
        for address in &manifest.addresses {
            let key: String = address.iter().map(|b| format!("{b:02x}")).collect();
            assert!(
                t.felix
                    .cache_get(names::CHUNKS, &key)
                    .await
                    .unwrap()
                    .is_some(),
                "chunk {key} is not in the chunks cache"
            );
        }
    }
    let (ok, past, said) = at(&t, &["--to", &offsets[1].to_string()]);
    assert!(ok, "{said}");
    assert!(
        said.contains(&format!(
            "after input {}, from the snapshot at {archive}:",
            offsets[0]
        )),
        "{said}"
    );
    let tail = t.felix.tail(INPUT).await.unwrap();
    t.felix
        .trim_before(INPUT, offsets[1], tail)
        .await
        .expect("trim the first inputs");
    let (ok, replayed) = t.replay(&["--id", ID, "--to", &offsets[0].to_string()]);
    assert!(ok, "{replayed}");
    assert_eq!(replayed, past);
    // What the archive names is kept by a collection.
    let out = t
        .felixd(&["gc", "--modules", "--grace-secs", "0"])
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success());
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(said.contains(" 0 waiting"), "{said}");
}

/// A holder that can't write the `chunks` cache, as a node whose role was
/// written before it does until `felixd init` runs again, still archives:
/// the copy holds its chunks. Here the namespace has a secret and no cache.
#[tokio::test(flavor = "multi_thread")]
async fn a_holder_that_cannot_write_chunks_archives_them_on_the_stream() {
    let Some(t) = test_felix().await else { return };
    let kind = felixd_agent::admin::StreamKind {
        replication_factor: common::replication_factor(),
    };
    felixd_agent::admin::ensure_cache(&t.settings, names::SECRETS, kind)
        .await
        .unwrap();
    // Waits until the cache is served.
    let secret = t
        .felix
        .cache_get(names::SECRETS, names::CHUNK_SECRET)
        .await
        .unwrap();
    assert!(secret.is_none());
    let secret = felixd_core::keyed::Secret::new([7; felixd_core::keyed::SECRET_BYTES]);
    t.felix
        .cache_put(
            names::SECRETS,
            names::CHUNK_SECRET,
            bytes::Bytes::copy_from_slice(secret.stored()),
        )
        .await
        .unwrap();
    t.submit("faulty", &["--snapshot-every", "1", "--archive-every", "1"])
        .await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, inputs(&["chunks:2"])).await;
    let archive = names::archive_stream(ID);
    let (archived, chunks) = eventually("an archived snapshot", SOON, || async {
        let (archived, chunks) = manifests(&t, &archive).await;
        (!archived.is_empty()).then_some((archived, chunks))
    })
    .await;
    assert!(!chunks.is_empty(), "no chunks on the archive");
    assert!(archived.iter().all(|(_, m)| !m.keyed()));
}
