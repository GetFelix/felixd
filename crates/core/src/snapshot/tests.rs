use super::*;

const HEADER: SnapshotHeader = SnapshotHeader {
    input_offset: 1,
    output_tail: 2,
    outstanding: 0,
    alarm: None,
};

#[test]
fn a_version_2_record_round_trips() {
    let header = SnapshotHeader {
        input_offset: 41,
        output_tail: 1_000_000_000_000,
        outstanding: 0,
        alarm: None,
    };
    let record = encode(header, 7, &[1, 2, 3]);
    assert_eq!(
        decode(&record),
        Ok(Record::Whole(Taken { header, epoch: 7 }, &[1u8, 2, 3][..]))
    );
}

#[test]
fn the_layout_is_fixed() {
    assert_eq!(
        encode(HEADER, 3, b"s"),
        [
            2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, b's'
        ]
    );
}

#[test]
fn a_version_1_record_reads_as_epoch_0() {
    let record = [1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, b's'];
    assert_eq!(
        decode(&record),
        Ok(Record::Whole(
            Taken {
                header: HEADER,
                epoch: 0
            },
            &b"s"[..]
        ))
    );
}

#[test]
fn a_short_record_is_refused() {
    assert_eq!(
        decode(&[2; 20]),
        Err(DecodeError::Truncated { need: 25, got: 20 })
    );
    assert_eq!(
        decode(&[1; 10]),
        Err(DecodeError::Truncated { need: 17, got: 10 })
    );
}

#[test]
fn an_unknown_version_is_refused() {
    let mut record = encode(HEADER, 1, b"");
    record[0] = 0;
    assert_eq!(decode(&record), Err(DecodeError::UnknownVersion(0)));
    record[0] = 4;
    assert_eq!(decode(&record), Err(DecodeError::UnknownVersion(4)));
    let mut chunk = encode_chunk(1, &sha256(b""), b"");
    chunk[1] = 8;
    assert_eq!(decode(&chunk), Err(DecodeError::UnknownKind(8)));
}

fn manifest(epoch: u64, chunks: &[(&[u8], u64)]) -> Manifest {
    Manifest {
        taken: Taken {
            header: HEADER,
            epoch,
        },
        chunks: chunks
            .iter()
            .map(|&(bytes, offset)| ChunkRef {
                sha256: sha256(bytes),
                offset,
            })
            .collect(),
        abi: None,
        addresses: Vec::new(),
    }
}

#[test]
fn a_chunk_round_trips_and_is_not_a_snapshot() {
    let hash = sha256(b"state");
    let record = encode_chunk(4, &hash, b"state");
    assert_eq!(&record[..2], [3, 0]);
    let decoded = decode(&record).unwrap();
    assert_eq!(
        decoded,
        Record::Chunk {
            epoch: 4,
            sha256: hash,
            bytes: b"state"
        }
    );
    assert_eq!(decoded.epoch(), 4);
    assert_eq!(decoded.taken(), None);
}

#[test]
fn a_manifest_round_trips() {
    for chunks in [&[][..], &[(&b"a"[..], 3), (b"", 9)][..]] {
        let manifest = manifest(6, chunks);
        let record = encode_manifest(&manifest);
        assert_eq!(record.len(), 30 + 40 * chunks.len());
        let decoded = decode(&record).unwrap();
        assert_eq!(decoded.taken(), Some(manifest.taken));
        assert_eq!(decoded.epoch(), 6);
        assert_eq!(decoded, Record::Manifest(manifest));
    }
}

#[test]
fn the_manifest_layout_is_fixed() {
    let record = encode_manifest(&manifest(3, &[(b"a", 5)]));
    assert_eq!(
        record[..30],
        [
            3, 1, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0,
            1
        ]
    );
    assert_eq!(record[30..62], sha256(b"a"));
    assert_eq!(record[62..], [0, 0, 0, 0, 0, 0, 0, 5]);
}

#[test]
fn a_bad_manifest_is_refused() {
    let record = encode_manifest(&manifest(3, &[(b"a", 5), (b"b", 6)]));
    for cut in 0..record.len() {
        assert!(
            matches!(decode(&record[..cut]), Err(DecodeError::Truncated { .. })),
            "cut at {cut}"
        );
    }
    let mut long = record.clone();
    long.push(0);
    assert_eq!(decode(&long), Err(DecodeError::TrailingBytes(1)));
    // A huge count is refused before anything is allocated for it.
    let mut huge = record[..30].to_vec();
    huge[26..30].copy_from_slice(&u32::MAX.to_be_bytes());
    assert_eq!(decode(&huge), Err(DecodeError::TooManyChunks(u32::MAX)));
    huge[26..30].copy_from_slice(&MAX_CHUNKS.to_be_bytes());
    assert!(matches!(decode(&huge), Err(DecodeError::Truncated { .. })));
}

#[test]
fn a_chunk_is_read_only_if_its_hash_matches() {
    let chunk = ChunkRef {
        sha256: sha256(b"state"),
        offset: 4,
    };
    let record = encode_chunk(1, &chunk.sha256, b"state");
    assert_eq!(read_chunk(&chunk, &record), Ok(&b"state"[..]));
    let forged = encode_chunk(1, &chunk.sha256, b"other");
    assert_eq!(
        read_chunk(&chunk, &forged),
        Err(ChunkError::HashMismatch(4))
    );
    let other = encode_chunk(1, &sha256(b"other"), b"other");
    assert_eq!(read_chunk(&chunk, &other), Err(ChunkError::HashMismatch(4)));
    let manifest = encode_manifest(&manifest(1, &[]));
    assert_eq!(read_chunk(&chunk, &manifest), Err(ChunkError::NotAChunk(4)));
    assert!(matches!(
        read_chunk(&chunk, b""),
        Err(ChunkError::Undecodable { offset: 4, .. })
    ));
}

#[test]
fn a_first_snapshot_writes_every_distinct_chunk() {
    let chunks: [&[u8]; 3] = [b"a", b"b", b"a"];
    let plan = plan(None, &chunks);
    assert_eq!(plan.write, [0, 1]);
    let taken = Taken {
        header: HEADER,
        epoch: 2,
    };
    assert_eq!(plan.manifest(taken, None, &[10]), None);
    assert_eq!(
        plan.manifest(taken, None, &[10, 11]),
        Some(manifest(2, &[(b"a", 10), (b"b", 11), (b"a", 10)]))
    );
}

#[test]
fn a_later_snapshot_reuses_unchanged_chunks() {
    let previous = manifest(1, &[(b"a", 10), (b"b", 11), (b"c", 12)]);
    let chunks: [&[u8]; 4] = [b"a", b"B", b"c", b"d"];
    let plan = plan(Some(&previous), &chunks);
    assert_eq!(plan.write, [1, 3]);
    let taken = Taken {
        header: HEADER,
        epoch: 2,
    };
    assert_eq!(
        plan.manifest(taken, None, &[20, 21]),
        Some(manifest(
            2,
            &[(b"a", 10), (b"B", 20), (b"c", 12), (b"d", 21)]
        ))
    );
    let same = super::plan(Some(&previous), &[b"a", b"b", b"c"]);
    assert!(same.write.is_empty());
    assert_eq!(
        same.manifest(taken, None, &[]).unwrap().chunks,
        previous.chunks
    );
}

#[test]
fn an_input_in_a_new_interval_starts_one() {
    // 100 ms intervals: 0..100_000 us, 100_000..200_000 us, ...
    assert!(!starts_interval(100, Some(10_000), 99_999));
    assert!(starts_interval(100, Some(99_999), 100_000));
    assert!(starts_interval(100, Some(50_000), 750_000));
    assert!(!starts_interval(100, Some(150_000), 199_999));
    assert!(!starts_interval(100, None, 500_000));
}

#[test]
fn a_clock_that_stepped_back_starts_nothing() {
    assert!(!starts_interval(100, Some(350_000), 120_000));
}

#[test]
fn an_upgrade_record_round_trips_and_is_no_snapshot() {
    let pending = Pending {
        at: 20,
        specs_from: 7,
    };
    let record = encode_upgrade(&pending);
    let decoded = decode(&record).unwrap();
    assert_eq!(decoded, Record::Upgrade(pending));
    assert_eq!(decoded.taken(), None);
    assert_eq!(decoded.epoch(), 0);
}

#[test]
fn an_upgrade_binds_only_specs_written_before_it() {
    let pending = Pending {
        at: 20,
        specs_from: 7,
    };
    assert!(pending.binds(Some(6)));
    assert!(pending.binds(None));
    assert!(!pending.binds(Some(7)));
}

#[test]
fn a_manifest_ends_with_the_requests_outstanding_only_when_there_are_some() {
    let none = manifest(6, &[(b"a", 3)]);
    let mut some = none.clone();
    some.taken.header.outstanding = 4;
    let without = encode_manifest(&none);
    let with = encode_manifest(&some);
    // None outstanding writes what a build from before the count wrote.
    assert_eq!(without.len(), 30 + 40);
    assert_eq!(with[..without.len()], without[..]);
    assert_eq!(with[without.len()..], 4u64.to_be_bytes());
    assert_eq!(decode(&with), Ok(Record::Manifest(some)));
    assert_eq!(
        decode(&without)
            .unwrap()
            .taken()
            .unwrap()
            .header
            .outstanding,
        0
    );
    let mut short = with.clone();
    short.pop();
    assert_eq!(decode(&short), Err(DecodeError::TrailingBytes(7)));
    let mut trailing = with;
    trailing.push(0);
    assert_eq!(decode(&trailing), Err(DecodeError::TrailingBytes(9)));
}

#[test]
fn a_pinned_workload_s_manifest_names_its_abi_after_the_count() {
    let plain = manifest(6, &[(b"a", 3)]);
    let mut pinned = plain.clone();
    pinned.abi = Some("felixd-1/wasmtime".to_owned());
    let without = encode_manifest(&plain);
    let with = encode_manifest(&pinned);
    // The count goes first even when it is 0, then the ABI's length and bytes.
    assert_eq!(with[..without.len()], without[..]);
    let trailer = &with[without.len()..];
    assert_eq!(trailer[..8], 0u64.to_be_bytes());
    assert_eq!(trailer[8], 17);
    assert_eq!(&trailer[9..], b"felixd-1/wasmtime");
    assert_eq!(decode(&with), Ok(Record::Manifest(pinned.clone())));
    // With requests outstanding as well.
    pinned.taken.header.outstanding = 2;
    assert_eq!(
        decode(&encode_manifest(&pinned)),
        Ok(Record::Manifest(pinned))
    );
    // An unpinned manifest is written as before and reads with no ABI.
    assert_eq!(without.len(), 30 + 40);
    let Ok(Record::Manifest(read)) = decode(&without) else {
        panic!("not a manifest");
    };
    assert_eq!(read.abi, None);
}

#[test]
fn a_manifest_whose_abi_is_cut_or_not_printable_is_refused() {
    let mut pinned = manifest(6, &[(b"a", 3)]);
    pinned.abi = Some("abc".to_owned());
    let with = encode_manifest(&pinned);
    let mut cut = with.clone();
    cut.pop();
    assert!(matches!(decode(&cut), Err(DecodeError::Truncated { .. })));
    let mut longer = with.clone();
    longer.push(b'd');
    assert_eq!(decode(&longer), Err(DecodeError::TrailingBytes(1)));
    let mut spaced = with;
    let last = spaced.len() - 1;
    spaced[last] = b' ';
    assert_eq!(decode(&spaced), Err(DecodeError::BadAbi));
}

#[test]
fn a_rendering_round_trips_and_is_not_a_snapshot() {
    let record = encode_rendering(4, 9, "{\"n\":9}");
    assert_eq!(&record[..2], [3, 3]);
    assert_eq!(&record[2..10], 4u64.to_be_bytes());
    assert_eq!(&record[10..18], 9u64.to_be_bytes());
    assert_eq!(&record[18..], b"{\"n\":9}");
    let decoded = decode(&record).unwrap();
    assert_eq!(
        decoded,
        Record::Rendering {
            epoch: 4,
            input_offset: 9,
            text: "{\"n\":9}"
        }
    );
    assert_eq!(decoded.epoch(), 4);
    assert_eq!(decoded.taken(), None);
}

#[test]
fn a_rendering_that_is_not_utf8_or_has_no_input_is_refused() {
    let mut record = encode_rendering(4, 9, "");
    record.push(0xff);
    assert_eq!(decode(&record), Err(DecodeError::BadText));
    assert!(matches!(
        decode(&encode_rendering(4, 9, "")[..14]),
        Err(DecodeError::Truncated { .. })
    ));
}

/// Planned a chunk at a time, a snapshot gets the plan it gets whole, with
/// chunks the previous manifest holds, repeats within it, and new ones.
#[test]
fn a_planner_decides_as_plan_does() {
    let previous = Manifest {
        taken: Taken {
            header: SnapshotHeader {
                input_offset: 4,
                output_tail: 0,
                outstanding: 0,
                alarm: None,
            },
            epoch: 1,
        },
        chunks: vec![
            ChunkRef {
                sha256: sha256(b"b"),
                offset: 10,
            },
            ChunkRef {
                sha256: sha256(b"b"),
                offset: 11,
            },
            ChunkRef {
                sha256: sha256(b"d"),
                offset: 12,
            },
        ],
        abi: None,
        addresses: Vec::new(),
    };
    let taken = Taken {
        header: SnapshotHeader {
            input_offset: 9,
            output_tail: 3,
            outstanding: 1,
            alarm: None,
        },
        epoch: 2,
    };
    let chunks: [&[u8]; 7] = [b"a", b"b", b"c", b"a", b"d", b"e", b"c"];
    for previous in [None, Some(&previous)] {
        let whole = plan(previous, &chunks);
        let mut planner = Planner::new(previous);
        let mut write = Vec::new();
        for (i, chunk) in chunks.iter().enumerate() {
            if let Some(hash) = planner.add(chunk) {
                assert_eq!(hash, sha256(chunk));
                write.push(i);
            }
        }
        assert_eq!(write, whole.write);
        assert_eq!(planner.chunks(), chunks.len());
        assert_eq!(planner.writes(), whole.write.len());
        let at: Vec<u64> = (100..100 + write.len() as u64).collect();
        assert_eq!(
            planner.manifest(taken, Some("abi"), &at),
            whole.manifest(taken, Some("abi"), &at)
        );
        assert_eq!(planner.manifest(taken, None, &at[1..]), None);
    }
    // A chunk the previous manifest names twice is referenced at its first.
    let mut planner = Planner::new(Some(&previous));
    assert_eq!(planner.add(b"b"), None);
    let manifest = planner.manifest(taken, None, &[]).unwrap();
    assert_eq!(manifest.chunks[0].offset, 10);
}

#[test]
fn a_stamp_reads_back_and_is_no_snapshot() {
    let record = encode_stamp(3, 41, 1_766_000_000_000_000);
    let decoded = decode(&record).unwrap();
    assert_eq!(
        decoded,
        Record::Stamp {
            epoch: 3,
            input_offset: 41,
            micros: 1_766_000_000_000_000
        }
    );
    assert_eq!(decoded.epoch(), 3);
    assert_eq!(decoded.taken(), None);
    let mut long = record.clone();
    long.push(0);
    assert!(decode(&long).is_err());
    assert!(decode(&record[..20]).is_err());
}

#[test]
fn a_keyed_manifest_names_addresses_instead_of_offsets() {
    let manifest = Manifest {
        taken: Taken {
            header: SnapshotHeader {
                input_offset: 9,
                output_tail: 4,
                outstanding: 2,
                alarm: None,
            },
            epoch: 3,
        },
        chunks: vec![
            ChunkRef {
                sha256: sha256(b"one"),
                offset: 0,
            },
            ChunkRef {
                sha256: sha256(b"two"),
                offset: 0,
            },
        ],
        abi: Some("felixd-1/wasmtime-50.0.5/x86_64".to_owned()),
        addresses: vec![[1; 32], [2; 32]],
    };
    assert!(manifest.keyed());
    let record = encode_manifest(&manifest);
    assert_eq!(record[1], 5);
    assert_eq!(decode(&record), Ok(Record::Manifest(manifest.clone())));
    // Without addresses it is a plain manifest, as before.
    let plain = Manifest {
        addresses: Vec::new(),
        chunks: vec![ChunkRef {
            sha256: sha256(b"one"),
            offset: 7,
        }],
        ..manifest
    };
    assert!(!plain.keyed());
    let record = encode_manifest(&plain);
    assert_eq!(record[1], 1);
    assert_eq!(decode(&record), Ok(Record::Manifest(plain)));
}

/// A manifest taken with an alarm in force is a kind of its own, plain or
/// keyed, pinned or not, and names the alarm after the count and the ABI.
#[test]
fn a_manifest_with_an_alarm_names_it_after_the_abi() {
    let alarm = crate::alarm::Alarm {
        request: crate::output::OutputHeader {
            input_offset: 41,
            index: 2,
        },
        due: 1_700_000_000_000_000,
    };
    let mut plain = manifest(6, &[(b"a", 3)]);
    let before = encode_manifest(&plain);
    plain.taken.header.alarm = Some(alarm);
    let record = encode_manifest(&plain);
    assert_eq!(record[1], 6);
    // The count, no ABI, then the request's offset and index and the time.
    let trailer = &record[before.len()..];
    assert_eq!(trailer.len(), 8 + 1 + 8 + 4 + 8);
    assert_eq!(trailer[8], 0);
    assert_eq!(trailer[9..17], 41u64.to_be_bytes());
    assert_eq!(decode(&record), Ok(Record::Manifest(plain.clone())));
    let mut pinned = plain.clone();
    pinned.abi = Some("felixd-1/wasmtime".to_owned());
    pinned.taken.header.outstanding = 3;
    assert_eq!(
        decode(&encode_manifest(&pinned)),
        Ok(Record::Manifest(pinned.clone()))
    );
    // A keyed manifest names addresses, so its chunks read with offset 0.
    let mut keyed = Manifest {
        addresses: vec![[1; 32]],
        ..pinned
    };
    keyed.chunks[0].offset = 0;
    let record = encode_manifest(&keyed);
    assert_eq!(record[1], 7);
    assert_eq!(decode(&record), Ok(Record::Manifest(keyed)));
    let mut short = encode_manifest(&plain);
    short.pop();
    assert!(decode(&short).is_err());
    let mut trailing = encode_manifest(&plain);
    trailing.push(0);
    assert_eq!(decode(&trailing), Err(DecodeError::TrailingBytes(1)));
}
