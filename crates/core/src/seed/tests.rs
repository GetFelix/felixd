use super::*;

const MODULE: &str = "1111111111111111111111111111111111111111111111111111111111111111";

fn seed() -> Seed {
    Seed {
        workload: "orders".to_owned(),
        at: 4812,
        module: MODULE.to_owned(),
        chunks: vec![SeedChunk {
            sha256: "22".repeat(32),
            address: "33".repeat(32),
        }],
        outstanding: vec![
            SeedRequest {
                input_offset: 4790,
                index: 0,
                epoch: 3,
            },
            SeedRequest {
                input_offset: 4790,
                index: 1,
                epoch: 3,
            },
        ],
        alarm: Some(SeedAlarm {
            input_offset: 4700,
            index: 1,
            due: 7,
        }),
    }
}

#[test]
fn a_seed_reads_back_and_names_its_chunks_as_a_keyed_manifest() {
    let seed = seed();
    assert_eq!(seed.validate(MODULE), Ok(()));
    let json = serde_json::to_string(&seed).unwrap();
    assert_eq!(serde_json::from_str::<Seed>(&json).unwrap(), seed);
    let manifest = seed.manifest();
    assert!(manifest.keyed());
    assert_eq!(manifest.chunks[0].sha256, [0x22; 32]);
    assert_eq!(manifest.addresses, [[0x33; 32]]);
    assert_eq!(manifest.taken.header.outstanding, 2);
    assert_eq!(manifest.taken.header.alarm.map(|a| a.due), Some(7));
    let ids: Vec<_> = seed.requests().map(|r| (r.header.index, r.epoch)).collect();
    assert_eq!(ids, [(0, 3), (1, 3)]);
}

#[test]
fn a_seed_that_does_not_hold_together_is_refused() {
    let refused = |change: fn(&mut Seed)| {
        let mut seed = seed();
        change(&mut seed);
        seed.validate(MODULE).unwrap_err()
    };
    assert!(matches!(
        seed().validate(&"44".repeat(32)),
        Err(InvalidSeed::OtherModule { .. })
    ));
    assert!(matches!(
        refused(|s| s.workload = "no such id!".to_owned()),
        InvalidSeed::Source(_)
    ));
    assert!(matches!(
        refused(|s| s.module = "ABC".to_owned()),
        InvalidSeed::Module(_)
    ));
    assert_eq!(refused(|s| s.chunks.clear()), InvalidSeed::Chunks(0));
    assert!(matches!(
        refused(|s| s.chunks[0].address = "2".repeat(63)),
        InvalidSeed::Chunk("address", _)
    ));
    assert_eq!(refused(|s| s.outstanding.swap(0, 1)), InvalidSeed::Order);
    assert_eq!(
        refused(|s| s.outstanding[1] = s.outstanding[0]),
        InvalidSeed::Order
    );
    // Unknown fields are refused, as a newer seed would have them.
    let mut json = serde_json::to_value(seed()).unwrap();
    json["copied_streams"] = serde_json::json!(true);
    assert!(serde_json::from_value::<Seed>(json).is_err());
}

#[test]
fn hashes_are_64_lowercase_hex_digits() {
    let hash = [0xab; 32];
    assert_eq!(parse_hash(&hex(&hash)), Some(hash));
    assert_eq!(parse_hash(&"AB".repeat(32)), None);
    assert_eq!(parse_hash(&"ab".repeat(31)), None);
}
