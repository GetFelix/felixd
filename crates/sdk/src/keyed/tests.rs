use super::*;

fn chunks(keyed: &mut Keyed) -> Vec<Vec<u8>> {
    keyed.snapshot()
}

fn restore(chunks: &[Vec<u8>]) -> Result<Keyed, RestoreError> {
    Keyed::restore(chunks.iter().map(Vec::as_slice))
}

#[test]
fn a_key_belongs_to_one_group_of_the_1024() {
    assert_eq!(group_of("alice"), group_of("alice"));
    let groups: std::collections::BTreeSet<u16> =
        (0..5000).map(|n| group_of(&format!("k{n}"))).collect();
    assert!(groups.len() > 900, "the keys spread over the groups");
    assert!(groups.iter().all(|&g| g < GROUPS));
}

#[test]
fn only_groups_that_hold_something_are_chunks_and_they_restore() {
    let mut keyed = Keyed::default();
    assert!(chunks(&mut keyed).is_empty());
    keyed.put("alice", vec![1]);
    keyed.put("bob", vec![2, 2]);
    let taken = chunks(&mut keyed);
    let groups = usize::from(group_of("alice") != group_of("bob")) + 1;
    assert_eq!(taken.len(), groups);
    let restored = restore(&taken).unwrap();
    assert_eq!(restored.get("alice"), Some(&[1][..]));
    assert_eq!(restored.get("bob"), Some(&[2, 2][..]));
    assert_eq!(restored.len(), 2);
}

/// A group nothing changed in gives the same bytes again, which felixd
/// writes once; a group that changed gives new ones.
#[test]
fn a_snapshot_changes_only_the_chunks_of_groups_that_changed() {
    let mut keyed = Keyed::default();
    let keys: Vec<String> = (0..200).map(|n| format!("key-{n}")).collect();
    for key in &keys {
        keyed.put(key, key.as_bytes().to_vec());
    }
    let before = chunks(&mut keyed);
    keyed.put(&keys[7], b"changed".to_vec());
    // Putting what is there already changes nothing.
    keyed.put(&keys[9], keys[9].as_bytes().to_vec());
    let after = chunks(&mut keyed);
    assert_eq!(before.len(), after.len());
    let changed: Vec<usize> = (0..before.len())
        .filter(|&i| before[i] != after[i])
        .collect();
    assert_eq!(changed.len(), 1, "one group changed");
    let group = u16::from_be_bytes([after[changed[0]][1], after[changed[0]][2]]);
    assert_eq!(group, group_of(&keys[7]));
    // A restored store snapshots to the same bytes.
    let mut restored = restore(&after).unwrap();
    assert_eq!(chunks(&mut restored), after);
}

#[test]
fn a_group_larger_than_a_chunk_is_split_into_parts() {
    let mut keyed = Keyed::default();
    keyed.put("big", vec![7; PART_BYTES + 100]);
    let taken = chunks(&mut keyed);
    assert_eq!(taken.len(), 2);
    assert_eq!(&taken[0][3..7], &[0, 0, 0, 2]);
    assert_eq!(&taken[1][3..7], &[0, 1, 0, 2]);
    assert!(taken[0].len() <= 4 << 20);
    let restored = restore(&taken).unwrap();
    assert_eq!(restored.get("big").map(<[u8]>::len), Some(PART_BYTES + 100));
    assert_eq!(
        restore(&taken[..1]).err(),
        Some(RestoreError::Short(group_of("big")))
    );
}

#[test]
fn a_snapshot_out_of_order_or_misplaced_does_not_restore() {
    let mut keyed = Keyed::default();
    let (a, b) = ("alice", "bob");
    assert_ne!(group_of(a), group_of(b));
    keyed.put(a, vec![1]);
    keyed.put(b, vec![2]);
    let mut taken = chunks(&mut keyed);
    taken.reverse();
    assert!(matches!(restore(&taken), Err(RestoreError::Order(1))));
    taken.truncate(1);
    // The chunk names another group than its key's.
    let other = (u16::from_be_bytes([taken[0][1], taken[0][2]]) + 1) % GROUPS;
    taken[0][1..3].copy_from_slice(&other.to_be_bytes());
    assert!(matches!(
        restore(&taken),
        Err(RestoreError::Misplaced { .. })
    ));
    taken[0][0] = 9;
    assert_eq!(restore(&taken).err(), Some(RestoreError::Head(0)));
}

#[test]
fn a_removed_thing_is_gone_from_the_next_snapshot() {
    let mut keyed = Keyed::default();
    keyed.put("alice", vec![1]);
    keyed.remove("alice");
    keyed.remove("nobody");
    assert!(keyed.is_empty());
    assert!(chunks(&mut keyed).is_empty());
}
