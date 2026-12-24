use std::sync::Mutex;

use super::*;

/// A cache key: its version and value, or none.
#[derive(Default)]
struct Key(Mutex<Option<(u64, Vec<u8>)>>);

impl Key {
    fn at(version: u64, value: &[u8]) -> Key {
        Key(Mutex::new(Some((version, value.to_vec()))))
    }

    fn set(&self, found: Option<(u64, &[u8])>) {
        *self.0.lock().unwrap() = found.map(|(v, b)| (v, b.to_vec()));
    }
}

impl Source for Key {
    async fn get(&self, _: &str) -> Result<Option<(u64, Vec<u8>)>> {
        Ok(self.0.lock().unwrap().clone())
    }
}

fn set(version: u64, value: &[u8]) -> Option<Desired> {
    Some(Desired::Set {
        version,
        value: value.to_vec(),
    })
}

fn live(offset: u64, value: &[u8]) -> Change {
    Change::Live {
        offset,
        value: Some(value.to_vec()),
    }
}

const VM: &str = "vm-qemu.vm.a";

#[tokio::test]
async fn live_changes_are_handed_out_by_their_offset_once() {
    let source = Key::default();
    let mut tracker = Tracker::new(VM);
    assert_eq!(
        tracker.on(&source, live(4, b"a")).await.unwrap(),
        set(4, b"a")
    );
    // The same change again, or an older one, is nothing new.
    assert_eq!(tracker.on(&source, live(4, b"a")).await.unwrap(), None);
    assert_eq!(tracker.on(&source, live(3, b"z")).await.unwrap(), None);
    assert_eq!(
        tracker.on(&source, live(9, b"b")).await.unwrap(),
        set(9, b"b")
    );
    assert_eq!(tracker.last(), 9);
}

#[tokio::test]
async fn a_held_value_is_read_again_for_its_version() {
    // Compaction moved the value to a later offset and kept version 4: the
    // watch would say 12, the key says 4, which was already acted on.
    let source = Key::at(4, b"a");
    let mut tracker = Tracker::new(VM);
    assert_eq!(
        tracker.on(&source, live(4, b"a")).await.unwrap(),
        set(4, b"a")
    );
    assert_eq!(tracker.on(&source, Change::Held).await.unwrap(), None);
    source.set(Some((7, b"b")));
    assert_eq!(
        tracker.on(&source, Change::Held).await.unwrap(),
        set(7, b"b")
    );
}

#[tokio::test]
async fn a_delete_is_handed_out_once_and_a_new_entry_after_it() {
    let source = Key::default();
    let mut tracker = Tracker::new(VM);
    // Nothing there and nothing handed out: no delete to act on.
    assert_eq!(
        tracker
            .on(
                &source,
                Change::Live {
                    offset: 2,
                    value: None
                }
            )
            .await
            .unwrap(),
        None
    );
    tracker.on(&source, live(3, b"a")).await.unwrap();
    let gone = Change::Live {
        offset: 5,
        value: None,
    };
    assert_eq!(
        tracker.on(&source, gone.clone()).await.unwrap(),
        Some(Desired::Deleted)
    );
    assert_eq!(tracker.on(&source, gone).await.unwrap(), None);
    assert_eq!(
        tracker.on(&source, live(8, b"b")).await.unwrap(),
        set(8, b"b")
    );
}

#[tokio::test]
async fn reading_again_sees_a_delete_the_cache_no_longer_holds() {
    let source = Key::at(3, b"a");
    let mut tracker = Tracker::new(VM);
    assert_eq!(tracker.resync(&source).await.unwrap(), set(3, b"a"));
    // Deleted while the watch was behind: nothing is delivered for it.
    source.set(None);
    assert_eq!(
        tracker.resync(&source).await.unwrap(),
        Some(Desired::Deleted)
    );
    assert_eq!(tracker.resync(&source).await.unwrap(), None);
}

#[tokio::test]
async fn a_tracker_from_the_observed_floor_never_hands_out_below_it() {
    let source = Key::at(5, b"old");
    let mut tracker = Tracker::from(VM, 6);
    assert_eq!(tracker.resync(&source).await.unwrap(), None);
    // The cache catches up. The driver that acted on 6 may have been another.
    source.set(Some((6, b"same")));
    assert_eq!(tracker.resync(&source).await.unwrap(), set(6, b"same"));
    assert_eq!(tracker.resync(&source).await.unwrap(), None);
    source.set(Some((8, b"new")));
    assert_eq!(tracker.resync(&source).await.unwrap(), set(8, b"new"));
    // A floor above 0 means the resource was there: its delete is news.
    let mut tracker = Tracker::from(VM, 6);
    source.set(None);
    assert_eq!(
        tracker.resync(&source).await.unwrap(),
        Some(Desired::Deleted)
    );
}

#[tokio::test]
async fn a_delete_older_than_the_entry_read_is_not_handed_out() {
    // The watch opened, the entry was deleted at 5 and set again at 9, and
    // then the key was read. The watch still delivers both.
    let source = Key::at(9, b"b");
    let mut tracker = Tracker::from(VM, 4);
    assert_eq!(tracker.resync(&source).await.unwrap(), set(9, b"b"));
    let gone = Change::Live {
        offset: 5,
        value: None,
    };
    assert_eq!(tracker.on(&source, gone).await.unwrap(), None);
    assert_eq!(tracker.on(&source, live(9, b"b")).await.unwrap(), None);
}

#[tokio::test]
async fn an_entry_a_stale_read_missed_is_handed_out_again() {
    let source = Key::at(4, b"a");
    let mut tracker = Tracker::new(VM);
    tracker.resync(&source).await.unwrap();
    source.set(None);
    assert_eq!(
        tracker.resync(&source).await.unwrap(),
        Some(Desired::Deleted)
    );
    source.set(Some((4, b"a")));
    assert_eq!(tracker.resync(&source).await.unwrap(), set(4, b"a"));
    // Not after a delete the watch delivered: that one is certain, and a
    // read that still finds the entry is behind.
    let gone = Change::Live {
        offset: 6,
        value: None,
    };
    assert_eq!(
        tracker.on(&source, gone).await.unwrap(),
        Some(Desired::Deleted)
    );
    assert_eq!(tracker.resync(&source).await.unwrap(), None);
}
