use std::sync::atomic::{AtomicU32, Ordering};

use super::*;

/// A test target in a directory of its own.
fn target() -> TestTarget {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join(format!(
        "felixd-target-unit-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    TestTarget::at(dir)
}

fn token(domain: &str, epoch: u64) -> Token {
    Token {
        domain: domain.to_owned(),
        epoch,
    }
}

fn requested(credential: Option<&str>) -> Requested<'_> {
    Requested {
        kind: TEST_ACTUATE,
        credential,
        body: b"",
        held: false,
        target: None,
        key: None,
    }
}

#[test]
fn a_target_refuses_an_epoch_below_the_one_it_has_seen() {
    let target = target();
    assert_eq!(target.act(&token("ns/wl", 1), "a").unwrap(), Ok(()));
    assert_eq!(target.fence(&token("ns/wl", 2)).unwrap(), Ok(()));
    assert_eq!(
        target.act(&token("ns/wl", 1), "b").unwrap(),
        Err(Fenced { at: 2 })
    );
    assert_eq!(
        target.fence(&token("ns/wl", 1)).unwrap(),
        Err(Fenced { at: 2 })
    );
    assert_eq!(target.act(&token("ns/wl", 2), "c").unwrap(), Ok(()));
    assert_eq!(
        target.log().unwrap(),
        [
            Entry::Performed {
                domain: "ns/wl".into(),
                epoch: 1,
                action: "a".into()
            },
            Entry::Fenced {
                domain: "ns/wl".into(),
                epoch: 2
            },
            Entry::Refused {
                domain: "ns/wl".into(),
                epoch: 1,
                at: 2,
                action: "b".into()
            },
            Entry::Performed {
                domain: "ns/wl".into(),
                epoch: 2,
                action: "c".into()
            },
        ]
    );
}

#[test]
fn a_higher_epoch_raises_the_target_and_an_equal_one_is_the_same_holder() {
    let target = target();
    assert_eq!(target.fence(&token("ns/wl", 3)).unwrap(), Ok(()));
    // The same holder fencing again, after its executor started over.
    assert_eq!(target.fence(&token("ns/wl", 3)).unwrap(), Ok(()));
    assert_eq!(target.act(&token("ns/wl", 3), "a").unwrap(), Ok(()));
    // A holder the target has not been fenced for yet raises it by acting.
    assert_eq!(target.act(&token("ns/wl", 5), "b").unwrap(), Ok(()));
    assert_eq!(
        target.fence(&token("ns/wl", 4)).unwrap(),
        Err(Fenced { at: 5 })
    );
    let fenced = target
        .log()
        .unwrap()
        .into_iter()
        .filter(|e| matches!(e, Entry::Fenced { .. }))
        .count();
    assert_eq!(fenced, 1, "fencing at the epoch it is at records nothing");
}

#[test]
fn each_workload_has_its_own_epoch() {
    let target = target();
    assert_eq!(target.fence(&token("ns/a", 7)).unwrap(), Ok(()));
    assert_eq!(target.act(&token("ns/b", 1), "x").unwrap(), Ok(()));
    assert_eq!(
        target.act(&token("ns/a", 6), "y").unwrap(),
        Err(Fenced { at: 7 })
    );
    // Another namespace's workload of the same id is another domain.
    assert_eq!(target.act(&token("other/a", 1), "z").unwrap(), Ok(()));
}

#[test]
fn the_target_keeps_its_epochs_across_handles() {
    let first = target();
    assert_eq!(first.fence(&token("ns/wl", 4)).unwrap(), Ok(()));
    let again = TestTarget::at(first.dir());
    assert_eq!(
        again.act(&token("ns/wl", 3), "a").unwrap(),
        Err(Fenced { at: 4 })
    );
}

#[test]
fn targets_fence_the_test_target_when_there_is_one() {
    let target = target();
    let targets = Targets::with_test(target.clone());
    assert_eq!(targets.fence(&token("ns/wl", 2)).unwrap(), Ok(()));
    assert_eq!(
        targets.fence(&token("ns/wl", 1)).unwrap(),
        Err(Fenced { at: 2 })
    );
    assert_eq!(
        target.act(&token("ns/wl", 1), "a").unwrap(),
        Err(Fenced { at: 2 })
    );
    // With no test target nothing is fenced and nothing refused.
    assert_eq!(Targets::none().fence(&token("ns/wl", 1)).unwrap(), Ok(()));
}

#[test]
fn a_refused_actuation_is_answered_fenced_and_an_allowed_one_with_its_epoch() {
    let target = target();
    let targets = Targets::with_test(target.clone());
    assert!(targets.serves(TEST_ACTUATE));
    assert!(!Targets::none().serves(TEST_ACTUATE));
    assert_eq!(
        targets.act(&requested(None), &token("ns/wl", 2), "a"),
        Outcome::Ok(2u64.to_be_bytes().to_vec())
    );
    assert!(matches!(
        targets.act(&requested(None), &token("ns/wl", 1), "b"),
        Outcome::Error { code: FENCED, .. }
    ));
    assert!(matches!(
        targets.act(&requested(Some("bmc")), &token("ns/wl", 2), "c"),
        Outcome::Error {
            code: super::super::NO_CREDENTIAL,
            ..
        }
    ));
    assert!(matches!(
        Targets::none().act(&requested(None), &token("ns/wl", 2), "d"),
        Outcome::Error {
            code: super::super::NOT_SERVED,
            ..
        }
    ));
}

#[test]
fn concurrent_actuations_take_turns_under_the_lock() {
    let target = target();
    let handles: Vec<_> = (1..=8u64)
        .map(|epoch| {
            let target = target.clone();
            std::thread::spawn(move || target.act(&token("ns/wl", epoch), "a").unwrap())
        })
        .collect();
    for handle in handles {
        let _ = handle.join().unwrap();
    }
    // Whatever order they ran in, the epochs it acted at only go up.
    let performed: Vec<u64> = target
        .log()
        .unwrap()
        .into_iter()
        .filter_map(|e| match e {
            Entry::Performed { epoch, .. } => Some(epoch),
            _ => None,
        })
        .collect();
    assert!(performed.is_sorted(), "{performed:?}");
    assert!(performed.contains(&8));
}
