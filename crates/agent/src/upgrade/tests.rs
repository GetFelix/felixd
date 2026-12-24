use bytes::Bytes;

use super::*;
use crate::input::StepInput;

async fn load(engine: &Engine, bytes: Vec<u8>) -> Instance {
    let key = Key {
        principal: felixd_core::worker::Principal::Unowned("wl".to_owned()),
        module: felixd_core::module::hash(&bytes),
        kinds: Default::default(),
        credentials: Default::default(),
        inputs: vec!["in".to_owned()],
    };
    engine
        .load(&key, bytes.into(), RunsUnder::default())
        .await
        .unwrap()
}

async fn step(workload: &mut Instance, offset: u64) {
    let input = StepInput::read("in", offset, 0, None, &Bytes::new());
    let input = input.unwrap().unwrap();
    workload.step(input).await.unwrap().unwrap();
}

async fn count(workload: &mut Instance) -> String {
    workload.inspect().await.unwrap().unwrap()
}

/// The counter adds one per input. The `changed` build adds two once the
/// total reaches ten. Switching at input 12 leaves 12 from the first build
/// and 2 per input from the second.
#[tokio::test]
async fn state_carries_over_at_the_input_an_upgrade_names() {
    let engine = Engine::inline().unwrap();
    let plain = felixd_testkit::workload("counter");
    let changed = felixd_testkit::workload_with("counter", &["changed"]);
    let mut workload = load(&engine, plain).await;
    let mut upgrades = Upgrades {
        engine,
        pending: vec![Pending {
            at: 12,
            module: felixd_core::module::hash(&changed),
            bytes: changed,
            from_start: false,
        }],
        history: None,
    };
    for offset in 0..15 {
        upgrades.reach(&mut workload, offset).await.unwrap();
        step(&mut workload, offset).await;
        if offset == 11 {
            assert_eq!(count(&mut workload).await, r#"{"count":12}"#);
        }
    }
    assert_eq!(count(&mut workload).await, r#"{"count":18}"#);
}

#[tokio::test]
async fn an_upgrade_applies_at_the_next_input_when_its_own_is_passed_over() {
    let engine = Engine::inline().unwrap();
    let plain = felixd_testkit::workload("counter");
    let changed = felixd_testkit::workload_with("counter", &["changed"]);
    let mut workload = load(&engine, plain).await;
    let mut upgrades = Upgrades {
        engine,
        pending: vec![Pending {
            at: 12,
            module: felixd_core::module::hash(&changed),
            bytes: changed,
            from_start: false,
        }],
        history: None,
    };
    for offset in 0..11 {
        step(&mut workload, offset).await;
    }
    upgrades.reach(&mut workload, 11).await.unwrap();
    // Input 12 was unreadable; 13 is the first stepped under the new module.
    upgrades.reach(&mut workload, 13).await.unwrap();
    step(&mut workload, 13).await;
    assert_eq!(count(&mut workload).await, r#"{"count":13}"#);
    step(&mut workload, 14).await;
    assert_eq!(count(&mut workload).await, r#"{"count":15}"#);
}
