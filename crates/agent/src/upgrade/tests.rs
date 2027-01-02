use bytes::Bytes;
use felixd_core::workload::{Emit, Stepped};

use super::*;
use crate::input::StepInput;

async fn load(engine: &Engine, bytes: Vec<u8>) -> Instance {
    let key = Key {
        principal: felixd_core::worker::Principal::Unowned("wl".to_owned()),
        module: felixd_core::module::hash(&bytes),
        kinds: Default::default(),
        credentials: Default::default(),
        asks: Default::default(),
        inputs: vec!["in".to_owned()],
    };
    engine
        .load(&key, bytes.into(), RunsUnder::default(), &Given::default())
        .await
        .unwrap()
}

async fn step(workload: &mut Instance, offset: u64) {
    let input = StepInput::read("in", "out", offset, 0, None, None, &Bytes::new());
    let input = input.unwrap().unwrap();
    workload.step(offset, input).await.unwrap().unwrap();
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
            given: Default::default(),
            at: 12,
            module: felixd_core::module::hash(&changed),
            bytes: changed.into(),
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
            given: Default::default(),
            at: 12,
            module: felixd_core::module::hash(&changed),
            bytes: changed.into(),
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

fn above(limit: &str) -> Given {
    let settings: GuestSettings = std::collections::BTreeMap::from([
        ("above".to_owned(), limit.to_owned()),
        ("for".to_owned(), "2s".to_owned()),
    ])
    .try_into()
    .unwrap();
    settings.into()
}

/// A change of settings alone: the module stays and its state crosses into an
/// instance under the new ones. A reading past the old limit since input 0 is
/// an alert at input 2; from input 3 the same reading is within the limit.
#[tokio::test]
async fn settings_change_at_their_input_and_the_state_crosses() {
    let engine = Engine::inline().unwrap();
    let module: Bytes = felixd_testkit::workload("threshold").into();
    let hash = felixd_core::module::hash(&module);
    let key = Key {
        principal: felixd_core::worker::Principal::Unowned("wl".to_owned()),
        module: hash.clone(),
        kinds: Default::default(),
        credentials: Default::default(),
        asks: Default::default(),
        inputs: vec!["in".to_owned()],
    };
    let mut workload = engine
        .load(&key, module.clone(), RunsUnder::default(), &above("80"))
        .await
        .unwrap();
    let mut upgrades = Upgrades {
        engine,
        pending: vec![Pending {
            at: 3,
            module: hash,
            bytes: module,
            given: above("90"),
            from_start: false,
        }],
        history: None,
    };
    let mut wrote = Vec::new();
    for offset in 0..5 {
        upgrades.reach(&mut workload, offset).await.unwrap();
        let payload = Bytes::from_static(br#"{"value":85}"#);
        let at = offset * 1_000_000;
        let input = StepInput::read("in", "out", offset, at, None, None, &payload);
        let stepped = workload.step(offset, input.unwrap().unwrap()).await;
        let Stepped::Outputs(outputs) = stepped.unwrap().unwrap() else {
            panic!("input {offset} was rejected");
        };
        for output in outputs {
            let Emit::Record(record) = output else {
                panic!("a request");
            };
            let record = String::from_utf8(record.payload).unwrap();
            wrote.push((offset, record.contains(r#""state":"alert""#)));
        }
    }
    assert_eq!(wrote, [(2, true), (3, false)]);
}
