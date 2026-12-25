//! A workload that goes by names (contract 0.6, #454) through the host: one
//! module under two bindings, and what a name that is not covered comes to.

mod common;

use common::{input, outputs};
use felixd_core::guest_names::{Given, GuestNames};
use felixd_core::output::{EffectId, OutputHeader};
use felixd_core::response::{Outcome, Response};
use felixd_core::workload::{Emit, Request};
use felixd_runtime::{
    FailureKind, Input, Limits, LoadError, Runtime, Stepped, Workload, WorkloadError,
};

const FETCH: &str = "felixd:http/fetch@0.1.0";

fn given(stream: &str, target: &str, credential: Option<&str>) -> Given {
    let names = serde_json::json!({
        "orders": {"read": stream},
        "service": {"ask": {"kind": FETCH, "target": target, "credential": credential}},
        "clock": {"ask": {"kind": "felixd:time/now@0.1.0"}},
    });
    Given {
        names: serde_json::from_value(names).unwrap(),
        ..Given::default()
    }
}

fn load(given: &Given) -> Workload {
    Runtime::new()
        .unwrap()
        .load_with(&felixd_testkit::workload("relay"), Limits::default(), given)
        .unwrap_or_else(|e| panic!("{e}"))
}

fn step(wl: &mut Workload, stream: &str, payload: &str) -> Result<Stepped, WorkloadError> {
    wl.step(Input {
        stream,
        key: Some(b"order-7"),
        ..input(3, payload.as_bytes())
    })
}

fn asked(stepped: Stepped) -> Request {
    match stepped {
        Stepped::Outputs(outputs) => match <[Emit; 1]>::try_from(outputs) {
            Ok([Emit::Request(request)]) => request,
            other => panic!("not one request: {other:?}"),
        },
        other => panic!("not one request: {other:?}"),
    }
}

/// The same module with the same local names, bound to other streams and
/// targets. The guest is told neither.
#[test]
fn one_module_runs_under_two_bindings() {
    let bindings = [
        ("orders-test", "https://test.example/", None),
        ("orders-eu", "https://eu.example/v1/", Some("eu-key")),
    ];
    for (stream, target, credential) in bindings {
        let mut wl = load(&given(stream, target, credential));
        let read = outputs(step(&mut wl, stream, "hello").unwrap());
        assert_eq!(read[0].name, "read");
        assert_eq!(read[0].key.as_deref(), Some(&b"orders"[..]));
        let request = asked(step(&mut wl, stream, "ask orders/7 {}").unwrap());
        assert_eq!(request.kind, FETCH);
        assert_eq!(request.target, Some(format!("{target}orders/7")));
        assert_eq!(request.credential.as_deref(), credential);
        assert_eq!(request.key.as_deref(), Some("order-7"));
        assert_eq!(request.body, b"{}");
        let clock = asked(step(&mut wl, stream, "ask@clock -").unwrap());
        assert_eq!((clock.target, clock.credential), (None, None));
    }
}

#[test]
fn an_answer_comes_back_and_a_restored_workload_carries_on() {
    let given = given("orders", "https://a.example/", None);
    let mut wl = load(&given);
    asked(step(&mut wl, "orders", "ask x").unwrap());
    let response = Response {
        request: EffectId {
            header: OutputHeader {
                input_offset: 3,
                index: 0,
            },
            epoch: 1,
        },
        outcome: Outcome::Ok(b"done".to_vec()),
    };
    // An answer comes from no stream the workload has a name for.
    let answer = Input {
        stream: "wl.relay.resp",
        response: Some(&response),
        ..input(4, b"")
    };
    let answered = outputs(wl.step(answer).unwrap());
    assert_eq!(
        (&*answered[0].name, &*answered[0].payload),
        ("answer", &b"done"[..])
    );
    let chunks = wl.snapshot().unwrap();
    let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    // The names may be bound to something else in the one that carries on.
    let mut next = load(&self::given("orders", "https://b.example/", None));
    next.restore(&chunks).unwrap();
    assert_eq!(next.inspect().unwrap(), r#"{"answers":1}"#);
    let request = asked(step(&mut next, "orders", "ask x").unwrap());
    assert_eq!(request.target.as_deref(), Some("https://b.example/x"));
}

/// Each fails the workload at that input, as a request of a kind the spec does
/// not bind does, and names what was asked.
#[test]
fn what_no_name_covers_breaks_the_contract() {
    let given = given("orders", "https://a.example/v1/", Some("key"));
    for (payload, says) in [
        (
            "ask@other x",
            "\"other\", which is not one of the workload's names",
        ),
        ("ask@orders -", "orders, a stream the workload reads"),
        ("ask -", "service without a path"),
        ("ask@clock now", "clock with the path \"now\""),
        ("ask ../admin", "not a path below its target"),
        ("ask %2e%2e/admin", "not a path below its target"),
        ("ask x/%2E%2E/%2e%2e/admin", "not a path below its target"),
        ("ask /etc", "not a path below its target"),
        ("ask x//y", "not a path below its target"),
    ] {
        let mut wl = load(&given);
        match step(&mut wl, "orders", payload) {
            Err(WorkloadError::Failed(failure)) => {
                assert_eq!(failure.kind, FailureKind::Contract, "{payload}");
                assert!(
                    failure.message.contains(says),
                    "{payload}: {}",
                    failure.message
                );
            }
            other => panic!("{payload}: {other:?}"),
        }
    }
    // Nor is a record of a stream no name reads one to guess about.
    let mut wl = load(&given);
    let stray = step(&mut wl, "elsewhere", "hello").unwrap_err();
    assert!(stray.to_string().contains("elsewhere"), "{stray}");
}

#[test]
fn names_go_with_a_module_that_takes_them() {
    let runtime = Runtime::new().unwrap();
    let load = |module: &str, given: &Given| {
        runtime
            .load_with(&felixd_testkit::workload(module), Limits::default(), given)
            .err()
    };
    let named = given("orders", "https://a.example/", None);
    assert_eq!(
        load("counter", &named),
        Some(LoadError::TakesNoNames("0.2.0".to_owned()))
    );
    assert_eq!(
        load("threshold", &named),
        Some(LoadError::TakesNoNames("0.5.0".to_owned()))
    );
    assert_eq!(
        load("join", &Given::default()),
        Some(LoadError::NeedsNames("0.6.0".to_owned()))
    );
    assert_eq!(
        load("relay", &Given::default()),
        Some(LoadError::NeedsNames("0.7.0".to_owned()))
    );
    // A module says which of its names it cannot do without.
    let mut without = named;
    let only: GuestNames = serde_json::from_str(r#"{"orders": {"read": "orders"}}"#).unwrap();
    without.names = only;
    assert_eq!(
        load("relay", &without),
        Some(LoadError::Settings(
            "it needs a name service to ask".to_owned()
        ))
    );
}
