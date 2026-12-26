//! Admission with a typed request type, `test:thing/make@1`, which needs
//! the grant `thing.make` and refuses a thing that exists, and another,
//! `test:bundle/make@1`, which makes things and workloads together. They exist
//! so the tests can show a typed request decided against the tenant's rules
//! that admission's copiers put on `sys.intake`, and one accepted with items.
//! The tests' principal is a seeder, so a copy can be asked for through it,
//! and it decides for the namespace `felixd-oa` too.

use felixd_core::admission::{Allowed, Asked, Change, Item, Policy, Refusal, TypeRule};

fn make(asked: &Asked) -> Result<Allowed, Refusal> {
    match asked.held() {
        Some(_) => Err(Refusal::new(
            "exists",
            format!("thing {} exists", asked.request.key),
        )),
        None => Ok(Change::Put.into()),
    }
}

/// `{"things": [key, …], "workloads": [request, …]}`: all of them, or none.
fn bundle(asked: &Asked) -> Result<Allowed, Refusal> {
    let list = |name: &str| {
        let list = asked.request.body.get(name).and_then(|l| l.as_array());
        list.into_iter().flatten()
    };
    let things = list("things").map(|key| match key.as_str() {
        Some(key) => Ok(Item::typed(TYPES[0].kind, key, serde_json::Value::Null)),
        None => Err(Refusal::new("invalid_body", "a thing's key is not text")),
    });
    let workloads = list("workloads").map(|request| Ok(Item::workload(request.clone())));
    Ok(Allowed {
        items: workloads.chain(things).collect::<Result<_, _>>()?,
        ..Change::Put.into()
    })
}

const TYPES: &[TypeRule] = &[
    TypeRule {
        kind: "test:thing/make@1",
        grant: "thing.make",
        also: &[],
        check: make,
    },
    TypeRule {
        kind: "test:bundle/make@1",
        grant: "thing.make",
        also: &[],
        check: bundle,
    },
];

fn policy() -> Policy {
    Policy {
        types: TYPES,
        // The tests' own principal, so a copy may be started through
        // admission from another workload's state, with the test target's
        // effect, which a copy of a workload that asks binds.
        seeders: &["p:dev"],
        effect_kinds: &["felixd:test/actuate@0.1.0"],
        // One admission for two namespaces (NineLives' decision 0036): the
        // tests' second namespace, whose workloads this one decides.
        namespaces: &["felixd-oa"],
        ..Policy::default()
    }
}

include!("../../admission/src/component.rs");
