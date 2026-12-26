//! Admission with one typed request type, `test:thing/make@1`, which needs
//! the grant `thing.make` and refuses a thing that exists. It exists so the
//! tests can show a typed request decided against the tenant's rules that
//! admission's copiers put on `sys.intake`.

use felixd_core::admission::{Change, Policy, Resources, TypeRule, TypedRequest};

fn make(request: &TypedRequest, held: &Resources) -> Result<Change, String> {
    match held
        .get("thing")
        .and_then(|things| things.get(&request.key))
    {
        Some(_) => Err(format!("thing {} exists", request.key)),
        None => Ok(Change::Put),
    }
}

const TYPES: &[TypeRule] = &[TypeRule {
    kind: "test:thing/make@1",
    grant: "thing.make",
    check: make,
}];

fn policy() -> Policy {
    Policy {
        types: TYPES,
        ..Policy::default()
    }
}

include!("../../admission/src/component.rs");
