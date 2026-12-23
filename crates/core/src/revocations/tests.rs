use super::*;

fn grant(subject: &str, object: &str) -> Grant {
    Grant {
        subject: subject.to_owned(),
        object: object.to_owned(),
        action: "stream.subscribe".to_owned(),
    }
}

fn assign(user: &str, role: &str) -> Assignment {
    Assignment {
        user: user.to_owned(),
        role: role.to_owned(),
    }
}

fn tenant() -> (Vec<Grant>, Vec<Assignment>) {
    (
        vec![
            grant("p:bob", "stream:t/ns/orders"),
            grant("role:reader", "stream:t/ns/prices"),
            grant("role:auditor", "stream:t/ns/audit"),
            grant("p:carol", "stream:t/ns/private"),
            grant("group:ops", "stream:t/ns/ops"),
        ],
        vec![
            assign("p:bob", "role:reader"),
            assign("role:reader", "role:auditor"),
            assign("p:carol", "role:other"),
        ],
    )
}

/// A principal is reached by its own grants and its roles', roles of roles
/// included, and by nothing of anyone else's.
#[test]
fn a_principal_is_reached_by_its_own_grants_and_its_roles() {
    let (grants, assignments) = tenant();
    let (reached, by) = reaching("p:bob", &grants, &assignments);
    let objects: Vec<&str> = reached.iter().map(|g| g.object.as_str()).collect();
    assert_eq!(
        objects,
        [
            "stream:t/ns/orders",
            "stream:t/ns/audit",
            "stream:t/ns/prices"
        ]
    );
    assert_eq!(
        by,
        [
            assign("p:bob", "role:reader"),
            assign("role:reader", "role:auditor")
        ]
    );
    let (reached, _) = reaching("p:nobody", &grants, &assignments);
    assert!(reached.is_empty());
}

/// A cycle of roles ends.
#[test]
fn a_cycle_of_roles_ends() {
    let grants = vec![grant("role:a", "stream:t/ns/x")];
    let assignments = vec![
        assign("p:bob", "role:a"),
        assign("role:a", "role:b"),
        assign("role:b", "role:a"),
    ];
    let (reached, by) = reaching("p:bob", &grants, &assignments);
    assert_eq!(reached, grants);
    assert_eq!(by.len(), 3);
}

/// A revocation of every principal carries the whole tenant, and a record
/// round-trips with its format.
#[test]
fn a_revocation_of_everyone_carries_the_whole_tenant_and_round_trips() {
    let (grants, assignments) = tenant();
    let all = Revocation::of(7, ALL, 100, &grants, &assignments);
    assert_eq!(all.grants.len(), grants.len());
    assert_eq!(all.assignments.len(), assignments.len());
    let bytes = all.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""format":1"#));
    assert_eq!(Revocation::decode(&bytes), Ok(all));
}
