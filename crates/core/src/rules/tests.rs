use super::*;

fn grant(subject: &str, action: &str, object: &str) -> Grant {
    Grant {
        subject: subject.to_owned(),
        object: object.to_owned(),
        action: action.to_owned(),
    }
}

fn assign(user: &str, role: &str) -> Assignment {
    Assignment {
        user: user.to_owned(),
        role: role.to_owned(),
    }
}

fn rules() -> Rules {
    Rules::of(
        "t",
        "ns",
        &[
            grant("p:bob", "stream.subscribe", "stream:t/ns/orders"),
            grant("role:reader", "stream.subscribe", "stream:t/ns/prices"),
            grant("role:auditor", "stream.subscribe", "stream:t/ns.sys/*"),
            grant("group:ops", "vm.create", "vm:t/ns/*"),
            grant("p:carol", "vm.create", "vm:t/ns/vm/:id"),
        ],
        &[
            assign("p:bob", "role:reader"),
            assign("role:reader", "role:auditor"),
        ],
    )
}

/// The same rules in another order are the same copy.
#[test]
fn the_same_rules_hash_the_same_in_any_order() {
    let a = rules();
    let mut grants = a.grants.clone();
    grants.reverse();
    grants.push(grants[0].clone());
    let b = Rules::of("t", "ns", &grants, &a.assignments);
    assert_eq!(a.hash, b.hash);
    assert_eq!(a, b);
    let c = Rules::of("t", "other", &a.grants, &a.assignments);
    assert_ne!(a.hash, c.hash);
}

#[test]
fn a_principal_holds_its_own_grants_and_its_roles_and_roles_of_roles() {
    let r = rules();
    assert!(r.allows("p:bob", "stream.subscribe", "stream:t/ns/orders"));
    assert!(r.allows("p:bob", "stream.subscribe", "stream:t/ns/prices"));
    assert!(r.allows("p:bob", "stream.subscribe", "stream:t/ns.sys/sys.facts"));
    assert!(!r.allows("p:bob", "stream.subscribe", "stream:t/ns/secret"));
    assert!(!r.allows("p:bob", "stream.publish", "stream:t/ns/orders"));
    assert!(!r.allows("p:dave", "stream.subscribe", "stream:t/ns/orders"));
}

/// Who is in a group cannot be told, so its grants count for everyone.
#[test]
fn a_group_grant_counts_as_held() {
    assert!(rules().allows("p:dave", "vm.create", "vm:t/ns/vm/7f3c"));
}

#[test]
fn objects_match_as_casbin_key_match2_does() {
    assert!(object_matches("stream:t/ns/orders", "stream:t/ns/*"));
    assert!(object_matches("stream:t/ns/", "stream:t/ns/*"));
    assert!(object_matches("stream:t/ns/a/b", "stream:t/ns/*"));
    assert!(!object_matches("stream:t/ns", "stream:t/ns/*"));
    assert!(!object_matches("stream:t/other/x", "stream:t/ns/*"));
    // `:name` is one path segment.
    assert!(object_matches("vm:t/ns/vm/7f3c", "vm:t/ns/vm/:id"));
    assert!(!object_matches("vm:t/ns/vm/7f3c/disk", "vm:t/ns/vm/:id"));
    // `:t` after `stream` is a segment too, as in Felix.
    assert!(object_matches("streamx/ns/a", "stream:t/ns/*"));
    // A `.` is any one character.
    assert!(object_matches(
        "stream:t/ns.sys/sys.facts",
        "stream:t/ns.sys/sys.facts"
    ));
    assert!(object_matches(
        "stream:t/nsxsys/sysxfacts",
        "stream:t/ns.sys/sys.facts"
    ));
    // A `*` after anything but `/` or `.` repeats it, as in a regex.
    assert!(object_matches("a/one", "a/one-*"));
    assert!(object_matches("a/one--", "a/one-*"));
    assert!(!object_matches("a/one-0", "a/one-*"));
    assert!(object_matches("a/ask.vm.create.web-1", "a/ask.vm.create.*"));
    // The whole object must match.
    assert!(!object_matches("stream:t/ns/ordersx", "stream:t/ns/orders"));
    assert!(!object_matches("xstream:t/ns/orders", "stream:t/ns/orders"));
}

/// A large copy is split, every part names the copy, and the assembler puts
/// it back together; a part out of order starts over.
#[test]
fn a_split_copy_is_assembled_from_its_parts_in_order() {
    let grants: Vec<Grant> = (0..200)
        .map(|i| {
            grant(
                &format!("p:{i}"),
                "stream.subscribe",
                &format!("stream:t/ns/s{i}"),
            )
        })
        .collect();
    let whole = Rules::of("t", "ns", &grants, &[assign("p:1", "role:x")]);
    let parts = whole.clone().split(2_000);
    assert!(parts.len() > 1);
    for part in &parts {
        assert!(part.encode().len() <= 2_000, "{}", part.encode().len());
        assert_eq!(part.hash, whole.hash);
        assert_eq!(part.parts as usize, parts.len());
        assert_eq!(Rules::decode(&part.encode()).unwrap(), *part);
    }
    let mut assembler = Assembler::default();
    let (last, rest) = parts.split_last().unwrap();
    for part in rest {
        assert_eq!(assembler.push(part.clone()), None);
    }
    assert_eq!(assembler.push(last.clone()), Some(whole.clone()));

    // A copier that stopped part way writes the copy again whole.
    let mut assembler = Assembler::default();
    assert_eq!(assembler.push(parts[0].clone()), None);
    assert_eq!(assembler.push(parts[2].clone()), None);
    for part in rest {
        assert_eq!(assembler.push(part.clone()), None);
    }
    assert_eq!(assembler.push(last.clone()), Some(whole));
}
