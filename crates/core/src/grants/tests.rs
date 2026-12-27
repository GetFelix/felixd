use super::*;

const NONE: Extras = Extras {
    trim: false,
    wide_publish: false,
    drivers: Vec::new(),
    admission_for: Vec::new(),
    admitted_by: None,
};
const TRIM: Extras = Extras {
    trim: true,
    wide_publish: false,
    drivers: Vec::new(),
    admission_for: Vec::new(),
    admitted_by: None,
};
const WIDE: Extras = Extras {
    trim: false,
    wide_publish: true,
    drivers: Vec::new(),
    admission_for: Vec::new(),
    admitted_by: None,
};

fn holds(role: Role, action: &str, object: &str) -> bool {
    role_policies(role, "t", "prod")
        .iter()
        .any(|p| p.action == action && p.object == object)
}

#[test]
fn only_admission_writes_specs_and_creates_streams() {
    for role in Role::ALL {
        let admission = role == Role::Admission;
        assert_eq!(
            holds(role, "stream.publish", "stream:t/prod.sys/sys.specs"),
            admission,
            "{role:?}"
        );
        // A wildcard in the system namespace would reach sys.specs.
        assert!(
            !holds(role, "stream.publish", "stream:t/prod.sys/*"),
            "{role:?}"
        );
        assert_eq!(
            role_policies(role, "t", "prod")
                .iter()
                .any(|p| p.action.ends_with(".manage")),
            admission,
            "{role:?}"
        );
    }
    assert!(holds(Role::Admission, "stream.manage", "stream:t/prod/*"));
}

#[test]
fn a_submitter_publishes_only_requests() {
    let publishes: Vec<_> = role_policies(Role::Submitter, "t", "prod")
        .into_iter()
        .filter(|p| p.action == "stream.publish")
        .map(|p| p.object)
        .collect();
    assert_eq!(
        publishes,
        [
            "stream:t/prod.sys/sys.intake",
            "stream:t/prod.sys/sys.names.in"
        ]
    );
    assert!(holds(
        Role::Submitter,
        "cache.write",
        "cache:t/prod/modules"
    ));
    // It reads whether a module is there (#468), but no chunk and no spec
    // beyond whether admission runs.
    assert!(holds(Role::Submitter, "cache.read", "cache:t/prod/modules"));
    assert!(!holds(Role::Submitter, "cache.read", "cache:t/prod/chunks"));
}

#[test]
fn roles_are_per_namespace() {
    assert_eq!(Role::Node.subject("prod"), "role:felixd.prod.node");
    for policy in policies("t", "prod") {
        assert!(policy.subject.starts_with("role:felixd.prod."));
        // Admission reads the tenant's rules to copy what reaches a revoked
        // principal, whichever namespace they are in (#394); it changes none.
        if policy.action == "rbac.view" {
            assert_eq!(
                (policy.subject.as_str(), policy.object.as_str()),
                ("role:felixd.prod.admission", "tenant:t")
            );
            continue;
        }
        assert!(
            policy.object.contains(":t/prod/") || policy.object.contains(":t/prod.sys/"),
            "{policy:?}"
        );
    }
}

fn held(role: Role) -> Vec<Policy> {
    role_policies(role, "t", "prod")
}

fn all() -> Vec<Policy> {
    policies("t", "prod")
}

fn group(user: &str, role: Role) -> Grouping {
    Grouping {
        user: user.to_owned(),
        role: role.subject("prod"),
    }
}

#[test]
fn an_audit_returns_only_the_missing_rules() {
    assert_eq!(audit("t", "prod", &[], &[], NONE).unwrap(), all());
    assert!(audit("t", "prod", &all(), &[], NONE).unwrap().is_empty());
    let missing = audit("t", "prod", &held(Role::Node), &[], NONE).unwrap();
    assert_eq!(missing.len(), all().len() - held(Role::Node).len());
}

#[test]
fn a_wider_rule_under_a_felixd_role_is_refused() {
    let mut rules = all();
    rules.push(Policy {
        subject: Role::Node.subject("prod"),
        object: "stream:t/prod.sys/*".to_owned(),
        action: "stream.publish".to_owned(),
    });
    assert!(audit("t", "prod", &rules, &[], NONE).is_err());
    // Rules of other subjects and of another namespace's roles are not ours.
    let mut other = all();
    other.push(Policy {
        subject: "role:ops".to_owned(),
        object: "stream:t/*".to_owned(),
        action: "stream.publish".to_owned(),
    });
    other.push(Policy {
        subject: Role::Node.subject("prod.x"),
        object: "stream:t/prod.x/*".to_owned(),
        action: "stream.publish".to_owned(),
    });
    assert!(audit("t", "prod", &other, &[], NONE).unwrap().is_empty());
    let mut unknown = all();
    unknown.push(Policy {
        subject: "role:felixd.prod.extra".to_owned(),
        object: "stream:t/prod/*".to_owned(),
        action: "stream.manage".to_owned(),
    });
    assert!(audit("t", "prod", &unknown, &[], NONE).is_err());
}

#[test]
fn a_principal_holding_two_roles_or_a_nested_role_is_refused() {
    let one = [group("alice", Role::Node), group("bob", Role::Admission)];
    assert!(audit("t", "prod", &all(), &one, NONE).is_ok());
    let both = [group("alice", Role::Node), group("alice", Role::Admission)];
    assert!(audit("t", "prod", &all(), &both, NONE).is_err());
    let nested = [Grouping {
        user: Role::Node.subject("prod"),
        role: "role:admin".to_owned(),
    }];
    assert!(audit("t", "prod", &all(), &nested, NONE).is_err());
    let unknown = [Grouping {
        user: "alice".to_owned(),
        role: "role:felixd.prod.extra".to_owned(),
    }];
    assert!(audit("t", "prod", &all(), &unknown, NONE).is_err());
}

/// Deleting history is off until the operator asks for it: no role holds
/// `stream.trim` in what `init` always writes, and the opt-in rules are the
/// node's: the workload namespace, and `sys.facts` by exact name (a wildcard
/// on `sys.*` would reach `sys.specs`). (Admission's `stream.manage` includes
/// trim at the broker.)
#[test]
fn no_role_is_granted_trim_unless_asked() {
    for role in Role::ALL {
        assert!(
            role_policies(role, "t", "prod")
                .iter()
                .all(|p| p.action != "stream.trim"),
            "{role:?}"
        );
    }
    let node = Role::Node.subject("prod");
    let rule = |object: &str| Policy {
        subject: node.clone(),
        object: object.to_owned(),
        action: "stream.trim".to_owned(),
    };
    assert_eq!(
        trim_policies("t", "prod"),
        [rule("stream:t/prod/*"), rule("stream:t/prod.sys/sys.facts")]
    );
}

/// `felixd init` writes what `audit` returns as missing: the trim rule only
/// with `--grant-trim`, and only once.
#[test]
fn init_writes_the_trim_grant_only_when_asked() {
    assert_eq!(audit("t", "prod", &[], &[], NONE).unwrap(), all());
    let mut with_trim = all();
    with_trim.extend(trim_policies("t", "prod"));
    assert_eq!(audit("t", "prod", &[], &[], TRIM).unwrap(), with_trim);
    assert_eq!(
        audit("t", "prod", &all(), &[], TRIM).unwrap(),
        trim_policies("t", "prod")
    );
    let mut held = with_trim;
    assert!(audit("t", "prod", &held, &[], TRIM).unwrap().is_empty());
    // A namespace that holds only the workload rule gets the facts rule.
    held.pop();
    assert_eq!(
        audit("t", "prod", &held, &[], TRIM).unwrap(),
        [trim_policies("t", "prod").pop().unwrap()]
    );
}

/// Running `init` without the flag after it was run with it neither fails nor
/// takes the grant back.
#[test]
fn a_held_trim_grant_is_not_an_error_without_the_flag() {
    let mut held = all();
    held.extend(trim_policies("t", "prod"));
    assert!(audit("t", "prod", &held, &[], NONE).unwrap().is_empty());
    // Only that rule: the same action on the system namespace is too wide.
    let mut wider = all();
    wider.push(Policy {
        object: "stream:t/prod.sys/*".to_owned(),
        ..trim_policies("t", "prod").remove(0)
    });
    assert!(audit("t", "prod", &wider, &[], TRIM).is_err());
    // And another role does not get it.
    let mut other = all();
    other.push(Policy {
        subject: Role::Submitter.subject("prod"),
        ..trim_policies("t", "prod").remove(0)
    });
    assert!(audit("t", "prod", &other, &[], TRIM).is_err());
}

/// Only admission writes specs (#238). A namespace `init` set up before still
/// holds the node's write, which an older node in the cluster needs, so it is
/// not an error and `init` neither writes it nor takes it back.
#[test]
fn only_admission_writes_specs_and_a_held_node_write_is_not_an_error() {
    let workloads = "cache:t/prod/workloads";
    for role in Role::ALL {
        assert_eq!(
            holds(role, "cache.write", workloads),
            role == Role::Admission,
            "{role:?}"
        );
    }
    let retired = retired_policies("t", "prod");
    assert_eq!(
        retired,
        [Policy {
            subject: Role::Node.subject("prod"),
            object: workloads.to_owned(),
            action: "cache.write".to_owned(),
        }]
    );
    let mut held = all();
    held.extend(retired.clone());
    assert!(audit("t", "prod", &held, &[], NONE).unwrap().is_empty());
    assert!(
        !audit("t", "prod", &[], &[], TRIM)
            .unwrap()
            .contains(&retired[0])
    );
    // Another role holding it is still refused.
    let mut other = all();
    other.push(Policy {
        subject: Role::Submitter.subject("prod"),
        ..retired_policies("t", "prod").remove(0)
    });
    assert!(audit("t", "prod", &other, &[], NONE).is_err());
}

#[test]
fn a_node_holds_a_lease_template_for_each_stream_a_holder_writes() {
    let node = held(Role::Node);
    for kind in names::HELD_STREAM_KINDS {
        let template = lease_template("t", "prod", kind);
        assert_eq!(template, format!("stream:t/prod/wl.{{leases}}.{kind}"));
        assert!(holds(Role::Node, "stream.publish", &template), "{kind}");
    }
    // Only the node role, and only publish.
    for role in [Role::Admission, Role::Submitter] {
        assert!(
            !held(role).iter().any(|p| p.object.contains('{')),
            "{role:?}"
        );
    }
    assert!(
        node.iter()
            .filter(|p| p.object.contains('{'))
            .all(|p| p.action == "stream.publish")
    );
}

/// A node writes a workload's streams only through the lease templates: no
/// rule of its own reaches a workload stream, unless asked for (#74, #229).
#[test]
fn a_node_publishes_to_workload_streams_only_with_a_lease_token_unless_asked() {
    let publishes: Vec<_> = role_policies(Role::Node, "t", "prod")
        .into_iter()
        .filter(|p| p.action == "stream.publish")
        .map(|p| p.object)
        .collect();
    assert_eq!(
        publishes,
        [
            "stream:t/prod.sys/sys.facts",
            "stream:t/prod/wl.{leases}.out",
            "stream:t/prod/wl.{leases}.merge",
            "stream:t/prod/wl.{leases}.placed",
            "stream:t/prod/wl.{leases}.snap",
            "stream:t/prod/wl.{leases}.resp",
            "stream:t/prod/wl.{leases}.arch",
            "stream:t/prod/wl.{leases}.calls",
        ]
    );
    let wide = wide_publish_policies("t", "prod");
    assert_eq!(
        wide,
        [Policy {
            subject: Role::Node.subject("prod"),
            object: "stream:t/prod/*".to_owned(),
            action: "stream.publish".to_owned(),
        }]
    );
    assert!(!all().contains(&wide[0]));
}

/// `init --grant-wide-publish` writes the wide rule once. A namespace set up
/// before #74 holds it, which is not an error with or without the flag, and
/// `init` does not take it back. Another role holding it is refused.
#[test]
fn the_wide_publish_grant_is_written_only_when_asked_and_kept_when_held() {
    let mut with_wide = all();
    with_wide.extend(wide_publish_policies("t", "prod"));
    assert_eq!(audit("t", "prod", &[], &[], WIDE).unwrap(), with_wide);
    assert!(
        audit("t", "prod", &with_wide, &[], WIDE)
            .unwrap()
            .is_empty()
    );
    assert!(
        audit("t", "prod", &with_wide, &[], NONE)
            .unwrap()
            .is_empty()
    );
    let both = Extras {
        trim: true,
        wide_publish: true,
        drivers: Vec::new(),
        admission_for: Vec::new(),
        admitted_by: None,
    };
    let mut everything = with_wide.clone();
    everything.extend(trim_policies("t", "prod"));
    assert_eq!(audit("t", "prod", &[], &[], both).unwrap(), everything);
    let mut other = all();
    other.push(Policy {
        subject: Role::Admission.subject("prod"),
        ..wide_publish_policies("t", "prod").remove(0)
    });
    assert!(audit("t", "prod", &other, &[], WIDE).is_err());
}

/// A plugin's driver role is written only with `--grant-driver <plugin>`:
/// the plugin's own keys in the resource claim caches, and the lease
/// templates through which a claim's token reaches the host's action log
/// and events or the resource's observed entry. A host's claim key is its
/// principal's alone.
#[test]
fn a_plugins_drivers_hold_its_keys_and_templates_only_when_asked() {
    let role = driver_subject("prod", "vm-qemu");
    assert_eq!(role, "role:felixd.prod.driver-vm-qemu");
    assert!(all().iter().all(|p| p.subject != role));
    let driver = driver_policies("t", "prod", "vm-qemu");
    let has = |action: &str, object: &str| {
        driver
            .iter()
            .any(|p| p.action == action && p.object == object)
    };
    for cache in ["driver-leases", "driver-epochs"] {
        assert!(
            has("cache.write", &format!("cache:t/prod/{cache}/vm-qemu.*")),
            "{cache}"
        );
        // Not the whole cache, so not another plugin's keys.
        assert!(
            !has("cache.write", &format!("cache:t/prod/{cache}")),
            "{cache}"
        );
    }
    assert!(has(
        "stream.publish",
        "stream:t/prod/drv.{driver-hosts}.actions"
    ));
    assert!(has(
        "stream.subscribe",
        "stream:t/prod/drv.{driver-hosts}.actions"
    ));
    // Events go to the plugin's one stream, with the driver's own principal.
    assert!(has("stream.publish", "stream:t/prod/obs.vm-qemu"));
    assert!(!has("stream.publish", "stream:t/prod/obs.{driver-hosts}"));
    assert!(has("cache.write", "cache:t/prod/observed/{driver-leases}"));
    // It reads its own plugin's desired entries, and writes none.
    assert!(has("cache.read", "cache:t/prod/desired/vm-qemu.*"));
    assert!(
        driver
            .iter()
            .all(|p| !(p.object.contains("/desired") && p.action != "cache.read"))
    );
    // The role writes no host key: each host's principal gets its own.
    assert!(
        driver
            .iter()
            .all(|p| !(p.action == "cache.write" && p.object.contains("driver-host")))
    );
    let host = driver_host_policies("t", "prod", "p:h1-qemu", "h1.dc2", "vm-qemu").unwrap();
    assert!(host.iter().all(|p| p.subject == "p:h1-qemu"));
    assert!(host.iter().any(
        |p| p.action == "cache.write" && p.object == "cache:t/prod/driver-hosts/h1.dc2.vm-qemu"
    ));
    assert!(host.iter().any(|p| p.action == "cache.write"
        && p.object == "cache:t/prod/driver-host-epochs/h1.dc2.vm-qemu"));
    // A host or plugin that would widen the grant is refused.
    for (host, plugin) in [
        ("*", "vm-qemu"),
        ("h1/x", "vm-qemu"),
        ("", "vm-qemu"),
        ("h1..x", "vm-qemu"),
        ("h1", "*"),
        ("h1", "vm.qemu"),
    ] {
        let refused = driver_host_policies("t", "prod", "p:h1-qemu", host, plugin);
        assert!(refused.is_err(), "{host:?} {plugin:?}");
    }
    // No wildcard but the plugin's own key prefixes.
    assert!(
        driver
            .iter()
            .all(|p| !p.object.contains('*') || p.object.ends_with("/vm-qemu.*")),
        "{driver:?}"
    );
    // An audit wants them only when asked, and holding them is fine either
    // way; a plugin name with a dot is refused.
    let missing = audit("t", "prod", &all(), &[], Extras::default()).unwrap();
    assert!(missing.is_empty(), "{missing:?}");
    let asked = Extras {
        drivers: vec!["vm-qemu".to_owned()],
        ..Extras::default()
    };
    assert_eq!(
        audit("t", "prod", &all(), &[], asked.clone()).unwrap(),
        driver
    );
    let mut held = all();
    held.extend(driver.clone());
    assert!(
        audit("t", "prod", &held, &[], Extras::default())
            .unwrap()
            .is_empty()
    );
    let dotted = Extras {
        drivers: vec!["vm.qemu".to_owned()],
        ..Extras::default()
    };
    assert!(audit("t", "prod", &all(), &[], dotted).is_err());
    // A driver is a principal of its own.
    let driver_group = |user: &str| Grouping {
        user: user.to_owned(),
        role: role.clone(),
    };
    assert!(
        audit(
            "t",
            "prod",
            &held,
            &[driver_group("p:h1-qemu")],
            asked.clone()
        )
        .is_ok()
    );
    let both = [group("p:host-a", Role::Node), driver_group("p:host-a")];
    assert!(audit("t", "prod", &held, &both, asked).is_err());
}

/// The chunk secret is read only by the roles that store chunks or may run
/// a module: nodes, which read every cache, and submitters (#77). Admission
/// reads the chunks it checks, never the secret.
#[test]
fn only_nodes_and_submitters_read_the_chunk_secret() {
    let reads = |role| {
        holds(role, "cache.read", "cache:t/prod/secrets")
            || holds(role, "cache.read", "cache:t/prod/*")
    };
    assert!(reads(Role::Node));
    assert!(reads(Role::Submitter));
    assert!(!reads(Role::Admission));
    assert!(holds(Role::Submitter, "cache.write", "cache:t/prod/chunks"));
    assert!(holds(Role::Admission, "cache.read", "cache:t/prod/chunks"));
    assert!(!holds(
        Role::Admission,
        "cache.write",
        "cache:t/prod/chunks"
    ));
}

/// A viewer reads every stream and every cache but the chunk secret, and
/// writes nothing: no publish, no cache write, no lease template, no control
/// plane right (#452).
#[test]
fn a_viewer_reads_everything_but_the_secret_and_writes_nothing() {
    let rules = role_policies(Role::Viewer, "t", "prod");
    assert!(
        rules
            .iter()
            .all(|p| p.action == "stream.subscribe" || p.action == "cache.read"),
        "{rules:?}"
    );
    assert!(holds(Role::Viewer, "stream.subscribe", "stream:t/prod/*"));
    assert!(holds(
        Role::Viewer,
        "stream.subscribe",
        "stream:t/prod.sys/*"
    ));
    for cache in names::CACHES {
        assert_eq!(
            holds(Role::Viewer, "cache.read", &format!("cache:t/prod/{cache}")),
            cache != names::SECRETS,
            "{cache}"
        );
    }
    assert!(!holds(Role::Viewer, "cache.read", "cache:t/prod/*"));
    assert_eq!(Role::Viewer.subject("prod"), "role:felixd.prod.viewer");
}

/// `--grant-driver vm-qemu=vm-placement` grants the plugin's keys of the
/// controller's view and its output stream, beside the plugin's own rules.
/// An audit takes them, and the template an earlier init wrote for a stream
/// per host, as a driver role's.
#[test]
fn a_driver_reads_its_controllers_view() {
    let parsed = |flag: &str| DriverGrant::parse(flag);
    assert_eq!(
        parsed("vm-qemu").unwrap(),
        DriverGrant {
            plugin: "vm-qemu".to_owned(),
            view: None
        }
    );
    assert_eq!(
        parsed("vm-qemu=vm-placement").unwrap().view,
        Some(("vm-placement".to_owned(), "desired".to_owned()))
    );
    assert_eq!(
        parsed("guest-dhcp=ipam/leases").unwrap().view,
        Some(("ipam".to_owned(), "leases".to_owned()))
    );
    for refused in [
        "vm.qemu=vm-placement",
        "vm-qemu=",
        "vm-qemu=*",
        "vm-qemu=vm-placement/",
        "vm-qemu=vm-placement/*",
        "vm-qemu=vm-placement/a/b",
        "vm-qemu=Vm",
    ] {
        assert!(parsed(refused).is_err(), "{refused}");
    }

    let view = driver_view_policies("t", "prod", "vm-qemu", "vm-placement", "desired");
    let role = driver_subject("prod", "vm-qemu");
    assert!(view.iter().all(|p| p.subject == role));
    let objects: Vec<(&str, &str)> = view
        .iter()
        .map(|p| (p.action.as_str(), p.object.as_str()))
        .collect();
    assert_eq!(
        objects,
        [
            (
                "cache.read",
                "cache:t/prod/views/vm-placement/desired/vm-qemu.*"
            ),
            ("stream.subscribe", "stream:t/prod/wl.vm-placement.out"),
        ]
    );

    let asked = Extras {
        drivers: vec!["vm-qemu=vm-placement".to_owned()],
        ..Extras::default()
    };
    let mut wanted = driver_policies("t", "prod", "vm-qemu");
    wanted.extend(view.clone());
    assert_eq!(audit("t", "prod", &all(), &[], asked).unwrap(), wanted);
    let mut held = all();
    held.extend(wanted);
    held.extend(retired_driver_policies("t", "prod", "vm-qemu"));
    assert!(
        audit("t", "prod", &held, &[], Extras::default())
            .unwrap()
            .is_empty()
    );
    // Not another workload's streams, nor the whole cache.
    for wider in [
        ("cache.read", "cache:t/prod/views"),
        ("cache.read", "cache:t/prod/views/vm-placement/desired/*"),
        ("cache.read", "cache:t/prod/views/*/desired/vm-qemu.*"),
        ("stream.subscribe", "stream:t/prod/*"),
        ("stream.subscribe", "stream:t/prod/wl.*.out"),
        ("stream.publish", "stream:t/prod/wl.vm-placement.out"),
    ] {
        let mut held = all();
        held.push(Policy {
            subject: role.clone(),
            object: wider.1.to_owned(),
            action: wider.0.to_owned(),
        });
        assert!(
            audit("t", "prod", &held, &[], Extras::default()).is_err(),
            "{wider:?}"
        );
    }
}

/// One admission deciding for another namespace (NineLives' 0036): its own
/// namespace's init writes admission's rules in the listed one and that
/// one's nodes' read of the decisions; the listed namespace's init, told who
/// admits for it, takes that read as its own, and refuses it otherwise.
#[test]
fn one_admission_crosses_into_the_namespaces_it_decides_for() {
    let listed = Extras {
        admission_for: vec!["default".to_owned()],
        ..Extras::default()
    };
    let across = across_policies("t", "system", &["default".to_owned()]);
    let decisions = Policy {
        subject: Role::Node.subject("default"),
        object: "stream:t/system/wl.admission.out".to_owned(),
        action: "stream.subscribe".to_owned(),
    };
    assert!(across.contains(&decisions));
    assert!(across.contains(&Policy {
        subject: Role::Admission.subject("system"),
        object: "stream:t/default.sys/sys.specs".to_owned(),
        action: "stream.publish".to_owned(),
    }));
    assert!(across.contains(&Policy {
        subject: Role::Admission.subject("system"),
        object: "stream:t/default/*".to_owned(),
        action: "stream.manage".to_owned(),
    }));
    // Every rule is admission's of system or the listed nodes' one read.
    assert!(
        across
            .iter()
            .all(|p| p.subject == Role::Admission.subject("system") || *p == decisions)
    );
    let wanted = audit("t", "system", &[], &[], listed).unwrap();
    assert!(across.iter().all(|p| wanted.contains(p)));
    // Held, they are fine there, and refused without the flag.
    let mut held = policies("t", "system");
    held.extend(
        across
            .iter()
            .filter(|p| p.subject != decisions.subject)
            .cloned(),
    );
    assert!(audit("t", "system", &held, &[], Extras::default()).is_err());
    assert_eq!(
        audit(
            "t",
            "system",
            &held,
            &[],
            Extras {
                admission_for: vec!["default".to_owned()],
                ..Extras::default()
            }
        )
        .unwrap(),
        vec![decisions.clone()]
    );
    // The listed namespace: its nodes' read is its own once it knows who
    // admits for it.
    let mut there = policies("t", "default");
    there.push(decisions.clone());
    assert!(audit("t", "default", &there, &[], Extras::default()).is_err());
    let by_system = Extras {
        admitted_by: Some("system".to_owned()),
        ..Extras::default()
    };
    assert_eq!(
        audit("t", "default", &there, &[], by_system).unwrap(),
        vec![]
    );
}
