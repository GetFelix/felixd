use std::path::PathBuf;

use clap::Parser;

use super::{Cli, Command, Target, parse_target};

#[test]
fn a_lease_ttl_below_two_seconds_is_refused() {
    let parse = |ttl: &str| {
        Cli::try_parse_from([
            "felixd",
            "agent",
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=http://127.0.0.1",
            "--lease-ttl-ms",
            ttl,
        ])
    };
    assert!(parse("1999").is_err());
    assert!(parse("2000").is_ok());
}

/// The command line the README shows for changing the stuck limits.
#[test]
fn the_stuck_limits_are_flags_of_the_agent() {
    let parse = |extra: &[&str]| {
        let mut args = vec![
            "felixd",
            "agent",
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=http://127.0.0.1",
        ];
        args.extend(extra);
        Cli::try_parse_from(args).map(|cli| match cli.command {
            super::Command::Agent {
                stuck_after_ms,
                degraded_backoff_ms,
                ..
            } => (stuck_after_ms, degraded_backoff_ms),
            _ => unreachable!(),
        })
    };
    assert_eq!(parse(&[]).unwrap(), (None, 120_000));
    let example = [
        "--lease-ttl-ms",
        "10000",
        "--stuck-after-ms",
        "30000",
        "--degraded-backoff-ms",
        "60000",
    ];
    assert_eq!(parse(&example).unwrap(), (Some(30_000), 60_000));
    assert!(parse(&["--stuck-after-ms", "soon"]).is_err());
}

#[test]
fn replay_takes_an_offset_or_a_time() {
    assert_eq!(parse_target("42"), Ok(Target::Offset(42)));
    assert_eq!(
        parse_target("1970-01-01T00:00:01.5Z"),
        Ok(Target::Time(1_500_000))
    );
    assert_eq!(
        parse_target("2026-10-29T14:02:00-07:00"),
        Ok(Target::Time(1_793_307_720_000_000))
    );
    assert!(parse_target("14:02").is_err());
    assert!(parse_target("1969-12-31T23:59:59Z").is_err());
}

#[test]
fn metrics_are_off_unless_an_address_is_given() {
    let parse = |extra: &[&str]| {
        let mut args = vec![
            "felixd",
            "agent",
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=http://127.0.0.1",
        ];
        args.extend(extra);
        Cli::try_parse_from(args)
    };
    assert!(parse(&[]).is_ok());
    assert!(parse(&["--metrics-bind", "127.0.0.1:9464"]).is_ok());
    assert!(parse(&["--metrics-bind", "not an address"]).is_err());
    // A limit with no endpoint is a mistake worth saying so.
    assert!(parse(&["--metrics-max-workloads", "5"]).is_err());
}

fn brokers(list: &str) -> Result<Vec<felix_client::Seed>, clap::Error> {
    Cli::try_parse_from([
        "felixd",
        "agent",
        "--tenant=t",
        "--token-file=t.jwt",
        "--controlplane-url=http://127.0.0.1",
        &format!("--brokers={list}"),
    ])
    .map(|cli| match cli.command {
        super::Command::Agent { connection, .. } => connection.brokers().to_vec(),
        _ => unreachable!(),
    })
}

#[test]
fn brokers_may_be_names_or_addresses() {
    use felix_client::Seed;
    let parsed = brokers("felix-0.felix:5000,10.0.0.4:5000,[::1]:5000,localhost:5100").unwrap();
    assert!(matches!(&parsed[0], Seed::Name(n) if n == "felix-0.felix:5000"));
    assert!(matches!(&parsed[1], Seed::Addr(a) if a.to_string() == "10.0.0.4:5000"));
    assert!(matches!(&parsed[2], Seed::Addr(a) if a.to_string() == "[::1]:5000"));
    assert!(matches!(&parsed[3], Seed::Name(n) if n == "localhost:5100"));
}

#[test]
fn a_broker_without_a_usable_port_is_refused() {
    for bad in [
        "felix",
        "felix:",
        "felix:notaport",
        ":5000",
        "felix:70000",
        "[::1]",
    ] {
        assert!(brokers(bad).is_err(), "{bad} was accepted");
    }
}

#[test]
fn a_client_certificate_needs_its_key_and_the_other_way_round() {
    let parse = |extra: &[&str]| {
        let mut args = vec![
            "felixd",
            "agent",
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=https://127.0.0.1",
        ];
        args.extend(extra);
        Cli::try_parse_from(args)
    };
    assert!(parse(&["--client-cert-file=c.pem", "--client-key-file=c.key"]).is_ok());
    assert!(parse(&["--client-cert-file=c.pem"]).is_err());
    assert!(parse(&["--client-key-file=c.key"]).is_err());
    let control_plane = [
        "--controlplane-ca-file=ca.pem",
        "--controlplane-client-cert-file=c.pem",
        "--controlplane-client-key-file=c.key",
    ];
    assert!(parse(&control_plane).is_ok());
    assert!(parse(&control_plane[..2]).is_err());
    assert!(parse(&[control_plane[0], control_plane[2]]).is_err());
    // A CA alone is fine: it only changes what is trusted.
    assert!(parse(&control_plane[..1]).is_ok());
}

#[test]
fn only_the_agent_takes_a_refresh_token() {
    let connection = [
        "--brokers=127.0.0.1:5000",
        "--tenant=t",
        "--token-file=t.jwt",
        "--controlplane-url=https://127.0.0.1",
        "--refresh-token-file=r.jwt",
    ];
    let parse = |command: &[&str]| {
        let mut args = vec!["felixd"];
        args.extend(command);
        args.extend(connection);
        Cli::try_parse_from(args)
    };
    match parse(&["agent"]).unwrap().command {
        Command::Agent {
            refresh_token_file, ..
        } => assert_eq!(refresh_token_file, Some(PathBuf::from("r.jwt"))),
        _ => panic!("not the agent"),
    }
    // A command that runs once never spends the chain the agent relies on.
    assert!(parse(&["ps"]).is_err());
}

/// `felixd run` leaves its settings unset when they are not given, so an
/// upgrade can keep the spec's (#220). Its help still names the defaults a
/// new workload gets; this keeps those numbers true.
#[test]
fn run_names_the_defaults_it_no_longer_fills_in() {
    let mut cli = <Cli as clap::CommandFactory>::command();
    let run = cli.find_subcommand_mut("run").expect("run");
    let help = run.render_long_help().to_string();
    let limits = felixd_runtime::Limits::default();
    for default in [
        felixd_core::spec::DEFAULT_SNAPSHOT_EVERY,
        limits.fuel_per_call,
        limits.max_memory_bytes,
        limits.snapshot_fuel,
    ] {
        assert!(
            help.contains(&format!("Default {default}")),
            "help does not name the default {default}"
        );
    }
}

#[test]
fn a_spread_needs_a_group() {
    let parse = |extra: &[&str]| {
        let mut args = vec![
            "felixd",
            "run",
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=http://127.0.0.1",
            "--id=a",
            "--input=in",
        ];
        args.extend(extra);
        args.push("m.wasm");
        Cli::try_parse_from(args)
    };
    assert!(parse(&["--group=g=a,b", "--spread-by=zone"]).is_ok());
    assert!(parse(&["--group=g=a,b"]).is_ok());
    assert!(parse(&["--spread-by=zone"]).is_err());
}

#[test]
fn ps_takes_json_flag() {
    let parse = |extra: &[&str]| {
        let mut args = vec![
            "felixd",
            "ps",
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=http://127.0.0.1",
        ];
        args.extend(extra);
        Cli::try_parse_from(args).map(|cli| match cli.command {
            Command::Ps { json, .. } => json,
            _ => unreachable!(),
        })
    };
    assert!(!parse(&[]).unwrap());
    assert!(parse(&["--json"]).unwrap());
}

#[test]
fn rm_and_remove_parse_workload_id_and_options() {
    let parse = |cmd: &[&str]| {
        let mut args = vec!["felixd"];
        args.extend(cmd);
        args.extend([
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=http://127.0.0.1",
        ]);
        Cli::try_parse_from(args)
    };
    match parse(&["rm", "counter"]).unwrap().command {
        Command::Rm {
            id,
            admission_namespace,
            wait_secs,
            ..
        } => {
            assert_eq!(id, "counter");
            assert_eq!(admission_namespace, None);
            assert_eq!(wait_secs, 60);
        }
        _ => panic!("expected rm"),
    }
    match parse(&[
        "remove",
        "counter",
        "--admission-namespace=system",
        "--wait-secs=10",
    ])
    .unwrap()
    .command
    {
        Command::Rm {
            id,
            admission_namespace,
            wait_secs,
            ..
        } => {
            assert_eq!(id, "counter");
            assert_eq!(admission_namespace.as_deref(), Some("system"));
            assert_eq!(wait_secs, 10);
        }
        _ => panic!("expected rm"),
    }
    assert!(parse(&["rm"]).is_err());
}

fn wasm_with_layout(layout_json: &[u8]) -> Vec<u8> {
    const NAME: &[u8] = b"felixd.snapshot";
    let mut out = b"\0asm\x01\0\0\0".to_vec();
    let payload_len = 1 + NAME.len() + layout_json.len();
    assert!(payload_len < 128);
    out.push(0); // custom section id
    out.push(payload_len as u8);
    out.push(NAME.len() as u8);
    out.extend_from_slice(NAME);
    out.extend_from_slice(layout_json);
    out
}

#[test]
fn sdk_upgrade_at_requires_shadow_unless_overridden() {
    let sdk = wasm_with_layout(br#"{"format":"felixd-sdk.1"}"#);
    let plain = wasm_with_layout(br#"{"format":"counter.1"}"#);

    // SDK module with --upgrade-at N and no shadow is refused.
    let err = super::check_sdk_upgrade_shadow("wl", &sdk, Some(10), None, false, None, None, false)
        .unwrap_err();
    assert!(err.to_string().contains("--without-shadow"), "{err}");

    // Allowed with --shadow, --shadow-live, --without-shadow, --from-start, or --rollback-at.
    assert!(
        super::check_sdk_upgrade_shadow("wl", &sdk, Some(10), None, false, Some(5), None, false)
            .is_ok()
    );
    assert!(
        super::check_sdk_upgrade_shadow("wl", &sdk, Some(10), None, false, None, Some(5), false)
            .is_ok()
    );
    assert!(
        super::check_sdk_upgrade_shadow("wl", &sdk, Some(10), None, false, None, None, true)
            .is_ok()
    );
    assert!(
        super::check_sdk_upgrade_shadow("wl", &sdk, Some(10), None, true, None, None, false)
            .is_ok()
    );
    assert!(
        super::check_sdk_upgrade_shadow("wl", &sdk, Some(10), Some(10), false, None, None, false)
            .is_ok()
    );
    // Initial submission (no --upgrade-at) and non-SDK modules are unaffected.
    assert!(
        super::check_sdk_upgrade_shadow("wl", &sdk, None, None, false, None, None, false).is_ok()
    );
    assert!(
        super::check_sdk_upgrade_shadow("wl", &plain, Some(10), None, false, None, None, false)
            .is_ok()
    );

    // CLI flag validation: --without-shadow requires upgrade and conflicts with shadow flags.
    let parse = |extra: &[&str]| {
        let mut args = vec![
            "felixd",
            "run",
            "--brokers=127.0.0.1:5000",
            "--tenant=t",
            "--token-file=t.jwt",
            "--controlplane-url=http://127.0.0.1",
            "--id=wl",
            "--input=in",
        ];
        args.extend(extra);
        args.push("mod.wasm");
        Cli::try_parse_from(args)
    };
    assert!(parse(&["--upgrade-at=10", "--without-shadow"]).is_ok());
    assert!(parse(&["--without-shadow"]).is_err());
    assert!(parse(&["--upgrade-at=10", "--shadow=5", "--without-shadow"]).is_err());
    assert!(parse(&["--upgrade-at=10", "--shadow-live=5", "--without-shadow"]).is_err());
}
