use super::*;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn a_node_matches_when_it_has_every_wanted_label() {
    let node = labels(&[("zone", "a"), ("arch", "x86_64")]);
    assert!(matches(&node, &Labels::new()));
    assert!(matches(&node, &labels(&[("zone", "a")])));
    assert!(matches(
        &node,
        &labels(&[("zone", "a"), ("arch", "x86_64")])
    ));
    assert!(!matches(&node, &labels(&[("zone", "b")])));
    assert!(!matches(&node, &labels(&[("zone", "a"), ("disk", "ssd")])));
}

#[test]
fn a_node_sets_its_instruction_set_itself() {
    let node = of_node(&labels(&[("zone", "a")]));
    assert_eq!(node[ARCH], std::env::consts::ARCH);
    assert_eq!(node["zone"], "a");
    assert_eq!(
        validate_given(&labels(&[("arch", "riscv64")])),
        Err(InvalidLabel::Reserved)
    );
    assert_eq!(validate_given(&labels(&[("zone", "a")])), Ok(()));
}

#[test]
fn labels_are_parsed_and_checked() {
    assert_eq!(
        parse("zone=us-east-1a"),
        Ok(("zone".into(), "us-east-1a".into()))
    );
    assert_eq!(
        parse("example.com/rack=R_12"),
        Ok(("example.com/rack".into(), "R_12".into()))
    );
    assert_eq!(parse("zone"), Err(InvalidLabel::Form("zone".into())));
    assert_eq!(parse("Zone=a"), Err(InvalidLabel::Key("Zone".into())));
    assert_eq!(parse("-zone=a"), Err(InvalidLabel::Key("-zone".into())));
    assert_eq!(parse("=a"), Err(InvalidLabel::Key(String::new())));
    assert_eq!(
        parse("zone="),
        Err(InvalidLabel::Value("zone".into(), String::new()))
    );
    assert_eq!(
        parse("zone=a b"),
        Err(InvalidLabel::Value("zone".into(), "a b".into()))
    );
    let long = "a".repeat(MAX_LABEL_LEN + 1);
    assert!(parse(&format!("{long}=a")).is_err());
    assert!(parse(&format!("a={long}")).is_err());
}

#[test]
fn a_set_holds_at_most_its_share() {
    let many: Labels = (0..MAX_LABELS)
        .map(|i| (format!("k{i}"), "v".into()))
        .collect();
    assert_eq!(validate_all(&many), Ok(()));
    // The node's own arch would make one too many.
    assert_eq!(
        validate_given(&many),
        Err(InvalidLabel::Count(MAX_LABELS + 1))
    );
}
