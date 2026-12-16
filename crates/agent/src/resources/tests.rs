use super::*;

#[test]
fn mem_total_is_read_in_bytes() {
    let meminfo = "MemTotal:       16314748 kB\nMemFree:         1234 kB\n";
    assert_eq!(mem_total(meminfo), Some(16_314_748 * 1024));
    assert_eq!(mem_total("MemFree: 1 kB\n"), None);
    assert_eq!(mem_total("MemTotal: lots kB\n"), None);
    assert_eq!(mem_total("MemTotal: 5 MB\n"), None);
}

#[test]
fn a_cgroup_without_a_limit_has_none() {
    assert_eq!(cgroup_limit("max\n"), None);
    assert_eq!(cgroup_limit("9223372036854771712\n"), None);
    assert_eq!(cgroup_limit("0"), None);
    assert_eq!(cgroup_limit("garbage"), None);
    assert_eq!(cgroup_limit("536870912\n"), Some(536_870_912));
}

#[test]
fn memory_is_the_lower_of_the_machine_and_its_limit() {
    assert_eq!(memory(Some(16 << 30), Some(2 << 30)), Some(2 << 30));
    assert_eq!(memory(Some(1 << 30), Some(2 << 30)), Some(1 << 30));
    assert_eq!(memory(None, Some(2 << 30)), Some(2 << 30));
    assert_eq!(memory(Some(1 << 30), None), Some(1 << 30));
    assert_eq!(memory(None, None), None);
}

#[test]
fn this_machine_has_at_least_one_core() {
    assert!(discover().cores.is_some_and(|c| c >= 1));
}
