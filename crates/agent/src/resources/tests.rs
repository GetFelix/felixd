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

#[test]
fn parse_node_list_handles_single_ranges_lists_and_rejects_malformed() {
    assert_eq!(parse_node_list("0\n"), Some(1));
    assert_eq!(parse_node_list("0-1\n"), Some(2));
    assert_eq!(parse_node_list("0-1,4-5\n"), Some(4));
    assert_eq!(parse_node_list("0,2,2-3"), Some(3));
    assert_eq!(parse_node_list(""), None);
    assert_eq!(parse_node_list("   \n"), None);
    assert_eq!(parse_node_list("3-1"), None);
    assert_eq!(parse_node_list("0,,1"), None);
    assert_eq!(parse_node_list("abc"), None);
}

#[test]
fn discover_numa_nodes_reads_online_file_or_falls_back_to_node_dirs() {
    let root = std::env::temp_dir().join(format!(
        "felixd-numa-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(discover_numa_nodes(&root), None);

    // Fallback: directory scan when `online` is absent.
    std::fs::create_dir_all(root.join("node0")).unwrap();
    std::fs::create_dir_all(root.join("node2")).unwrap();
    std::fs::create_dir_all(root.join("notanode")).unwrap();
    assert_eq!(discover_numa_nodes(&root), Some(2));

    // When `online` is present, it takes precedence.
    std::fs::write(root.join("online"), "0-3\n").unwrap();
    assert_eq!(discover_numa_nodes(&root), Some(4));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn discover_accelerators_classifies_aggregates_and_filters_pci_sysfs_tree() {
    let root = std::env::temp_dir().join(format!(
        "felixd-pci-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    assert!(discover_accelerators(&root).is_empty());

    let add = |slot: &str, class: &str, vendor: &str, device: &str| {
        let dir = root.join(slot);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("class"), format!("{class}\n")).unwrap();
        std::fs::write(dir.join("vendor"), format!("{vendor}\n")).unwrap();
        std::fs::write(dir.join("device"), format!("{device}\n")).unwrap();
    };

    // Two identical NVIDIA H100 3D controllers -> aggregated to count 2.
    add("0000:10:00.0", "0x030200", "0x10DE", "0x2330");
    add("0000:11:00.0", "0x030200", "0x10de", "0x2330");
    // Discrete AMD VGA GPU.
    add("0000:20:00.0", "0x030000", "0x1002", "0x744c");
    // Processing accelerator (TPU/NPU/DPU).
    add("0000:30:00.0", "0x120000", "0x1ae0", "0x0027");
    // Co-processor (QAT / crypto offload).
    add("0000:40:00.0", "0x0b4000", "0x8086", "0x4940");
    // Ignored: virtual QEMU VGA, ASPEED BMC VGA, standard Ethernet NIC, NVMe.
    add("0000:00:02.0", "0x030000", "0x1234", "0x1111");
    add("0000:01:00.0", "0x030000", "0x1a03", "0x2000");
    add("0000:02:00.0", "0x020000", "0x15b3", "0x1017");
    add("0000:03:00.0", "0x010802", "0x144d", "0xa808");

    let got = discover_accelerators(&root);
    assert_eq!(
        got,
        vec![
            Accelerator {
                kind: "accelerator".into(),
                vendor: Some("1ae0".into()),
                device: Some("0027".into()),
                count: 1,
            },
            Accelerator {
                kind: "coprocessor".into(),
                vendor: Some("8086".into()),
                device: Some("4940".into()),
                count: 1,
            },
            Accelerator {
                kind: "gpu".into(),
                vendor: Some("1002".into()),
                device: Some("744c".into()),
                count: 1,
            },
            Accelerator {
                kind: "gpu".into(),
                vendor: Some("10de".into()),
                device: Some("2330".into()),
                count: 2,
            },
        ]
    );

    let _ = std::fs::remove_dir_all(&root);
}
