use super::*;

fn limiter(max_memory_bytes: usize) -> HostLimits {
    HostLimits::new(
        wasmtime::StoreLimitsBuilder::new()
            .memory_size(max_memory_bytes)
            .build(),
    )
}

#[test]
fn growth_the_caps_allow_and_the_host_cannot_give_stops_the_call() {
    let mut l = limiter(1 << 20);
    assert!(l.memory_growing(64 << 10, 128 << 10, None).unwrap());
    let error = l
        .memory_grow_failed(wasmtime::format_err!("mmap failed: out of memory"))
        .unwrap_err();
    let host = error
        .downcast_ref::<HostResource>()
        .expect("a host failure");
    assert_eq!(host.bytes, 128 << 10);
    assert!(host.cause.contains("out of memory"), "{}", host.cause);
}

#[test]
fn growth_the_caps_or_the_module_refuse_is_answered_minus_one() {
    let mut l = limiter(1 << 20);
    // Past the cap.
    assert!(!l.memory_growing(64 << 10, 2 << 20, None).unwrap());
    // Past the module's maximum.
    assert!(
        !l.memory_growing(64 << 10, 512 << 10, Some(256 << 10))
            .unwrap()
    );
    // Past what the memory type holds, which wasmtime reports without
    // asking the caps first.
    assert!(
        l.memory_grow_failed(wasmtime::format_err!(
            "memory growth exceeds memory type's limits"
        ))
        .is_ok()
    );
}

#[test]
fn a_failure_counts_only_for_the_growth_the_caps_just_allowed() {
    let mut l = limiter(1 << 20);
    assert!(l.memory_growing(64 << 10, 128 << 10, None).unwrap());
    assert!(l.memory_grow_failed(wasmtime::format_err!("mmap")).is_err());
    // Taken: a later report with no growth allowed before it is -1.
    assert!(l.memory_grow_failed(wasmtime::format_err!("type")).is_ok());
}
