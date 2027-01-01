use super::*;

fn component(wat: &str) -> Vec<u8> {
    wat::parse_str(wat).unwrap()
}

fn load_err(wat: &str) -> LoadError {
    match Runtime::new()
        .unwrap()
        .load(&component(wat), Limits::default())
    {
        Ok(_) => panic!("expected the load to fail"),
        Err(e) => e,
    }
}

#[test]
fn a_clock_import_is_rejected() {
    let err = load_err(
        r#"(component
            (import "wasi:clocks/monotonic-clock@0.2.0" (instance
                (export "now" (func (result u64))))))"#,
    );
    assert!(
        matches!(&err, LoadError::Imports(names) if names == &["wasi:clocks/monotonic-clock@0.2.0"]),
        "{err}"
    );
}

#[test]
fn a_randomness_import_is_rejected() {
    let err = load_err(
        r#"(component
            (import "wasi:random/random@0.2.0" (instance
                (export "get-random-u64" (func (result u64))))))"#,
    );
    assert!(matches!(err, LoadError::Imports(_)), "{err}");
}

#[test]
fn bytes_that_are_not_a_component_are_rejected() {
    let runtime = Runtime::new().unwrap();
    assert!(matches!(
        runtime.load(b"not wasm", Limits::default()),
        Err(LoadError::Invalid(_))
    ));
}

#[test]
fn a_component_without_the_workload_exports_is_rejected() {
    let err = load_err("(component)");
    assert!(matches!(err, LoadError::NotAWorkload(_)), "{err}");
    // Neither is a 0.5 one that takes no settings.
    let err = load_err(
        r#"(component
            (instance $step)
            (instance $state)
            (export "felixd:workload/step@0.5.0" (instance $step))
            (export "felixd:workload/state@0.5.0" (instance $state)))"#,
    );
    assert!(matches!(err, LoadError::NotAWorkload(_)), "{err}");
}

#[test]
fn a_module_over_the_code_bounds_is_refused_before_it_is_compiled() {
    let depth = felixd_core::module::MAX_NESTING as usize + 1;
    let body = format!("(func {}{})", "(block ".repeat(depth), ")".repeat(depth));
    let err = load_err(&format!("(component (core module {body}))"));
    assert!(
        matches!(
            &err,
            LoadError::TooMuchCode(felixd_core::module::CodeError::Nesting(0))
        ),
        "{err}"
    );
}

#[test]
fn a_contract_01_component_is_refused_by_name() {
    let runtime = Runtime::new().unwrap();
    let err = runtime
        .compile(&felixd_testkit::contract_01_component())
        .err()
        .expect("a 0.1 component is refused");
    assert!(matches!(err, LoadError::Contract01), "{err}");
    assert_eq!(
        err.to_string(),
        "the component is built against felixd:workload@0.1.0, rebuild it against 0.6"
    );
}

#[test]
fn a_component_of_a_newer_contract_is_refused_as_unknown() {
    let err = load_err(
        r#"(component
            (instance $step)
            (instance $state)
            (export "felixd:workload/step@0.9.0" (instance $step))
            (export "felixd:workload/state@0.9.0" (instance $state)))"#,
    );
    assert!(
        matches!(&err, LoadError::UnknownContract(found)
            if found == &["felixd:workload/step@0.9.0", "felixd:workload/state@0.9.0"]),
        "{err}"
    );
    // A known version missing half its interfaces is not a workload.
    let err = load_err(
        r#"(component
            (instance $step)
            (export "felixd:workload/step@0.3.0" (instance $step)))"#,
    );
    assert!(matches!(err, LoadError::NotAWorkload(_)), "{err}");
}

#[test]
fn nan_results_are_canonical() {
    let runtime = Runtime::new().unwrap();
    let module = wasmtime::Module::new(
        &runtime.engine,
        component(
            r#"(module (func (export "nan") (result i32)
            f32.const nan:0x400001
            f32.const 0
            f32.add
            i32.reinterpret_f32))"#,
        ),
    )
    .unwrap();
    let mut store = Store::new(&runtime.engine, ());
    store.set_fuel(1_000).unwrap();
    let instance = wasmtime::Instance::new(&mut store, &module, &[]).unwrap();
    let nan = instance
        .get_typed_func::<(), i32>(&mut store, "nan")
        .unwrap()
        .call(&mut store, ())
        .unwrap();
    assert_eq!(nan as u32, 0x7fc0_0000);
}

fn core_module(runtime: &Runtime, wat: &str) -> wasmtime::Module {
    wasmtime::Module::new(&runtime.engine, component(wat)).unwrap()
}

#[test]
fn a_table_past_the_element_bound_is_refused() {
    let runtime = Runtime::new().unwrap();
    let big = core_module(
        &runtime,
        &format!("(module (table {} funcref))", MAX_TABLE_ELEMENTS + 1),
    );
    let mut store = runtime.store(Limits::default());
    assert!(wasmtime::Instance::new(&mut store, &big, &[]).is_err());
    let fits = core_module(
        &runtime,
        &format!("(module (table {} funcref))", MAX_TABLE_ELEMENTS),
    );
    let mut store = runtime.store(Limits::default());
    assert!(wasmtime::Instance::new(&mut store, &fits, &[]).is_ok());
}

#[test]
fn instances_tables_and_memories_are_bounded() {
    let runtime = Runtime::new().unwrap();
    let module = core_module(&runtime, "(module (table 1 funcref) (memory 1))");
    let mut store = runtime.store(Limits::default());
    let mut made = 0;
    while wasmtime::Instance::new(&mut store, &module, &[]).is_ok() {
        made += 1;
        assert!(made <= MAX_INSTANCES, "no bound on instances");
    }
    assert_eq!(made, MAX_INSTANCES.min(MAX_TABLES).min(MAX_MEMORIES));
}

/// The versions a divergence record names are the ones the build has.
#[test]
fn the_abi_versions_match_what_the_build_pins() {
    for version in [Version::V02, Version::V03] {
        let (step, state) = version.interfaces();
        assert!(step.ends_with(&format!("@{}", version.number())));
        assert!(state.ends_with(&format!("@{}", version.number())));
    }
    let manifest = include_str!("../../../../Cargo.toml");
    assert!(
        manifest.contains(&format!("wasmtime = {{ version = \"={WASMTIME_VERSION}\"")),
        "the workspace manifest pins another wasmtime"
    );
}

#[test]
fn the_abi_names_the_revision_wasmtime_and_the_instruction_set() {
    let abi = abi();
    assert_eq!(
        abi,
        format!(
            "felixd-{DETERMINISM_REVISION}/wasmtime-{WASMTIME_VERSION}/{}",
            std::env::consts::ARCH
        )
    );
    // A spec takes it as it is.
    felixd_core::spec::validate_abi(&abi).expect("a spec takes this build's ABI");
}

/// A component holding one core module with `body` as its fields.
fn with_core(body: &str) -> String {
    format!("(component (core module {body}))")
}

#[test]
fn modules_using_the_proposals_a_workload_may_use_compile() {
    // Each compiles and is then refused only for lacking the workload's
    // exports, so the proposal itself was accepted.
    for body in [
        // Fixed-width SIMD.
        "(func (result v128) (v128.const i64x2 1 2))",
        // Bulk memory.
        "(memory 1) (func (memory.fill (i32.const 0) (i32.const 0) (i32.const 1)))",
        // Reference types: a second table and an indirect call through it.
        "(table 1 funcref) (table $t 1 funcref) (type $f (func)) \
         (func (call_indirect $t (type $f) (i32.const 0)))",
        // Multi-value, sign extension, saturating float-to-int.
        "(func (result i32 i32) (i32.extend8_s (i32.const 1)) \
         (i32.trunc_sat_f32_s (f32.const 1)))",
    ] {
        let err = load_err(&with_core(body));
        assert!(matches!(err, LoadError::NotAWorkload(_)), "{body}: {err}");
    }
}

#[test]
fn modules_using_any_other_proposal_are_refused_when_compiled() {
    for (proposal, body) in [
        ("tail calls", "(func (return_call 0))"),
        (
            "extended constants",
            "(global i32 (i32.add (i32.const 1) (i32.const 2)))",
        ),
        ("multiple memories", "(memory 1) (memory 1)"),
        ("64-bit memory", "(memory i64 1)"),
        (
            "relaxed SIMD",
            "(func (param v128) (result v128) (i8x16.relaxed_swizzle (local.get 0) (local.get 0)))",
        ),
        ("threads", "(memory 1 1 shared)"),
        (
            "typed function references",
            "(type $f (func)) (func (param (ref $f)))",
        ),
        (
            "wide arithmetic",
            "(func (param i64 i64 i64 i64) (result i64 i64) \
            (i64.add128 (local.get 0) (local.get 1) (local.get 2) (local.get 3)))",
        ),
        ("exceptions", "(tag) (func (throw 0))"),
    ] {
        let err = load_err(&with_core(body));
        assert!(matches!(err, LoadError::Invalid(_)), "{proposal}: {err}");
    }
}

#[test]
fn a_module_over_max_module_bytes_is_refused_before_compilation() {
    let runtime = Runtime::new().unwrap();
    let oversized = vec![0u8; MAX_MODULE_BYTES as usize + 1];
    let err = runtime
        .compile(&oversized)
        .err()
        .expect("oversized module should be refused");
    assert!(
        matches!(&err, LoadError::Invalid(msg) if msg.contains("more than")),
        "{err}"
    );
}

#[test]
fn wasm_features_are_set_explicitly_and_minimally() {
    let expected = WasmFeatures::FLOATS
        | WasmFeatures::MUTABLE_GLOBAL
        | WasmFeatures::SIGN_EXTENSION
        | WasmFeatures::SATURATING_FLOAT_TO_INT
        | WasmFeatures::MULTI_VALUE
        | WasmFeatures::BULK_MEMORY
        | WasmFeatures::REFERENCE_TYPES
        | WasmFeatures::SIMD
        | WasmFeatures::COMPONENT_MODEL;
    assert_eq!(WASM_FEATURES, expected);
    assert!(!WASM_FEATURES.contains(WasmFeatures::RELAXED_SIMD));
    assert!(!WASM_FEATURES.contains(WasmFeatures::THREADS));
    assert!(!WASM_FEATURES.contains(WasmFeatures::TAIL_CALL));
    assert!(!WASM_FEATURES.contains(WasmFeatures::MEMORY64));
    assert!(!WASM_FEATURES.contains(WasmFeatures::MULTI_MEMORY));
    assert!(!WASM_FEATURES.contains(WasmFeatures::EXCEPTIONS));
    assert!(!WASM_FEATURES.contains(WasmFeatures::GC));
}

#[test]
fn a_compile_past_its_timeout_returns_compile_timeout_without_hanging() {
    let started = std::time::Instant::now();
    let err = Runtime::compile_bounded_with::<()>(Duration::from_millis(50), || {
        thread::sleep(Duration::from_secs(2));
        Ok(())
    })
    .unwrap_err();
    assert_eq!(err, LoadError::CompileTimeout(50));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "compile timeout took {:?}, expected prompt refusal",
        started.elapsed()
    );
}

#[test]
fn runtime_with_zero_compile_timeout_refuses_real_module_with_compile_timeout() {
    let runtime = Runtime::new().unwrap().with_compile_timeout(Duration::ZERO);
    assert_eq!(runtime.compile_timeout(), Duration::ZERO);
    let wasm = felixd_testkit::workload("counter");
    let err = runtime
        .compile(&wasm)
        .err()
        .expect("zero compile timeout should refuse compilation");
    assert_eq!(err, LoadError::CompileTimeout(0));
}
