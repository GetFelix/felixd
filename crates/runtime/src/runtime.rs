use std::panic::AssertUnwindSafe;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use felixd_core::guest_names::Given;
use felixd_core::module::{CodeError, MAX_MODULE_BYTES, check_code};
use felixd_core::workload::LoadError;
use wasmtime::component::{Component, Linker};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder, WasmFeatures};

use crate::Limits;
use crate::bindings::{Guest, Version};
use crate::limiter::HostLimits;
use crate::workload::Workload;

/// The Wasm stack a call may use. It is fixed here, not left to wasmtime's
/// default, because where a deep recursion overflows decides which step traps.
pub(crate) const MAX_WASM_STACK: usize = 512 << 10;
/// Bounds on what a workload may create besides memory. Like the stack, they
/// decide where a workload fails, so they are fixed per felixd build.
pub(crate) const MAX_TABLE_ELEMENTS: usize = 100_000;
pub(crate) const MAX_INSTANCES: usize = 16;
pub(crate) const MAX_TABLES: usize = 16;
pub(crate) const MAX_MEMORIES: usize = 4;

/// Default wall-clock ceiling for compiling a single untrusted guest module
/// (#381). Applies both in-process (`--workers off`) via [`Runtime::compile`]
/// and in worker processes (`--workers on`) via [`crate::worker::COMPILE_DEADLINE`].
///
/// Hard per-compile memory caps live at the worker cgroup v2 boundary
/// (`--workers on`, #379 Step 6); in-process compilation (`--workers off`)
/// combines this wall-clock bound with pre-compile [`MAX_MODULE_BYTES`] and
/// [`check_code`] bounds. Debug builds use a wider ceiling because unoptimized
/// Cranelift compiles large components (such as the scheduler) much more slowly
/// under multi-node test contention.
#[cfg(not(debug_assertions))]
pub const DEFAULT_COMPILE_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(debug_assertions)]
pub const DEFAULT_COMPILE_TIMEOUT: Duration = Duration::from_secs(120);

/// The Wasm proposals a workload may use, and the only ones the engine
/// compiles: WebAssembly 2.0 (mutable globals, sign extension, saturating
/// float-to-int, multi-value, bulk memory, reference types, fixed-width
/// SIMD) and the component model. That is what a Rust toolchain emits for
/// `wasm32-unknown-unknown`, with room for SIMD a workload opts into. Every
/// other proposal is off, whatever wasmtime's default, so a module cannot
/// reach compiler code no workload needs: tail calls, extended constants,
/// typed function references, multiple memories, 64-bit memory, wide
/// arithmetic, relaxed SIMD, threads, exceptions, GC and the component
/// model's async and other additions. A module that uses one is refused
/// when it is compiled, as [`LoadError::Invalid`].
///
/// GC types are left out as they are in a wasmtime built without GC; a
/// funcref table still validates without them. Turning a proposal on or off
/// changes which modules load, not what a loaded module outputs, so it does
/// not raise [`DETERMINISM_REVISION`].
pub const WASM_FEATURES: WasmFeatures = WasmFeatures::FLOATS
    .union(WasmFeatures::MUTABLE_GLOBAL)
    .union(WasmFeatures::SIGN_EXTENSION)
    .union(WasmFeatures::SATURATING_FLOAT_TO_INT)
    .union(WasmFeatures::MULTI_VALUE)
    .union(WasmFeatures::BULK_MEMORY)
    .union(WasmFeatures::REFERENCE_TYPES)
    .union(WasmFeatures::SIMD)
    .union(WasmFeatures::COMPONENT_MODEL);

/// Compiles and instantiates workloads. Cloning it shares the engine.
#[derive(Clone)]
pub struct Runtime {
    pub(crate) engine: Engine,
    compile_timeout: Duration,
}

/// A compiled component, ready to instantiate any number of times. Cloning
/// it is cheap.
#[derive(Clone)]
pub struct Compiled(Component, Version);

impl Compiled {
    /// The workload contract version the component implements.
    pub fn contract(&self) -> &'static str {
        self.1.number()
    }
}

/// The wasmtime version this build links, pinned in the workspace manifest.
/// A float or trap that differs across versions would differ on a replay,
/// so a divergence record names it.
pub const WASMTIME_VERSION: &str = "50.0.5";

/// The revision of everything else in this crate that decides what a step
/// produces: the engine settings in [`Runtime::new`], how fuel and memory
/// are limited, how a trap is classed and what the host gives the guest.
/// Raise it in the change that alters any of them, so a workload pinned to
/// the old [`abi`] is never run by a build that would produce other
/// outputs (#62). A release that changes none of them keeps it, so a pin
/// outlives the upgrade.
pub const DETERMINISM_REVISION: u32 = 1;

/// The determinism ABI this build implements: [`DETERMINISM_REVISION`],
/// the wasmtime version and the instruction set, which still decides how
/// deep the stack goes before it overflows. Two builds with the same ABI run
/// any workload to the same outputs. A spec can pin a workload to one, and
/// only a node whose build implements it claims the workload.
pub fn abi() -> String {
    format!(
        "felixd-{DETERMINISM_REVISION}/wasmtime-{WASMTIME_VERSION}/{}",
        std::env::consts::ARCH
    )
}

/// Every contract version this build runs, the newest first.
const VERSIONS: [Version; 7] = [
    Version::V08,
    Version::V07,
    Version::V06,
    Version::V05,
    Version::V04,
    Version::V03,
    Version::V02,
];

/// The top-level functions a 0.1 workload exports.
const CONTRACT_01: [&str; 4] = ["step", "snapshot", "restore", "inspect"];

impl Runtime {
    pub fn new() -> wasmtime::Result<Runtime> {
        let mut config = Config::new();
        // NaN bit patterns are the one source of float nondeterminism in Wasm.
        config.cranelift_nan_canonicalization(true);
        config.consume_fuel(true);
        // Every proposal off, then the ones a workload may use on, so a new
        // wasmtime default never widens what is compiled.
        config.wasm_features(WasmFeatures::all(), false);
        config.wasm_features(WASM_FEATURES, true);
        config.max_wasm_stack(MAX_WASM_STACK);
        Ok(Runtime {
            engine: Engine::new(&config)?,
            compile_timeout: DEFAULT_COMPILE_TIMEOUT,
        })
    }

    /// Returns a handle sharing the same engine with an explicit wall-clock
    /// compile timeout for [`Runtime::compile`] and [`Runtime::load`] (#381).
    pub fn with_compile_timeout(mut self, timeout: Duration) -> Self {
        self.compile_timeout = timeout;
        self
    }

    /// The wall-clock ceiling [`Runtime::compile`] enforces.
    pub fn compile_timeout(&self) -> Duration {
        self.compile_timeout
    }

    /// Loads `bytes` as a component and instantiates it under `limits`, with
    /// no settings and no names. The state is the workload's initial state; call
    /// [`Workload::restore`] to resume.
    pub fn load(&self, bytes: &[u8], limits: Limits) -> Result<Workload, LoadError> {
        self.load_with(bytes, limits, &Given::default())
    }

    /// As [`Runtime::load`], with settings and names.
    pub fn load_with(
        &self,
        bytes: &[u8],
        limits: Limits,
        given: &Given,
    ) -> Result<Workload, LoadError> {
        self.instantiate(&self.compile(bytes)?, limits, given)
    }

    /// Compiles `bytes` as a component and checks it imports nothing and
    /// exports the interfaces of a contract from 0.2 to 0.8. This is the slow
    /// part of [`Runtime::load`]. A module over [`MAX_MODULE_BYTES`] or the
    /// code bounds of [`check_code`] is refused before the compiler sees it,
    /// and compilation is bounded by [`Self::compile_timeout`] (#381).
    pub fn compile(&self, bytes: &[u8]) -> Result<Compiled, LoadError> {
        self.compile_with_timeout(bytes, self.compile_timeout)
    }

    /// As [`Runtime::compile`], enforcing `timeout` as the wall-clock ceiling
    /// for Cranelift compilation (#381).
    pub fn compile_with_timeout(
        &self,
        bytes: &[u8],
        timeout: Duration,
    ) -> Result<Compiled, LoadError> {
        Self::check_precompile(bytes)?;
        let engine = self.engine.clone();
        let owned = bytes.to_vec();
        let component = Self::compile_bounded_with(timeout, move || {
            Component::new(&engine, &owned).map_err(|e| LoadError::Invalid(e.to_string()))
        })?;
        self.validate_component(component)
    }

    /// Compiles `bytes` directly on the caller's thread without spawning an
    /// extra watchdog thread. Used by the worker process, whose own
    /// `compile_bounded` already enforces [`crate::worker::COMPILE_DEADLINE`].
    pub(crate) fn compile_unbounded(&self, bytes: &[u8]) -> Result<Compiled, LoadError> {
        Self::check_precompile(bytes)?;
        let component =
            Component::new(&self.engine, bytes).map_err(|e| LoadError::Invalid(e.to_string()))?;
        self.validate_component(component)
    }

    fn check_precompile(bytes: &[u8]) -> Result<(), LoadError> {
        if bytes.len() as u64 > MAX_MODULE_BYTES {
            return Err(LoadError::Invalid(format!(
                "the module is {} bytes, more than {MAX_MODULE_BYTES}",
                bytes.len()
            )));
        }
        check_code(bytes).map_err(|e| match e {
            CodeError::Module(e) => LoadError::Invalid(e),
            e => LoadError::TooMuchCode(e),
        })?;
        Ok(())
    }

    fn compile_bounded_with<T: Send + 'static>(
        timeout: Duration,
        compile: impl FnOnce() -> Result<T, LoadError> + Send + 'static,
    ) -> Result<T, LoadError> {
        let (tx, rx) = mpsc::sync_channel(1);
        thread::Builder::new()
            .name("felixd-compile".to_owned())
            .stack_size(crate::worker::THREAD_STACK)
            .spawn(move || {
                let result = std::panic::catch_unwind(AssertUnwindSafe(compile));
                let _ = tx.send(result);
            })
            .map_err(|e| LoadError::Invalid(format!("starting compile thread: {e}")))?;
        match rx.recv_timeout(timeout) {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(LoadError::Invalid("module compilation panicked".to_owned())),
            Err(mpsc::RecvTimeoutError::Timeout) => Err(LoadError::CompileTimeout(
                u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            )),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(LoadError::Invalid(
                "module compilation ended unexpectedly".to_owned(),
            )),
        }
    }

    fn validate_component(&self, component: Component) -> Result<Compiled, LoadError> {
        let imports: Vec<String> = component
            .component_type()
            .imports(&self.engine)
            .map(|(name, _)| name.to_string())
            .collect();
        if !imports.is_empty() {
            return Err(LoadError::Imports(named(imports)));
        }
        let exports: Vec<String> = component
            .component_type()
            .exports(&self.engine)
            .map(|(name, _)| name.to_string())
            .collect();
        let has = |name: &str| exports.iter().any(|e| e == name);
        let version = VERSIONS.into_iter().find(|version| {
            let (step, state) = version.interfaces();
            has(step) && has(state) && version.settings().is_none_or(has)
        });
        // Interfaces of this package at a version this build does not know.
        let known = |name: &str| {
            VERSIONS.iter().any(|version| {
                let (step, state) = version.interfaces();
                name == step || name == state || version.settings() == Some(name)
            })
        };
        let newer: Vec<String> = exports
            .iter()
            .filter(|e| e.starts_with("felixd:workload/"))
            .filter(|e| !known(e))
            .cloned()
            .collect();
        if let Some(version) = version {
            Ok(Compiled(component, version))
        } else if !newer.is_empty() {
            Err(LoadError::UnknownContract(named(newer)))
        } else if CONTRACT_01.iter().all(|name| has(name)) {
            Err(LoadError::Contract01)
        } else {
            Err(LoadError::NotAWorkload(named(exports)))
        }
    }

    /// Instantiates a compiled component under `limits`, in its initial
    /// state, and gives it its settings and names, which last as long as the
    /// instance. Ones it refuses are [`LoadError::Settings`], the same on
    /// every node; ones for a contract without them are
    /// [`LoadError::TakesNoSettings`] and [`LoadError::TakesNoNames`], and
    /// none for a contract that goes by names is [`LoadError::NeedsNames`].
    /// A guest that traps on them loads failed ([`Workload::failure`]).
    pub fn instantiate(
        &self,
        compiled: &Compiled,
        limits: Limits,
        given: &Given,
    ) -> Result<Workload, LoadError> {
        let Compiled(component, version) = compiled;
        let contract = || version.number().to_owned();
        if !given.settings.is_empty() && version.settings().is_none() {
            return Err(LoadError::TakesNoSettings(contract()));
        }
        match (version.by_name(), given.names.is_empty()) {
            (false, false) => return Err(LoadError::TakesNoNames(contract())),
            (true, true) => return Err(LoadError::NeedsNames(contract())),
            _ => {}
        }
        let mut store = self.store(limits);
        store
            .set_fuel(limits.fuel_per_call)
            .map_err(|e| LoadError::Instantiate(e.to_string()))?;
        let guest = Guest::instantiate(*version, &mut store, component, &Linker::new(&self.engine))
            .map_err(|e| LoadError::Instantiate(e.to_string()))?;
        let mut workload = Workload::new(store, guest, limits);
        workload.configure(given)?;
        Ok(workload)
    }

    pub(crate) fn store(&self, limits: Limits) -> Store<HostLimits> {
        let mut store = Store::new(&self.engine, store_limits(limits));
        store.limiter(|limits| limits);
        store
    }
}

pub(crate) fn store_limits(limits: Limits) -> HostLimits {
    HostLimits::new(store_caps(limits))
}

fn store_caps(limits: Limits) -> StoreLimits {
    StoreLimitsBuilder::new()
        .memory_size(usize::try_from(limits.max_memory_bytes).unwrap_or(usize::MAX))
        .table_elements(MAX_TABLE_ELEMENTS)
        .instances(MAX_INSTANCES)
        .tables(MAX_TABLES)
        .memories(MAX_MEMORIES)
        .build()
}

/// The first [`MAX_NAMES`](felixd_core::worker::MAX_NAMES) of the names a
/// refused module's error lists, so the error is the same in a worker,
/// whose frames carry no more.
fn named(mut names: Vec<String>) -> Vec<String> {
    names.truncate(felixd_core::worker::MAX_NAMES);
    names
}

#[cfg(test)]
mod tests;
