- The engine compiles only the Wasm proposals a workload may use, WebAssembly 2.0 and the
  component model, and turns every other one off explicitly instead of taking wasmtime's
  defaults (#381). A module that uses tail calls, extended constants, multiple memories,
  64-bit memory, typed function references, wide arithmetic, relaxed SIMD, threads,
  exceptions or GC is refused when it is compiled, so `felixd run` refuses it before
  anything is written. Rust workloads built for `wasm32-unknown-unknown` are unaffected.
  The determinism revision stays 1: no module that loads produces other outputs.
