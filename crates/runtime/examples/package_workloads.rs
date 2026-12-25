//! Wraps core modules as components and writes each only if the host compiles
//! it. `scripts/release-modules.sh` runs this.
//!
//!     package_workloads <core-dir> <out-dir> <name>...

use std::path::PathBuf;

use felixd_runtime::Runtime;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(core), Some(out)) = (args.next(), args.next()) else {
        return Err("usage: package_workloads <core-dir> <out-dir> <name>...".into());
    };
    let runtime = Runtime::new()?;
    for name in args {
        let path = PathBuf::from(&core).join(format!("{name}.wasm"));
        let bytes = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let component = felixd_testkit::component(&bytes);
        runtime
            .compile(&component)
            .map_err(|e| format!("felixd does not accept {name}: {e}"))?;
        std::fs::write(PathBuf::from(&out).join(format!("{name}.wasm")), component)?;
    }
    Ok(())
}
