//! Admission: reads requests from `sys.intake` and outputs one decision for
//! each, accepting the spec or rejecting it with a reason code. The policy is
//! `felixd_core::admission`; this is the component around it.

use felixd_core::admission::Policy;

#[cfg(not(feature = "before-inputs"))]
fn policy() -> Policy {
    Policy::default()
}

/// For the upgrade test: admission as 0.1.1 shipped it, as far as the test
/// can tell, letting a workload read `wl.up.out`, and declaring no layout.
#[cfg(feature = "before-inputs")]
fn policy() -> Policy {
    Policy {
        shared_inputs: &["wl.up.out"],
        ..Policy::default()
    }
}

include!("component.rs");
