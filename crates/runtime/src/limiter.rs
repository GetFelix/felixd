//! The store's resource limiter: the spec's caps, and growth the host could
//! not give told apart from growth the limits refuse (#98).
//!
//! wasmtime answers a `memory.grow` that fails `-1` whether the caps refused
//! it or the machine could not map the memory. The first is the same on
//! every node; the second is not, and a guest that aborts on `-1` would trap
//! at an input another node gets past, which would fail it as poison. So a
//! growth the caps allowed (they refuse any past the module's own maximum)
//! that wasmtime then could not carry out is not answered `-1`: the call stops
//! with [`HostResource`], which the workload reports as
//! [`crate::FailureKind::Host`].

use wasmtime::{ResourceLimiter, StoreLimits};

/// What a store's data holds: the caps it runs under, and the growth they
/// last allowed.
pub(crate) struct HostLimits {
    limits: StoreLimits,
    /// The size in bytes of the last memory growth the caps allowed, while
    /// it is under way. The caps refuse any past the module's own maximum.
    allowed: Option<usize>,
}

impl HostLimits {
    pub(crate) fn new(limits: StoreLimits) -> HostLimits {
        HostLimits {
            limits,
            allowed: None,
        }
    }
}

/// The host could not give memory the caps and the module allow: the
/// machine is out of it, or mapping failed. Another node, or this one
/// later, may get past the same call.
#[derive(Debug, thiserror::Error)]
#[error("the host could not grow memory to {bytes} bytes: {cause}")]
pub struct HostResource {
    pub bytes: usize,
    pub cause: String,
}

impl ResourceLimiter for HostLimits {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        let allowed = self.limits.memory_growing(current, desired, maximum)?;
        self.allowed = allowed.then_some(desired);
        Ok(allowed)
    }

    fn memory_grow_failed(&mut self, error: wasmtime::Error) -> wasmtime::Result<()> {
        match self.allowed.take() {
            // Allowed by the caps and the module, so the host failed it.
            Some(bytes) => Err(wasmtime::Error::new(HostResource {
                bytes,
                cause: format!("{error:#}"),
            })),
            // Past what the memory type can hold, which wasmtime checks
            // before asking the caps: the same everywhere, so the guest sees
            // -1.
            None => self.limits.memory_grow_failed(error),
        }
    }

    fn table_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        self.limits.table_growing(current, desired, maximum)
    }

    fn table_grow_failed(&mut self, error: wasmtime::Error) -> wasmtime::Result<()> {
        self.limits.table_grow_failed(error)
    }

    fn instances(&self) -> usize {
        self.limits.instances()
    }

    fn tables(&self) -> usize {
        self.limits.tables()
    }

    fn memories(&self) -> usize {
        self.limits.memories()
    }
}

#[cfg(test)]
mod tests;
