//! Keyed addresses for the `chunks` cache (#77): HMAC-SHA256 of a chunk's
//! bytes under the namespace's secret. Two namespaces storing the same bytes
//! get different addresses, and someone who knows a file's plain hashes and
//! can read the cache cannot find whether it holds that file without the
//! secret.

use sha2::{Digest, Sha256};

/// The length of a namespace's secret, in bytes.
pub const SECRET_BYTES: usize = 32;

/// A namespace's chunk secret. Formats as a placeholder, so no log line,
/// error or panic message carries it.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret([u8; SECRET_BYTES]);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

impl Secret {
    pub fn new(bytes: [u8; SECRET_BYTES]) -> Secret {
        Secret(bytes)
    }

    /// Reads a secret as it is stored, `None` unless it is exactly
    /// [`SECRET_BYTES`] long.
    pub fn from_stored(stored: &[u8]) -> Option<Secret> {
        stored.try_into().ok().map(Secret)
    }

    /// The bytes to store.
    pub fn stored(&self) -> &[u8] {
        &self.0
    }

    /// The address of `bytes`: HMAC-SHA256 under the secret, in lowercase
    /// hex.
    pub fn address(&self, bytes: &[u8]) -> String {
        hex(&self.address_bytes(bytes))
    }

    /// The address of `bytes` as the 32 bytes a snapshot manifest holds.
    pub fn address_bytes(&self, bytes: &[u8]) -> [u8; 32] {
        hmac_sha256(&self.0, bytes)
    }
}

/// HMAC-SHA256 (RFC 2104) of `message` under `key`.
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut block = [0u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let pad = |byte: u8| block.map(|b| b ^ byte);
    let inner = Sha256::new()
        .chain_update(pad(0x36))
        .chain_update(message)
        .finalize();
    Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize()
        .into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Whether `key` could be an address: 64 lowercase hex digits.
pub fn is_address(key: &str) -> bool {
    key.len() == 64
        && key
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(test)]
mod tests;
