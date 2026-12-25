//! How a module is identified, laid out in the `modules` cache, and which
//! snapshot layouts it declares.
//!
//! A module is identified by the sha256 of its bytes, in lowercase hex. A
//! module of at most [`MAX_WHOLE_BYTES`] is stored whole under that key, as
//! raw WebAssembly, which starts with `\0asm`. That is the most a build before
//! chunking could store, so a module such a build could hold is never turned
//! into a manifest it would misread. A larger one is cut into chunks of
//! [`CHUNK_BYTES`] (the last may be shorter) stored under `<sha256>/<n>`, and
//! the key holds a JSON [`Manifest`] naming each chunk's hash. A reader tells
//! the two apart by the first bytes and checks every chunk and then the whole
//! against the key, so a store that returns the wrong bytes is caught, not
//! run. A writer stores the chunks first and the manifest last, so a manifest
//! never names a chunk that was not written.
//!
//! A module may carry a custom section named `felixd.snapshot`, UTF-8 JSON
//! `{"format": "<id>", "reads": ["<id>", ...]}`. `format` names the layout of
//! the snapshots it writes and `reads` the other layouts its `restore`
//! accepts. A module with no section writes a layout only that exact module
//! can read. A replay of another module uses this to decide whether it may
//! start from the snapshots the recorded module wrote ([`can_restore`]).

use std::borrow::Cow;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use wasmparser::{Operator, Parser, Payload};

/// The size of a chunk of a module stored in chunks. A cache value can be at
/// most 16 MiB; this leaves room for framing and several in flight.
pub const CHUNK_BYTES: usize = 4 << 20;

/// The largest module stored as one value: one write to Felix.
pub const MAX_WHOLE_BYTES: usize = crate::MAX_WRITE_BYTES;

/// The largest module felixd stores: sixteen chunks. Admission's default
/// policy allows up to this.
pub const MAX_MODULE_BYTES: u64 = 64 << 20;

/// The custom section a module declares its snapshot layouts in.
pub const SNAPSHOT_SECTION: &str = "felixd.snapshot";

/// The longest layout id, in bytes.
pub const MAX_LAYOUT_ID_BYTES: usize = 128;
/// The most layouts a module may list in `reads`.
pub const MAX_READS: usize = 64;

/// Bounds on the code a module hands the compiler. Cranelift's time and
/// memory grow with how many functions it compiles, how many bytes of code,
/// how many locals one function keeps live and how deep its blocks nest, and
/// wasmtime bounds each of those only far above what a workload needs. These
/// keep the worst a module can cost to about 5 seconds and 600 MiB on one
/// core, while the example workloads are under 600 KiB of code. They are
/// counted, not timed, so every node and every replay refuses the same
/// modules ([`check_code`]).
///
/// The most bytes of function bodies, over every core module in the file.
pub const MAX_CODE_BYTES: u64 = 8 << 20;
/// The most functions defined, over every core module in the file.
pub const MAX_FUNCTIONS: u64 = 100_000;
/// The most locals one function declares, besides its parameters.
pub const MAX_LOCALS: u64 = 10_000;
/// The deepest one function nests blocks, loops and ifs.
pub const MAX_NESTING: u32 = 10_000;

/// Why a module holds more code than the compiler is given.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CodeError {
    #[error("the module does not parse: {0}")]
    Module(String),
    #[error("the module holds {0} bytes of function code, more than {MAX_CODE_BYTES}")]
    Bytes(u64),
    #[error("the module defines {0} functions, more than {MAX_FUNCTIONS}")]
    Functions(u64),
    #[error("function {0} declares more than {MAX_LOCALS} locals")]
    Locals(u64),
    #[error("function {0} nests blocks more than {MAX_NESTING} deep")]
    Nesting(u64),
}

/// Checks that component or module `bytes` stays within [`MAX_CODE_BYTES`],
/// [`MAX_FUNCTIONS`], [`MAX_LOCALS`] and [`MAX_NESTING`], counting every
/// core module nested in it. It reads each function body once, without
/// validating it; the compiler validates what passes. A function is named by
/// its position among all the bodies in the file, from 0.
pub fn check_code(bytes: &[u8]) -> Result<(), CodeError> {
    let parse = |e: wasmparser::BinaryReaderError| CodeError::Module(e.to_string());
    let (mut code_bytes, mut functions, mut function) = (0u64, 0u64, 0u64);
    for payload in Parser::new(0).parse_all(bytes) {
        match payload.map_err(parse)? {
            Payload::CodeSectionStart { count, size, .. } => {
                code_bytes += u64::from(size);
                functions += u64::from(count);
                if code_bytes > MAX_CODE_BYTES {
                    return Err(CodeError::Bytes(code_bytes));
                }
                if functions > MAX_FUNCTIONS {
                    return Err(CodeError::Functions(functions));
                }
            }
            Payload::CodeSectionEntry(body) => {
                let mut locals = 0u64;
                let mut reader = body.get_locals_reader().map_err(parse)?;
                for _ in 0..reader.get_count() {
                    let (count, _) = reader.read().map_err(parse)?;
                    locals += u64::from(count);
                    if locals > MAX_LOCALS {
                        return Err(CodeError::Locals(function));
                    }
                }
                let mut depth = 0u32;
                let mut operators = body.get_operators_reader().map_err(parse)?;
                while !operators.eof() {
                    match operators.read().map_err(parse)? {
                        Operator::Block { .. }
                        | Operator::Loop { .. }
                        | Operator::If { .. }
                        | Operator::TryTable { .. } => {
                            depth += 1;
                            if depth > MAX_NESTING {
                                return Err(CodeError::Nesting(function));
                            }
                        }
                        Operator::End => depth = depth.saturating_sub(1),
                        _ => {}
                    }
                }
                function += 1;
            }
            _ => {}
        }
    }
    Ok(())
}

/// The key a module is stored under in the `modules` cache.
pub fn hash(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The snapshot layouts a module declares in its `felixd.snapshot` section.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Layouts {
    /// The layout of the snapshots the module writes.
    pub format: String,
    /// Other layouts its `restore` accepts. The module's own is implied.
    #[serde(default)]
    pub reads: Vec<String>,
}

/// What a replay needs to know of a module: its hash and the layouts it
/// declares, if it declares any.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleInfo {
    pub hash: String,
    pub layouts: Option<Layouts>,
}

impl ModuleInfo {
    /// Reads `bytes`, a component. It does not check that the component is a
    /// workload.
    pub fn of(bytes: &[u8]) -> Result<ModuleInfo, SectionError> {
        Ok(ModuleInfo {
            hash: hash(bytes),
            layouts: layouts(bytes)?,
        })
    }
}

/// Why the `felixd.snapshot` section of a module cannot be read.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SectionError {
    #[error("the module does not parse: {0}")]
    Module(String),
    #[error("the module has more than one {SNAPSHOT_SECTION} section")]
    Repeated,
    #[error("the {SNAPSHOT_SECTION} section is not the JSON it should be: {0}")]
    Json(String),
    #[error(
        "the {SNAPSHOT_SECTION} section has the layout id {0:?}, which is not 1 to {MAX_LAYOUT_ID_BYTES} bytes of printable ASCII without spaces"
    )]
    Id(String),
    #[error("the {SNAPSHOT_SECTION} section lists more than {MAX_READS} layouts in reads")]
    TooManyReads,
}

/// The layouts the `felixd.snapshot` section of component `bytes` declares, or
/// `None` when it has no such section. The section may sit in the component or
/// in a core module nested in it, which is where a toolchain puts it.
pub fn layouts(bytes: &[u8]) -> Result<Option<Layouts>, SectionError> {
    let mut section: Option<&[u8]> = None;
    for payload in Parser::new(0).parse_all(bytes) {
        let payload = payload.map_err(|e| SectionError::Module(e.to_string()))?;
        if let Payload::CustomSection(custom) = payload
            && custom.name() == SNAPSHOT_SECTION
            && section.replace(custom.data()).is_some()
        {
            return Err(SectionError::Repeated);
        }
    }
    section.map(parse_layouts).transpose()
}

fn parse_layouts(section: &[u8]) -> Result<Layouts, SectionError> {
    let layouts: Layouts =
        serde_json::from_slice(section).map_err(|e| SectionError::Json(e.to_string()))?;
    if layouts.reads.len() > MAX_READS {
        return Err(SectionError::TooManyReads);
    }
    for id in std::iter::once(&layouts.format).chain(&layouts.reads) {
        let printable = id.bytes().all(|b| b.is_ascii_graphic());
        if id.is_empty() || id.len() > MAX_LAYOUT_ID_BYTES || !printable {
            return Err(SectionError::Id(id.clone()));
        }
    }
    Ok(layouts)
}

/// Why a module cannot restore the snapshots another one wrote.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unreadable {
    #[error(
        "the module the workload runs declares no snapshot layout, so only that module reads its snapshots"
    )]
    RecordedUndeclared,
    #[error("the new module declares no snapshot layout")]
    CandidateUndeclared,
    #[error(
        "the snapshots have the layout {layout:?}, which the new module neither writes ({writes:?}) nor lists in reads"
    )]
    NotListed { layout: String, writes: String },
}

/// Whether `candidate` can restore a snapshot `recorded` wrote. A module reads
/// its own snapshots. Another module reads them when it declares a layout and
/// the recorded module's layout is its own `format` or in its `reads`.
pub fn can_restore(recorded: &ModuleInfo, candidate: &ModuleInfo) -> Result<(), Unreadable> {
    if recorded.hash == candidate.hash {
        return Ok(());
    }
    let Some(written) = &recorded.layouts else {
        return Err(Unreadable::RecordedUndeclared);
    };
    let Some(reads) = &candidate.layouts else {
        return Err(Unreadable::CandidateUndeclared);
    };
    if reads.format == written.format || reads.reads.contains(&written.format) {
        return Ok(());
    }
    Err(Unreadable::NotListed {
        layout: written.format.clone(),
        writes: reads.format.clone(),
    })
}

const FORMAT: u32 = 1;
/// A manifest whose chunks are in the `chunks` cache under keyed addresses
/// (#77). A build below [`KEYED_READS`] refuses it.
const KEYED_FORMAT: u32 = 2;

/// The record level that reads a manifest of [`KEYED_FORMAT`]: a spec whose
/// module was stored so says it needs it, so a node below it leaves the
/// workload (records.md, Record levels).
pub const KEYED_READS: u32 = 13;
const WASM_MAGIC: &[u8] = b"\0asm";

/// Why a module's length is not allowed, if it is not: the one message
/// admission and the uploader both give.
pub fn size_problem(bytes: u64, max: u64) -> Option<String> {
    (bytes == 0 || bytes > max).then(|| format!("the module is {bytes} bytes, not 1 to {max}"))
}

/// What a `modules` value found under a module's key is wrong with.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Corrupt {
    #[error("module {0} is neither WebAssembly nor a chunk manifest")]
    NotAModule(String),
    #[error("module {hash} has a manifest of format {format}, which this build does not read")]
    UnknownFormat { hash: String, format: u32 },
    #[error("module {hash} has a manifest that {why}")]
    Manifest { hash: String, why: &'static str },
    #[error("chunk {n} of module {hash} is {found} bytes, not {expected}")]
    ChunkLength {
        hash: String,
        n: usize,
        found: usize,
        expected: usize,
    },
    #[error("chunk {n} of module {hash} does not match its hash")]
    ChunkHash { hash: String, n: usize },
    #[error("module {0} does not match its hash")]
    Hash(String),
}

/// A module cut for the cache: the value for the module's own key and the
/// chunks it names. Store `chunks` before `head`.
#[derive(Debug, PartialEq, Eq)]
pub struct Parts<'a> {
    /// The value under the module's key: the module itself, or a manifest.
    pub head: Cow<'a, [u8]>,
    /// Each chunk's key and bytes. Empty for a module stored whole.
    pub chunks: Vec<(String, &'a [u8])>,
}

/// Cuts `module` into the values stored for it in the cache.
pub fn split(module: &[u8]) -> Parts<'_> {
    if module.len() <= MAX_WHOLE_BYTES {
        return Parts {
            head: Cow::Borrowed(module),
            chunks: Vec::new(),
        };
    }
    let key = hash(module);
    let parts: Vec<&[u8]> = module.chunks(CHUNK_BYTES).collect();
    let manifest = Manifest {
        format: FORMAT,
        bytes: module.len() as u64,
        chunks: parts.iter().map(|part| hash(part)).collect(),
        addresses: Vec::new(),
    };
    Parts {
        head: Cow::Owned(serde_json::to_vec(&manifest).expect("a manifest encodes")),
        chunks: parts
            .into_iter()
            .enumerate()
            .map(|(n, part)| (chunk_key(&key, n), part))
            .collect(),
    }
}

/// Cuts `module` as [`split`] does, with its chunks named by their keyed
/// addresses under `secret`, for the `chunks` cache (#77). A module stored
/// whole is stored as before.
pub fn split_keyed<'a>(module: &'a [u8], secret: &crate::keyed::Secret) -> Parts<'a> {
    if module.len() <= MAX_WHOLE_BYTES {
        return split(module);
    }
    let parts: Vec<&[u8]> = module.chunks(CHUNK_BYTES).collect();
    let addresses: Vec<String> = parts.iter().map(|part| secret.address(part)).collect();
    let manifest = Manifest {
        format: KEYED_FORMAT,
        bytes: module.len() as u64,
        chunks: parts.iter().map(|part| hash(part)).collect(),
        addresses: addresses.clone(),
    };
    Parts {
        head: Cow::Owned(serde_json::to_vec(&manifest).expect("a manifest encodes")),
        chunks: addresses.into_iter().zip(parts).collect(),
    }
}

/// The key of chunk `n` of module `key`.
pub fn chunk_key(key: &str, n: usize) -> String {
    format!("{key}/{n}")
}

/// The chunks of a module too large to store whole.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    format: u32,
    bytes: u64,
    /// The sha256 of each chunk, in order.
    chunks: Vec<String>,
    /// With [`KEYED_FORMAT`], each chunk's keyed address in the `chunks`
    /// cache, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    addresses: Vec<String>,
}

impl Manifest {
    /// Where chunk `n` of module `key` is: the cache and the key in it.
    pub fn chunk_at(&self, key: &str, n: usize) -> (&'static str, String) {
        match self.addresses.get(n) {
            Some(address) => (crate::names::CHUNKS, address.clone()),
            None => (crate::names::MODULES, chunk_key(key, n)),
        }
    }

    /// Whether the chunks are in the `chunks` cache, which a build below
    /// [`KEYED_READS`] does not read.
    pub fn keyed(&self) -> bool {
        self.format == KEYED_FORMAT
    }

    /// The keyed addresses of its chunks, empty for a manifest whose chunks
    /// are in `modules`.
    pub fn addresses(&self) -> &[String] {
        &self.addresses
    }

    /// The module's length.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// How many chunks the module has.
    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    /// Checks chunk `n` of module `key` against its length and hash.
    pub fn check_chunk(&self, key: &str, n: usize, chunk: &[u8]) -> Result<(), Corrupt> {
        let expected = if n + 1 == self.chunks.len() {
            self.bytes as usize - n * CHUNK_BYTES
        } else {
            CHUNK_BYTES
        };
        if chunk.len() != expected {
            return Err(Corrupt::ChunkLength {
                hash: key.to_owned(),
                n,
                found: chunk.len(),
                expected,
            });
        }
        if self.chunks[n] != hash(chunk) {
            return Err(Corrupt::ChunkHash {
                hash: key.to_owned(),
                n,
            });
        }
        Ok(())
    }

    fn check(&self, key: &str) -> Result<(), Corrupt> {
        let bad = |why| Corrupt::Manifest {
            hash: key.to_owned(),
            why,
        };
        if self.bytes > MAX_MODULE_BYTES {
            return Err(bad("is for a module over the size limit"));
        }
        if self.bytes <= MAX_WHOLE_BYTES as u64 {
            return Err(bad("is for a module that is stored whole"));
        }
        if self.chunks.len() as u64 != self.bytes.div_ceil(CHUNK_BYTES as u64) {
            return Err(bad("names the wrong number of chunks for its length"));
        }
        let keyed = self.format == KEYED_FORMAT;
        if keyed != !self.addresses.is_empty() {
            return Err(bad("names addresses that its format does not have"));
        }
        if keyed
            && (self.addresses.len() != self.chunks.len()
                || !self.addresses.iter().all(|a| crate::keyed::is_address(a)))
        {
            return Err(bad("names an address that is not one"));
        }
        Ok(())
    }
}

/// What a module's key holds.
#[derive(Debug, PartialEq, Eq)]
pub enum Head {
    /// The module itself, already checked against its hash.
    Whole,
    /// A manifest; the chunks are under [`chunk_key`].
    Chunked(Manifest),
}

/// Reads the value found under module `key`, whole or a manifest.
pub fn read_head(key: &str, value: &[u8]) -> Result<Head, Corrupt> {
    if value.starts_with(WASM_MAGIC) {
        verify(key, value)?;
        return Ok(Head::Whole);
    }
    // The format comes first, so a manifest of a later shape is told from junk.
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let Format { format } =
        serde_json::from_slice(value).map_err(|_| Corrupt::NotAModule(key.to_owned()))?;
    if format != FORMAT && format != KEYED_FORMAT {
        return Err(Corrupt::UnknownFormat {
            hash: key.to_owned(),
            format,
        });
    }
    let manifest: Manifest = serde_json::from_slice(value).map_err(|_| Corrupt::Manifest {
        hash: key.to_owned(),
        why: "does not decode",
    })?;
    manifest.check(key)?;
    Ok(Head::Chunked(manifest))
}

/// Checks that `module` is the module named `key`.
pub fn verify(key: &str, module: &[u8]) -> Result<(), Corrupt> {
    if hash(module) == key {
        Ok(())
    } else {
        Err(Corrupt::Hash(key.to_owned()))
    }
}

#[cfg(test)]
mod tests;
