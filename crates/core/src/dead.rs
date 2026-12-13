//! Dead letters (#98): the inputs an operator skipped, copied to the
//! workload's dead-letter stream, `wl.<id>.dead`
//! ([`names::dead_letter_stream`]), before the spec that skips them is
//! written. Nothing in felixd reads them back; they are there for whoever
//! deals with the input.
//!
//! Each record is `version (1) | step (8) | source offset (8) | source
//! length (2) | source | payload`, integers big endian. `step` is the
//! skipped step: the input's offset for a workload with one input, the merge
//! log's for one with several. `source` is the stream the input was read
//! from, UTF-8, and `source offset` its offset there. `payload` is the input
//! record's payload as Felix holds it.
//!
//! [`names::dead_letter_stream`]: crate::names::dead_letter_stream

use crate::codec::{DecodeError, Reader};

const VERSION: u8 = 1;

/// A skipped input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadLetter {
    /// The step that was skipped.
    pub step: u64,
    /// The stream the input was read from.
    pub source: String,
    /// Its offset there.
    pub source_offset: u64,
    /// The input record's payload.
    pub payload: Vec<u8>,
}

/// Builds the dead-letter record for `letter`. A source name longer than
/// 65535 bytes cannot be a Felix stream name, so it is refused.
pub fn encode(letter: &DeadLetter) -> Result<Vec<u8>, DecodeError> {
    let source = u16::try_from(letter.source.len()).map_err(|_| DecodeError::InvalidDeadLetter)?;
    let mut out = Vec::with_capacity(19 + letter.source.len() + letter.payload.len());
    out.push(VERSION);
    out.extend(letter.step.to_be_bytes());
    out.extend(letter.source_offset.to_be_bytes());
    out.extend(source.to_be_bytes());
    out.extend(letter.source.as_bytes());
    out.extend(&letter.payload);
    Ok(out)
}

/// Reads a dead-letter record. Another version, or a source that is not
/// UTF-8, is refused.
pub fn decode(record: &[u8]) -> Result<DeadLetter, DecodeError> {
    let mut r = Reader::new(record);
    let version = r.u8()?;
    if version != VERSION {
        return Err(DecodeError::UnknownVersion(version));
    }
    let step = r.u64()?;
    let source_offset = r.u64()?;
    let len = usize::from(r.u16()?);
    let source =
        String::from_utf8(r.bytes(len)?.to_vec()).map_err(|_| DecodeError::InvalidDeadLetter)?;
    Ok(DeadLetter {
        step,
        source,
        source_offset,
        payload: r.rest().to_vec(),
    })
}

#[cfg(test)]
mod tests;
