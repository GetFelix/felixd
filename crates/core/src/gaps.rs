//! Finding the last record of a stream whose tail lies far above it.
//!
//! A shard that Felix forms again after a power cut goes on more than a
//! million offsets above where it was, so that no offset is given out twice,
//! and the offsets between hold no record. A walk back a page of offsets at a
//! time would take hours to cross that.

use std::future::Future;

/// The offset just past the last record below `end`, or 0 when there is
/// none. `first` finds the first record at or after an offset and below
/// `end`. It takes some twice as many reads as `end` has bits.
pub async fn after_last<F, Fut, E>(end: u64, mut first: F) -> Result<u64, E>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<Option<u64>, E>>,
{
    // No record is at or above `empty`.
    let mut empty = end;
    let mut back = 16;
    let mut last = loop {
        let from = end.saturating_sub(back);
        if let Some(found) = first(from).await? {
            break found;
        }
        if from == 0 {
            return Ok(0);
        }
        empty = from;
        back = back.saturating_mul(8);
    };
    while last + 1 < empty {
        let middle = last + 1 + (empty - last - 1) / 2;
        match first(middle).await? {
            Some(found) => last = found,
            None => empty = middle,
        }
    }
    Ok(last + 1)
}
