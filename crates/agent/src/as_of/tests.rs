use bytes::Bytes;

use super::*;

/// A stream with a record at each offset of `appended`, appended at that
/// many microseconds, of which Felix holds those from `oldest`. The tail
/// counts `uncommitted` records more, which no read returns yet.
struct Stream {
    appended: Vec<u64>,
    oldest: u64,
    uncommitted: u64,
}

impl Stream {
    fn record(&self, offset: u64) -> StreamRecord {
        StreamRecord {
            offset,
            payload: Bytes::new(),
            publisher: None,
            timestamp_micros: self.appended[offset as usize],
            headers: None,
        }
    }
}

impl AppendTimes for Stream {
    async fn tail(&self, _: &str) -> Result<u64> {
        Ok(self.appended.len() as u64 + self.uncommitted)
    }

    async fn first_at_or_after(&self, _: &str, at: u64) -> Result<Option<u64>> {
        // Felix answers from what it holds: below the oldest offset held it
        // names that offset.
        Ok((self.oldest..self.appended.len() as u64).find(|&o| self.appended[o as usize] >= at))
    }

    async fn held(&self, _: &str, offset: u64) -> Result<bool> {
        Ok(offset >= self.oldest)
    }

    async fn read_back(&self, _: &str, from: u64, end: u64) -> Result<(Vec<StreamRecord>, bool)> {
        let start = from.max(self.oldest);
        let end = end.min(self.appended.len() as u64);
        let records = (start..end).map(|o| self.record(o)).collect();
        Ok((records, start == 0 || start > from))
    }
}

fn ends(stream: &Stream, at: u64) -> Result<u64> {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(end_before(stream, "in", at))
}

/// Inputs at 10, 20, ..., 100 µs: a time between two ends after the first
/// before it, and a time past all of them after the last.
#[test]
fn a_time_ends_after_the_last_input_before_it() {
    let stream = Stream {
        appended: (1..=10).map(|n| n * 10).collect(),
        oldest: 0,
        uncommitted: 0,
    };
    assert_eq!(ends(&stream, 35).unwrap(), 3);
    assert_eq!(ends(&stream, 30).unwrap(), 2);
    assert_eq!(ends(&stream, 5).unwrap(), 0);
    assert_eq!(ends(&stream, 1_000).unwrap(), 10);
}

/// Past the last committed input, the tail also counts an input that
/// commits while the replay runs, appended after the time. It is not
/// counted: here input 10 commits, at 500 µs, after Felix answered for
/// 200 µs. Taking the tail, as before, ends at 11.
#[test]
fn an_input_committed_after_the_time_is_not_counted() {
    let mut appended: Vec<u64> = (1..=10).map(|n| n * 10).collect();
    appended.push(500);
    let committed_late = Stream {
        appended,
        oldest: 0,
        uncommitted: 0,
    };
    // Felix found nothing at or after 200 µs before input 10 committed.
    struct Late(Stream);
    impl AppendTimes for Late {
        async fn tail(&self, s: &str) -> Result<u64> {
            self.0.tail(s).await
        }
        async fn first_at_or_after(&self, _: &str, _: u64) -> Result<Option<u64>> {
            Ok(None)
        }
        async fn held(&self, s: &str, o: u64) -> Result<bool> {
            self.0.held(s, o).await
        }
        async fn read_back(&self, s: &str, f: u64, e: u64) -> Result<(Vec<StreamRecord>, bool)> {
            self.0.read_back(s, f, e).await
        }
    }
    let late = Late(committed_late);
    let end = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(end_before(&late, "in", 200))
        .unwrap();
    assert_eq!(end, 10);
}

/// Below the history Felix holds it names the oldest offset held, though
/// inputs before it may have been appended after the time. With input 3
/// trimmed, nothing shows that, so the end is refused rather than taken
/// as 4.
#[test]
fn a_time_before_the_history_held_is_refused() {
    let stream = Stream {
        appended: (1..=10).map(|n| n * 10).collect(),
        oldest: 4,
        uncommitted: 0,
    };
    let error = ends(&stream, 15).unwrap_err();
    assert!(error.to_string().contains("no longer holds"), "{error}");
    assert!(error.is::<InputsDeleted>(), "{error}");
    // A time after the oldest input held is fine.
    assert_eq!(ends(&stream, 65).unwrap(), 6);
}

/// Records not committed yet count in the tail and never in the end.
#[test]
fn uncommitted_records_are_not_counted() {
    let stream = Stream {
        appended: (1..=10).map(|n| n * 10).collect(),
        oldest: 0,
        uncommitted: 3,
    };
    assert_eq!(ends(&stream, 1_000).unwrap(), 10);
}
