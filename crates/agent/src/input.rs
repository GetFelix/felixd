//! What a step is given and what it produced. A live step, a resume,
//! `felixd check` and `felixd replay` all go through here, so the guest sees
//! the same input on each.

use std::collections::VecDeque;

use anyhow::Result;
use bytes::Bytes;
use felix_client::{RecordHeaders, StreamRecord};
use felixd_core::DecodeError;
use felixd_core::calls::copies;
use felixd_core::check::Produced;
use felixd_core::class::OperatorReason;
use felixd_core::merge;
use felixd_core::names;
use felixd_core::output;
use felixd_core::response::{self, Response};
use felixd_core::spec::WorkloadSpec;
use felixd_runtime::{Emit, Input, Stepped};

use crate::felix::Felix;
use crate::runner::{NeedsOperator, newer, poison};

/// Extracts the record's own key from an encoded [`RecordHeaders`] block, when
/// `stream` is an external stream (not a workload output, response, or calls
/// stream).
///
/// Returns `Ok(None)` when `headers` is `None` (for example from a broker
/// without `EXT_RECORD_HEADERS` or a record stored without headers). A block
/// that fails to decode is [`poison`]: silently dropping a key would cause
/// this node to step a different input from one that decoded it.
pub(crate) fn decode_record_key(
    stream: &str,
    offset: u64,
    headers: Option<&Bytes>,
) -> anyhow::Result<Option<Bytes>> {
    if names::is_output_stream(stream)
        || names::is_response_stream(stream)
        || names::is_calls_stream(stream)
    {
        return Ok(None);
    }
    let Some(block) = headers else {
        return Ok(None);
    };
    match RecordHeaders::decode(block.clone()) {
        Ok(decoded) => Ok(decoded.key),
        Err(error) => Err(poison(format!(
            "input {offset} on {stream} has unreadable record headers: {error}"
        ))),
    }
}

/// Extracts the external record key from a [`StreamRecord`]'s
/// [`RecordHeaders`], when present.
pub(crate) fn stream_record_key(
    stream: &str,
    offset: u64,
    record: &StreamRecord,
) -> anyhow::Result<Option<Bytes>> {
    if names::is_output_stream(stream)
        || names::is_response_stream(stream)
        || names::is_calls_stream(stream)
    {
        return Ok(None);
    }
    match record.record_headers() {
        Ok(decoded) => Ok(decoded.and_then(|h| h.key)),
        Err(error) => Err(poison(format!(
            "input {offset} on {stream} has unreadable record headers: {error}"
        ))),
    }
}

/// One input record, owned, so a step can run on a blocking thread.
pub(crate) struct StepInput {
    stream: String,
    offset: u64,
    timestamp_micros: u64,
    key: Option<Bytes>,
    payload: Bytes,
    publisher: Option<String>,
    /// The answer to an effect request, when the input is the workload's
    /// response stream.
    response: Option<Response>,
    /// The workload that asked, when the input is a call copied to the
    /// workload's calls stream (#457).
    asker: Option<String>,
}

impl StepInput {
    /// The input at `offset` on input stream `stream`, appended at
    /// `timestamp_micros` by `publisher`, from its record. Every field comes
    /// from the record and the spec. When the input is another workload's
    /// output stream, only outputs addressed to `name` are inputs
    /// ([`WorkloadSpec::output_read`]), and the
    /// step gets their key and payload but no publisher: whichever node held
    /// the lease wrote them, which says nothing about the data. For any other
    /// (external) stream, `key` is forwarded from the record's
    /// [`RecordHeaders`] (such as an MQTT topic), when present. `None` means
    /// the record is passed over.
    ///
    /// A record there of a version or kind this build does not know is
    /// [`NeedsOperator`]: a newer build wrote it, and upgrading this node is
    /// the fix. An output that does not decode is poison.
    pub(crate) fn read(
        stream: &str,
        name: &str,
        offset: u64,
        timestamp_micros: u64,
        publisher: Option<&str>,
        key: Option<Bytes>,
        record: &Bytes,
    ) -> anyhow::Result<Option<StepInput>> {
        if names::is_response_stream(stream) {
            return StepInput::response(stream, offset, timestamp_micros, record);
        }
        if names::is_calls_stream(stream) {
            return StepInput::call(stream, offset, timestamp_micros, record);
        }
        let (key, payload, publisher) = if names::is_output_stream(stream) {
            match output::addressed_to(record, name) {
                Ok(Some(addressed)) => (
                    addressed.key.map(|k| record.slice_ref(k)),
                    record.slice_ref(addressed.payload),
                    None,
                ),
                Ok(None) => return Ok(None),
                Err(error) => {
                    let detail = format!(
                        "input {offset} on {stream} is not an output record this build reads: {error}"
                    );
                    return Err(match error {
                        DecodeError::UnknownVersion(_) | DecodeError::UnknownKind(_) => newer(
                            NeedsOperator::new(OperatorReason::InputUnreadable, detail).into(),
                        ),
                        _ => poison(detail),
                    });
                }
            }
        } else {
            (key, record.clone(), publisher.map(str::to_owned))
        };
        Ok(Some(StepInput {
            stream: stream.to_owned(),
            offset,
            timestamp_micros,
            key,
            payload,
            publisher,
            response: None,
            asker: None,
        }))
    }

    /// Reads a [`StreamRecord`] from `stream` at `record.offset` and
    /// `record.timestamp_micros`, forwarding any external [`RecordHeaders`]
    /// key.
    pub(crate) fn read_record(
        stream: &str,
        name: &str,
        record: &StreamRecord,
    ) -> anyhow::Result<Option<StepInput>> {
        let key = stream_record_key(stream, record.offset, record)?;
        StepInput::read(
            stream,
            name,
            record.offset,
            record.timestamp_micros,
            record.publisher.as_deref(),
            key,
            &record.payload,
        )
    }

    /// A synthetic input record injected in memory during a what-if replay
    /// (#103). Never written to Felix.
    pub(crate) fn synthetic(
        stream: &str,
        offset: u64,
        timestamp_micros: u64,
        payload: Vec<u8>,
    ) -> StepInput {
        StepInput {
            stream: stream.to_owned(),
            offset,
            timestamp_micros,
            key: None,
            payload: Bytes::from(payload),
            publisher: None,
            response: None,
            asker: None,
        }
    }

    pub(crate) fn stream(&self) -> &str {
        &self.stream
    }

    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    pub(crate) fn timestamp_micros(&self) -> u64 {
        self.timestamp_micros
    }

    pub(crate) fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub(crate) fn with_payload(mut self, payload: Vec<u8>) -> Self {
        self.payload = Bytes::from(payload);
        self
    }

    /// The response at `offset` on the workload's response stream, `None`
    /// for an executor's claim or start. One of a
    /// version or kind this build does not know is [`NeedsOperator`], as for
    /// an output; one that does not decode is poison.
    fn response(
        stream: &str,
        offset: u64,
        timestamp_micros: u64,
        record: &Bytes,
    ) -> anyhow::Result<Option<StepInput>> {
        let response = match response::decode(record) {
            Ok(response::Record::Response { response, .. }) => response,
            // An executor's claim or start answers nothing.
            Ok(response::Record::Claim { .. } | response::Record::Started { .. }) => {
                return Ok(None);
            }
            Err(error) => {
                let detail = format!(
                    "input {offset} on {stream} is not a response record this build reads: {error}"
                );
                return Err(match error {
                    DecodeError::UnknownVersion(_) | DecodeError::UnknownKind(_) => {
                        newer(NeedsOperator::new(OperatorReason::InputUnreadable, detail).into())
                    }
                    _ => poison(detail),
                });
            }
        };
        Ok(Some(StepInput {
            stream: stream.to_owned(),
            offset,
            timestamp_micros,
            key: None,
            payload: Bytes::new(),
            publisher: None,
            response: Some(response),
            asker: None,
        }))
    }

    /// The call at `offset` on the workload's calls stream, `None` for a
    /// holder's claim. A record this build does not know is
    /// [`NeedsOperator`], and one that does not decode poison, as for a
    /// response.
    fn call(
        stream: &str,
        offset: u64,
        timestamp_micros: u64,
        record: &Bytes,
    ) -> anyhow::Result<Option<StepInput>> {
        let copy = match copies::decode(record) {
            Ok(copies::Record::Copy(copy)) => copy,
            Ok(copies::Record::Claim(_)) => return Ok(None),
            Err(error) => {
                let detail = format!(
                    "input {offset} on {stream} is not a calls record this build reads: {error}"
                );
                return Err(match error {
                    DecodeError::UnknownVersion(_) | DecodeError::UnknownKind(_) => {
                        newer(NeedsOperator::new(OperatorReason::InputUnreadable, detail).into())
                    }
                    _ => poison(detail),
                });
            }
        };
        Ok(Some(StepInput {
            stream: stream.to_owned(),
            offset,
            timestamp_micros,
            key: None,
            payload: Bytes::from(copy.call),
            publisher: None,
            response: None,
            asker: Some(copy.asker),
        }))
    }

    /// The response this input carries, when it is the workload's
    /// response stream.
    pub(crate) fn answer(&self) -> Option<&Response> {
        self.response.as_ref()
    }

    /// Whether the input is a response that answers an outstanding request.
    pub(crate) fn answers_outstanding(&self) -> bool {
        self.response
            .as_ref()
            .is_some_and(|response| response.outcome.answers_outstanding())
    }

    /// The input as a worker process is sent it, with the same fields
    /// [`StepInput::as_input`] gives.
    pub(crate) fn to_frame(&self, step_offset: u64) -> felixd_core::worker::Input {
        let input = self.as_input(step_offset);
        felixd_core::worker::Input {
            stream: input.stream.to_owned(),
            incarnation: input.incarnation,
            offset: input.offset,
            step_offset: input.step_offset,
            timestamp_micros: input.timestamp_micros,
            key: input.key.map(<[u8]>::to_vec),
            payload: input.payload.to_vec(),
            publisher: input.publisher.map(str::to_owned),
            response: input.response.cloned(),
            asker: input.asker.map(str::to_owned),
        }
    }

    pub(crate) fn as_input(&self, step_offset: u64) -> Input<'_> {
        Input {
            stream: &self.stream,
            // Specs do not record incarnations yet (#72).
            incarnation: 0,
            offset: self.offset,
            step_offset,
            timestamp_micros: self.timestamp_micros,
            key: self.key.as_deref(),
            payload: &self.payload,
            publisher: self.publisher.as_deref(),
            response: self.response.as_ref(),
            asker: self.asker.as_deref(),
        }
    }
}

/// What a [`Feed`] reads from Felix.
pub(crate) trait StreamPages {
    async fn read_page(
        &self,
        stream: &str,
        from: u64,
        end: u64,
    ) -> Result<(Vec<StreamRecord>, u64)>;
    async fn read_tail(&self, stream: &str) -> Result<u64>;
}

impl StreamPages for Felix {
    async fn read_page(
        &self,
        stream: &str,
        from: u64,
        end: u64,
    ) -> Result<(Vec<StreamRecord>, u64)> {
        Felix::read_page(self, stream, from, end).await
    }

    async fn read_tail(&self, stream: &str) -> Result<u64> {
        Felix::read_tail(self, stream).await
    }
}

/// A workload's steps in order, each at its offset on [`Feed::stream`]: the
/// records of its one input, or of its inputs in merge log order.
pub(crate) struct Feed<'a, R = Felix> {
    felix: &'a R,
    spec: &'a WorkloadSpec,
    stream: String,
    /// Each input, for a workload with a merge log.
    sources: Option<Vec<Source>>,
}

/// One step of a [`Feed`].
pub(crate) struct Step {
    /// The step's offset on the feed's stream, which outputs and snapshots
    /// name.
    pub(crate) at: u64,
    /// What the step is given, `None` for a record that is passed over, or
    /// why the input cannot be read.
    pub(crate) input: Result<Option<StepInput>>,
}

impl<'a, R: StreamPages> Feed<'a, R> {
    pub(crate) fn new(felix: &'a R, id: &str, spec: &'a WorkloadSpec) -> Feed<'a, R> {
        if !spec.merged() {
            return Feed {
                felix,
                spec,
                stream: spec.inputs[0].clone(),
                sources: None,
            };
        }
        let sources = spec.sources().iter().map(|s| Source::new(s)).collect();
        Feed {
            felix,
            spec,
            stream: names::merge_stream(id),
            sources: Some(sources),
        }
    }

    /// The stream whose offsets number the steps: the one input, or the
    /// merge log.
    pub(crate) fn stream(&self) -> &str {
        &self.stream
    }

    /// The steps at offsets `from..end` that one page of the feed's stream
    /// holds, and the offset the next page starts at. A merge log claim is
    /// no step.
    pub(crate) async fn page(&mut self, from: u64, end: u64) -> Result<(Vec<Step>, u64)> {
        let (records, after) = self.felix.read_page(&self.stream, from, end).await?;
        let mut steps = Vec::with_capacity(records.len());
        for record in records {
            let at = record.offset;
            let input = match &mut self.sources {
                None => StepInput::read_record(
                    &self.stream,
                    self.spec.output_read(&self.stream),
                    &record,
                ),
                Some(sources) => match merge::decode(&record.payload) {
                    Ok(merge::Record::Claim { .. }) => continue,
                    Ok(merge::Record::Entry { entry, .. }) => {
                        merged(self.felix, self.spec, sources, &self.stream, at, entry).await?
                    }
                    Err(error) => Err(merge_unreadable(&self.stream, at, error)),
                },
            };
            steps.push(Step { at, input });
        }
        Ok((steps, after))
    }
}

/// The input merge entry `entry`, at `at` on `stream`, names. The outer
/// error is a problem reading Felix.
async fn merged<R: StreamPages>(
    felix: &R,
    spec: &WorkloadSpec,
    sources: &mut [Source],
    stream: &str,
    at: u64,
    entry: merge::Entry,
) -> Result<Result<Option<StepInput>>> {
    let Some(source) = sources.get_mut(usize::from(entry.input)) else {
        return Ok(Err(poison(format!(
            "merge entry {stream}:{at} names {entry}, and the spec has {} inputs",
            sources.len()
        ))));
    };
    let Some(record) = source.record(felix, entry.offset).await? else {
        return Ok(Err(poison(format!(
            "merge entry {stream}:{at} names {}:{}, which holds no such record",
            source.stream, entry.offset
        ))));
    };
    let key = match stream_record_key(&source.stream, entry.offset, &record) {
        Ok(key) => key,
        Err(error) => return Ok(Err(error)),
    };
    Ok(StepInput::read(
        &source.stream,
        spec.output_read(&source.stream),
        entry.offset,
        entry.timestamp_micros,
        record.publisher.as_deref(),
        key,
        &record.payload,
    ))
}

/// A merge log record this build cannot read. One of a version or kind it
/// does not know was written by a newer build: a node of that build may run
/// the workload, and upgrading this node fixes it.
pub(crate) fn merge_unreadable(stream: &str, at: u64, error: DecodeError) -> anyhow::Error {
    let detail = format!("{stream}:{at} is not a merge record this build reads: {error}");
    match error {
        DecodeError::UnknownVersion(_) | DecodeError::UnknownKind(_) => {
            newer(NeedsOperator::new(OperatorReason::InputUnreadable, detail).into())
        }
        _ => poison(detail),
    }
}

/// One input of a merged workload, read forward a page at a time. Merge
/// entries name each input's records in offset order, so the reader only
/// moves forward.
struct Source {
    stream: String,
    /// The offset the next page starts at.
    next: u64,
    /// The input's tail as last read.
    end: u64,
    page: VecDeque<StreamRecord>,
}

impl Source {
    fn new(stream: &str) -> Source {
        Source {
            stream: stream.to_owned(),
            next: 0,
            end: 0,
            page: VecDeque::new(),
        }
    }

    /// The record at `offset`, or `None` when the input holds none there.
    async fn record<R: StreamPages>(
        &mut self,
        felix: &R,
        offset: u64,
    ) -> Result<Option<StreamRecord>> {
        loop {
            while self.page.front().is_some_and(|r| r.offset < offset) {
                self.page.pop_front();
            }
            if let Some(front) = self.page.front() {
                return Ok((front.offset == offset)
                    .then(|| self.page.pop_front())
                    .flatten());
            }
            if self.next > offset {
                return Ok(None);
            }
            self.next = offset;
            if self.next >= self.end {
                self.end = felix.read_tail(&self.stream).await?;
                if self.next >= self.end {
                    return Ok(None);
                }
            }
            let (records, after) = felix.read_page(&self.stream, self.next, self.end).await?;
            self.page.extend(records);
            self.next = after;
        }
    }
}

/// What a step produced, in the order it is written: its outputs, or its
/// one rejection.
pub(crate) fn produced(stepped: Stepped) -> Vec<Produced> {
    match stepped {
        Stepped::Outputs(outputs) => outputs
            .into_iter()
            .map(|o| match o {
                Emit::Record(o) => Produced::Output {
                    name: o.name,
                    key: o.key,
                    payload: o.payload,
                },
                Emit::Request(r) => Produced::Request {
                    kind: r.kind,
                    credential: r.credential,
                    body: r.body,
                    held: r.held,
                    target: r.target,
                    key: r.key,
                },
            })
            .collect(),
        Stepped::Rejected { code, detail } => vec![Produced::Rejection {
            code,
            detail: detail.into_bytes(),
        }],
    }
}

#[cfg(test)]
mod tests;
