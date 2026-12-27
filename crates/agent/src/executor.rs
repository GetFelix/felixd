//! The executor (#71): performs the effect requests of a workload its node
//! holds, and appends each answer to the workload's response stream, which
//! the holder merges into its input like another input stream.
//!
//! It runs beside the holder's steps for as long as the holder runs. Like
//! the merge log, the response stream is fenced: the executor appends a
//! claim before it answers anything, at the tail it reads, once the last
//! record there is from no later epoch, and every append after that is a
//! `publish_if` at the tail it expects. A stale holder's executor is
//! refused once the new claim is on, and stops when it finds a later epoch.
//!
//! Before it performs a request it appends a start for it, and after it
//! the response. On a claim it reads the response stream for the requests
//! already answered and those started and not answered, and answers each of
//! the second `unknown`: an executor began it and was lost, so it may have
//! acted. Then it reads the output stream from the oldest record Felix holds
//! and performs every request with no start, in the order they were
//! written. So each request is performed at most once, and one whose
//! executor was lost is answered `unknown`.
//!
//! A kind safe to perform again ([`RETRY_SAFE`]), as `now` is, gets no
//! start: one whose executor was lost before it answered has no start and no
//! response, so the next executor performs it again and answers it as usual.
//! A start an older build wrote for one is still answered `unknown`.
//!
//! The response stream fences the log, not the world: a holder frozen
//! after its start landed can still act once it wakes. So each request is
//! performed under a [`fencing::Token`], the workload and the holder's epoch,
//! which its target checks, and on a claim, before it answers or performs
//! anything, the executor raises every fenced target the node acts on to
//! its epoch for the workload ([`fencing::Targets::fence`]). A stale holder's request then
//! reaches a target that refuses it.
//!
//! The workload's alarm (#456) is not performed from `.out`: the holder
//! hands the executor the alarm in force, as the fold has it, once it has
//! resumed, and the executor answers the request that set it with a firing
//! once it is due ([`alarm::fires`]), unless the response stream answers it
//! already. A firing that crosses a step that replaced the alarm is passed
//! over by the step, so the executor needs no lock with the holder, and a
//! request for an alarm on `.out` counts as answered as soon as it is read.
//!
//! The holder deletes the head of `.out` no further than the executor has
//! answered ([`Answered`]): a request deleted before it is answered would
//! never be answered, by this holder or the next. It deletes the head of the
//! response stream after it, and only below the starts and responses of
//! requests `.out` no longer holds, so an executor that reads both from their
//! heads neither performs a request again nor misses a start.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use felix_client::ConditionalWrite;
use felixd_core::alarm::{self, Alarm};
use felixd_core::names;
use felixd_core::output::{self, EffectId, OutputHeader, Record, Requested};
use felixd_core::response::{self, Outcome, Response};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::faults;
use crate::felix::Felix;
use crate::lease::Fence;
use crate::metrics::{self, WorkloadMetrics};
use crate::runner::{LostLease, Superseded};

pub mod asking;
pub mod families;
pub mod fencing;
pub mod services;

use fencing::{Fenced, Targets, Token};

/// The current time: `ok` with the executor's clock, in microseconds since
/// the Unix epoch, as 8 bytes big endian. It takes no body and no
/// credential. Each request is answered once with the time it was performed,
/// and a replay reads the recorded answer.
pub const NOW: &str = "felixd:time/now@0.1.0";

/// The kinds this build's executor performs. A node with a fenced test
/// target also performs [`fencing::TEST_ACTUATE`]. A call to another
/// workload (#457) only waits for its answer ([`asking`]), beside the
/// other requests.
pub const SERVED: [&str; 3] = [NOW, alarm::KIND, felixd_core::calls::copies::KIND];

/// The kinds safe to perform again, which the executor performs with no
/// start before them: one whose executor was lost before its answer was
/// written is performed again by the next, never answered `unknown`. A web
/// `get` reads and never writes (#455), wherever it is performed.
pub const RETRY_SAFE: [&str; 3] = [NOW, felixd_core::web::GET, felixd_core::calls::copies::KIND];

/// Whether a request of `kind` is performed with no start, and again when
/// its executor was lost before it answered.
pub fn retry_safe(kind: &str) -> bool {
    RETRY_SAFE.contains(&kind)
}

/// The `error` code for a request of a kind no executor on the node
/// performs.
pub const NOT_SERVED: u32 = 1;
/// The `error` code for a request that names a credential its kind takes
/// none of.
pub const NO_CREDENTIAL: u32 = 2;
/// The `error` code for a request whose result is too large for one
/// response record (#446).
pub const TOO_LARGE: u32 = 3;

/// `response` encoded under `epoch`. An outcome too large for one record is
/// answered `error` [`TOO_LARGE`] instead: a publish of it would fail after
/// the start, and again after every settle that got the same result, so the
/// workload's effects would wait for good.
fn bounded(epoch: u64, response: Response) -> (Vec<u8>, Response) {
    let record = response::encode(epoch, &response);
    if record.len() <= felixd_core::MAX_WRITE_BYTES {
        return (record, response);
    }
    let response = Response {
        request: response.request,
        outcome: Outcome::Error {
            code: TOO_LARGE,
            detail: format!(
                "the result is {} bytes, more than a response record holds ({})",
                record.len(),
                felixd_core::MAX_WRITE_BYTES
            ),
        },
    };
    (response::encode(epoch, &response), response)
}

/// What the holder tells its executor of the workload's alarm (#456).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Watched {
    /// The alarm in force after the last step, once the holder has resumed:
    /// none before, so an alarm a step it has yet to run again replaced is
    /// not fired.
    pub(crate) alarm: Option<Alarm>,
    /// The latest append time the holder has read on the workload's
    /// streams, in microseconds since the Unix epoch.
    pub(crate) newest: u64,
}

/// How long the executor waits before it starts again after an error.
const RETRY: Duration = Duration::from_secs(1);

/// The executor of workload `id`, running until dropped, the task that
/// reads its queue for the metrics, if they are on, and how far it has
/// answered.
pub(crate) struct Executor(JoinHandle<()>, Option<JoinHandle<()>>, Answered);

impl Executor {
    /// How far on `.out` this executor has answered every request.
    pub(crate) fn answered(&self) -> Answered {
        self.2.clone()
    }
}

/// The `.out` offset below which every request is answered, as far as this
/// holder's executor knows: it has read each record there and appended the
/// answer to each request. 0 until its claim on the response stream lands.
/// It only goes up, also over a restart of the executor after an error.
#[derive(Clone, Debug, Default)]
pub(crate) struct Answered(Arc<AtomicU64>);

impl Answered {
    /// The offset below which every request is answered.
    pub(crate) fn below(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    /// Notes that every request below `offset` is answered.
    fn reach(&self, offset: u64) {
        self.0.fetch_max(offset, Ordering::AcqRel);
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        self.0.abort();
        if let Some(sampler) = &self.1 {
            sampler.abort();
        }
    }
}

/// Starts the executor of workload `id`, held under `fence`. It writes with `felix`, the holder's handle. It stops
/// once the lease is lost or a later holder has claimed the response stream
/// or fenced a target, and starts again after any other error. `workload` is
/// where it counts what it does, with metrics on.
pub(crate) fn start(
    felix: Felix,
    id: String,
    fence: Fence,
    workload: Option<Arc<WorkloadMetrics>>,
    alarms: watch::Receiver<Watched>,
) -> Executor {
    let targets = faults::targets(felix.namespace());
    let token = Token {
        domain: format!("{}/{id}", felix.namespace()),
        epoch: fence.epoch(),
    };
    let sampler = workload
        .clone()
        .map(|w| tokio::spawn(sample_queue(felix.clone(), names::output_stream(&id), w)));
    let answered = Answered::default();
    let reached = answered.clone();
    let serving = tokio::spawn(async move {
        let lost = std::sync::Mutex::default();
        loop {
            let serving = Serving {
                felix: &felix,
                id: &id,
                fence: &fence,
                targets: &targets,
                services: services::configured(),
                token: &token,
                alarms: alarms.clone(),
                lost: &lost,
            };
            match serve(&serving, workload.as_deref(), &reached).await {
                Ok(()) => return,
                Err(error) if error.is::<LostLease>() || error.is::<Superseded>() => {
                    tracing::info!(workload = id, %error, "the executor stopped");
                    return;
                }
                Err(error) => {
                    tracing::warn!(
                        workload = id,
                        error = format!("{error:#}"),
                        "the executor failed, starting it again"
                    );
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    });
    Executor(serving, sampler, answered)
}

/// Reads the tail of the output stream now and then, for the executor's
/// queue. A few failed reads in a row drop the queue until one succeeds.
async fn sample_queue(felix: Felix, output: String, workload: Arc<WorkloadMetrics>) {
    let mut failed = 0u32;
    loop {
        match felix.read_tail(&output).await {
            Ok(tail) => {
                workload.effect_tail(tail);
                failed = 0;
            }
            Err(_) => {
                failed += 1;
                if failed >= metrics::FORGET_TAIL_AFTER {
                    workload.forget_effect_tail();
                }
            }
        }
        tokio::time::sleep(metrics::sample_wait()).await;
    }
}

/// What one run of the executor serves under.
struct Serving<'a> {
    felix: &'a Felix,
    id: &'a str,
    fence: &'a Fence,
    targets: &'a Targets,
    /// The node's executor services, if it has any.
    services: Option<&'a services::Services>,
    token: &'a Token,
    /// The holder's word on the workload's alarm.
    alarms: watch::Receiver<Watched>,
    /// How many times in a row each request safe to perform again was lost
    /// with its service, which was reachable each time.
    lost: &'a std::sync::Mutex<HashMap<EffectId, u32>>,
}

/// The longest an alarm waits without looking at the wall clock again.
const LOOK_AGAIN: Duration = Duration::from_secs(60);

/// Waits until the alarm in force is due and returns it with the time to
/// answer. An alarm whose request is `done`, fired or answered already, is
/// not waited for. Dropping it loses nothing.
async fn ringing(
    alarms: &mut watch::Receiver<Watched>,
    done: Option<OutputHeader>,
) -> (Alarm, u64) {
    loop {
        let Watched { alarm, newest } = *alarms.borrow_and_update();
        let Some(alarm) = alarm.filter(|a| Some(a.request) != done) else {
            if alarms.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
            continue;
        };
        let now = services::now_micros();
        if let Some(at) = alarm::fires(alarm.due, now, newest) {
            return (alarm, at);
        }
        // Looked at again at least once a minute: the sleep runs on the
        // monotonic clock, which a step of the wall clock or a suspended
        // machine leaves behind, and the alarm is due by the wall clock.
        let wait = Duration::from_micros(alarm.due - now).min(LOOK_AGAIN);
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            changed = alarms.changed() => {
                if changed.is_err() {
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }
}

async fn serve(
    serving: &Serving<'_>,
    workload: Option<&WorkloadMetrics>,
    answered: &Answered,
) -> Result<()> {
    let Serving {
        felix, id, fence, ..
    } = *serving;
    let stream = names::response_stream(id);
    let mut writer = Writer::claim(serving, &stream, workload).await?;
    // The services fenced under this claim: those of the lost requests it
    // answered, all of them when a lost request's start does not name its
    // kind, and the rest each before the first request of its kinds. So a
    // service that cannot be reached holds only the requests that would
    // reach it.
    let mut fenced: HashSet<PathBuf> = match serving.services {
        Some(services) => writer.fenced.sockets(services),
        None => HashSet::new(),
    };
    let output = names::output_stream(id);
    let from = felix.oldest_held(&output).await?;
    if let Some(w) = workload {
        w.effect_read(from);
    }
    // Nothing below the oldest record Felix holds can be read, so nothing
    // there waits for an answer from this executor.
    answered.reach(from);
    let mut events = felix.subscribe_from(&output, from).await?;
    let mut alarms = serving.alarms.clone();
    // The alarm already fired or answered, so not waited for again.
    let mut done: Option<OutputHeader> = None;
    // The last alarm request read on `.out` and its epoch, so a firing
    // names its request whole when it can. Otherwise it names it by this
    // holder's epoch: a step matches a firing by the request's header.
    let mut last_alarm: Option<(OutputHeader, u64)> = None;
    // Calls to other workloads, waited on beside the rest, by their offset
    // on `.out`. Every request below the first of them is answered.
    let mut waits = tokio::task::JoinSet::new();
    let mut waiting = BTreeSet::new();
    let mut read_to = from;
    loop {
        let event = tokio::select! {
            event = events.next_event() => event?.context("the output stream closed")?,
            (ringing, at) = ringing(&mut alarms, done) => {
                done = Some(ringing.request);
                if writer.answered.iter().any(|r| r.header == ringing.request) {
                    continue;
                }
                let request = EffectId {
                    header: ringing.request,
                    epoch: last_alarm
                        .filter(|(header, _)| *header == ringing.request)
                        .map_or(fence.epoch(), |(_, epoch)| epoch),
                };
                let outcome = Outcome::Fired { at };
                let response = Response { request, outcome };
                writer
                    .append(response::encode(fence.epoch(), &response), request)
                    .await?;
                // For an alarm, the time it took is how late it fired.
                let late = Duration::from_micros(at.saturating_sub(ringing.due));
                metrics::effect(alarm::KIND, &response.outcome, Some(late));
                continue;
            }
            Some(waited) = waits.join_next(), if !waits.is_empty() => {
                let (at, request, kind, began, outcome): (u64, EffectId, String, Instant, Result<Outcome>) =
                    waited.context("waiting for a workload's answer")?;
                let (record, response) = bounded(fence.epoch(), Response { request, outcome: outcome? });
                writer.append(record, request).await?;
                metrics::effect(&kind, &response.outcome, Some(began.elapsed()));
                waiting.remove(&at);
                answered.reach(waiting.first().copied().unwrap_or(read_to).min(read_to));
                continue;
            }
        };
        if let (Some(w), Some(offset)) = (workload, event.offset) {
            w.effect_read(offset + 1);
        }
        // Once the record is dealt with, every request up to it is
        // answered: they are read in order and each is answered before the
        // next is read, but for the calls still waited on.
        let done = event.offset.map(|offset| offset + 1);
        if let Some(next) = done {
            read_to = next;
        }
        let reach = |waiting: &BTreeSet<u64>| {
            if let Some(next) = done {
                answered.reach(waiting.first().copied().unwrap_or(next).min(next));
            }
        };
        let Ok(Record::Request(written, requested)) = output::decode(&event.payload) else {
            reach(&waiting);
            continue;
        };
        let request = EffectId {
            header: written.header,
            epoch: written.epoch,
        };
        // The alarm is answered when it is due, not from here: its request
        // counts as answered once read.
        if requested.kind == alarm::KIND {
            last_alarm = Some((written.header, written.epoch));
            reach(&waiting);
            continue;
        }
        // A request started and not answered was answered on the claim. It
        // is counted now, when its kind is known.
        if writer.answered.contains(&request) {
            if let Some(outcome) = writer.lost.remove(&request) {
                metrics::effect(requested.kind, &outcome, None);
            }
            reach(&waiting);
            continue;
        }
        // A request held at the spec's bound is never performed: it is
        // answered `held` at once, with no start before it.
        if requested.held {
            let response = Response {
                request,
                outcome: Outcome::Held,
            };
            writer
                .append(response::encode(fence.epoch(), &response), request)
                .await?;
            metrics::effect(requested.kind, &response.outcome, None);
            reach(&waiting);
            continue;
        }
        // A call to another workload waits beside the rest (#457).
        if requested.kind == felixd_core::calls::copies::KIND
            && let Some(at) = event.offset
        {
            let ask = asking::Ask::new(request, event.timestamp_micros, &requested);
            let (felix, asker) = (felix.clone(), id.to_owned());
            waiting.insert(at);
            waits.spawn(async move {
                let began = Instant::now();
                let outcome = asking::wait(&felix, &asker, &ask).await;
                (
                    at,
                    ask.request,
                    felixd_core::calls::copies::KIND.to_owned(),
                    began,
                    outcome,
                )
            });
            reach(&waiting);
            continue;
        }
        // A kind of a family this node no longer performs is never answered
        // that no executor performs it: the VM it stands for moved, and the
        // node lets the workload go. The next holder performs it (#382).
        if let Some(services) = serving.services
            && services.family_of(requested.kind).is_some()
        {
            let mut changes = families::changes();
            while !services.serves(requested.kind) {
                tracing::info!(
                    workload = id,
                    kind = requested.kind,
                    "a request waits for its family's service to perform its kind again"
                );
                changes
                    .changed()
                    .await
                    .context("the families' kinds are no longer followed")?;
            }
        }
        faults::before_effect().await;
        // A service is connected to before the start: one that cannot be
        // reached never gets the call, so the executor starts again and
        // answers nothing rather than `unknown`.
        let connection = match serving.services.filter(|s| s.serves(requested.kind)) {
            Some(services) => {
                fence_service(serving, services, requested.kind, &mut fenced).await?;
                Some((
                    services,
                    services.connect(requested.kind).await.with_context(|| {
                        format!("connecting to the service for {}", requested.kind)
                    })?,
                    services.deadline(services::now_micros()),
                ))
            }
            None => None,
        };
        // A kind safe to perform again needs no start: with none, the next
        // executor performs it again if this one is lost before it answers.
        if !retry_safe(requested.kind) {
            // A call to a service names its kind and deadline on the start,
            // once every node that is up reads it, so a later holder knows
            // which service a lost one went to.
            let start = match &connection {
                Some((_, _, deadline)) if writer.service_starts => {
                    response::encode_started_at_service(
                        fence.epoch(),
                        &request,
                        requested.kind,
                        *deadline,
                        requested.key,
                    )
                }
                _ => response::encode_started(fence.epoch(), &request),
            };
            writer.append(start, request).await?;
            faults::after_effect_started();
        }
        let began = Instant::now();
        let outcome = match connection {
            Some((services, stream, deadline)) => match services
                .perform(stream, &requested, serving.token, &request, deadline)
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => lost_again(serving.lost, &request, requested.kind, error)?,
            },
            None => perform(&requested, serving.token, serving.targets, &request),
        };
        faults::after_effect_performed();
        let (record, response) = bounded(fence.epoch(), Response { request, outcome });
        writer.append(record, request).await?;
        metrics::effect(requested.kind, &response.outcome, Some(began.elapsed()));
        reach(&waiting);
    }
}

/// How many times in a row a request safe to perform again may be lost with
/// its service before it is answered `error` [`LOST_AGAIN`] instead of asked
/// again: a service that fails on one call each time would otherwise stop the
/// workload's effects for good.
pub const LOSSES: u32 = 3;

/// The `error` code for a request safe to perform again whose service was
/// lost with it [`LOSSES`] times in a row (#455); the same as a web call's
/// `incomplete`.
pub const LOST_AGAIN: u32 = felixd_core::web::INCOMPLETE;

/// Counts a loss of request `id` with its service: an error, so the executor
/// starts again and asks again, until the [`LOSSES`]th, which is answered.
fn lost_again(
    lost: &std::sync::Mutex<HashMap<EffectId, u32>>,
    id: &EffectId,
    kind: &str,
    error: std::io::Error,
) -> Result<Outcome> {
    let mut lost = lost.lock().unwrap_or_else(|e| e.into_inner());
    let times = lost.entry(*id).or_default();
    *times += 1;
    if *times < LOSSES {
        return Err(anyhow::Error::new(error).context(format!("performing {kind}")));
    }
    lost.remove(id);
    Ok(Outcome::Error {
        code: LOST_AGAIN,
        detail: format!("the service for {kind} was lost with this call {LOSSES} times: {error}"),
    })
}

/// Performs `requested`, the request `id`, under `token`, and returns how
/// it ended. A kind that acts on a target hands the target the token.
pub fn perform(
    requested: &Requested<'_>,
    token: &Token,
    targets: &Targets,
    id: &EffectId,
) -> Outcome {
    match requested.kind {
        NOW if requested.credential.is_some() => Outcome::Error {
            code: NO_CREDENTIAL,
            detail: format!("{NOW} takes no credential"),
        },
        NOW => {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros() as u64;
            Outcome::Ok(now.to_be_bytes().to_vec())
        }
        kind if targets.serves(kind) => {
            let action = format!(
                "{}:{}:{}",
                id.header.input_offset, id.header.index, id.epoch
            );
            targets.act(requested, token, &action)
        }
        kind => Outcome::Error {
            code: NOT_SERVED,
            detail: format!("no executor on this node performs {kind}"),
        },
    }
}

/// Raises every fenced target the node acts on to this holder's epoch for
/// the workload, before its executor answers a lost request `unknown` or performs one: a
/// stale holder that wakes after this has its requests refused there. A
/// target already past the epoch has seen a later holder, so this one is
/// [`Superseded`].
async fn fence_targets(serving: &Serving<'_>, at_claim: &FenceAt) -> Result<()> {
    let fenced = serving
        .targets
        .fence(serving.token)
        .context("fencing the workload's targets")?;
    if let Err(Fenced { at }) = fenced {
        return Err(Superseded(at).into());
    }
    if let Some(services) = serving.services {
        for socket in at_claim.sockets(services) {
            if let Err(Fenced { at }) = services
                .fence_one(&socket, serving.token)
                .await
                .context("fencing the node's executor services")?
            {
                return Err(Superseded(at).into());
            }
        }
    }
    Ok(())
}

/// The services a claim fences before it answers its lost requests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum FenceAt {
    /// Those of these kinds: the kinds the lost requests' starts name.
    Kinds(BTreeSet<String>),
    /// Every one: a lost request's start does not say its kind.
    #[default]
    All,
}

impl FenceAt {
    fn sockets(&self, services: &services::Services) -> HashSet<PathBuf> {
        match self {
            FenceAt::All => services.sockets().into_iter().cloned().collect(),
            FenceAt::Kinds(kinds) => kinds
                .iter()
                .filter_map(|kind| services.socket_of(kind))
                .cloned()
                .collect(),
        }
    }
}

/// Raises the service that performs `kind` to this holder's epoch, unless
/// it was fenced under this claim already. One that cannot be reached is an
/// error: the executor starts again, and performs nothing of that kind.
async fn fence_service(
    serving: &Serving<'_>,
    services: &services::Services,
    kind: &str,
    fenced: &mut HashSet<PathBuf>,
) -> Result<()> {
    let Some(socket) = services.socket_of(kind) else {
        return Ok(());
    };
    if fenced.contains(socket) {
        return Ok(());
    }
    match services
        .fence_one(socket, serving.token)
        .await
        .with_context(|| format!("fencing the service for {kind}"))?
    {
        Ok(()) => {
            fenced.insert(socket.clone());
            Ok(())
        }
        Err(Fenced { at }) => Err(Superseded(at).into()),
    }
}

/// Whether every node that is up reads a start naming its service
/// ([`response::STARTED_AT_SERVICE_READS`]). False when the nodes cannot be
/// read: a start that names nothing is read by every build.
async fn all_read_service_starts(felix: &Felix) -> bool {
    match felix.entries(names::NODES).await {
        Ok(entries) => felixd_core::node::behind(
            entries
                .iter()
                .map(|(id, value)| (id.as_str(), value.as_ref())),
            response::STARTED_AT_SERVICE_READS,
        )
        .is_empty(),
        Err(error) => {
            tracing::debug!(error = %format!("{error:#}"), "could not read nodes; starts name no service");
            false
        }
    }
}

/// The response stream as this holder's executor writes it.
struct Writer<'a> {
    felix: &'a Felix,
    stream: &'a str,
    fence: &'a Fence,
    tail: u64,
    /// The requests a response on the stream answers.
    answered: HashSet<EffectId>,
    /// The requests a start on the stream names, in the order started.
    started: Vec<EffectId>,
    /// The kinds the starts name, for calls to a service written as kind 3.
    started_kinds: HashMap<EffectId, response::ServiceStart>,
    /// The requests this executor answered `unknown` on its claim and has
    /// not counted in the metrics yet, which wait for the request's kind.
    lost: HashMap<EffectId, Outcome>,
    /// The services the claim fenced before it answered its lost requests.
    fenced: FenceAt,
    /// Whether every node that is up reads a start that names its service,
    /// so this executor may write one.
    service_starts: bool,
    workload: Option<&'a WorkloadMetrics>,
}

impl<'a> Writer<'a> {
    /// Claims the stream at its tail, as the merge log is claimed, and reads
    /// what it already answers. A claim of this holder's already last, from
    /// an earlier run under the same lease, is not written again. Once the
    /// claim is on, and before it answers anything, it fences the workload's
    /// targets ([`Writer::fence_targets`]).
    async fn claim(
        serving: &Serving<'a>,
        stream: &'a str,
        workload: Option<&'a WorkloadMetrics>,
    ) -> Result<Writer<'a>> {
        let (felix, fence) = (serving.felix, serving.fence);
        loop {
            if !fence.held().await {
                return Err(LostLease.into());
            }
            let tail = felix.tail(stream).await?;
            let mut writer = Writer {
                felix,
                stream,
                fence,
                tail: 0,
                answered: HashSet::new(),
                started: Vec::new(),
                started_kinds: HashMap::new(),
                lost: HashMap::new(),
                fenced: FenceAt::All,
                service_starts: false,
                workload,
            };
            // The holder deletes the head only below records about requests
            // `.out` no longer holds, which this executor never reads.
            let head = felix.oldest_held(stream).await?;
            let last = writer.read(head, tail).await?;
            if last.is_some_and(|epoch| epoch == fence.epoch()) {
                writer.fenced = writer.to_fence();
                fence_targets(serving, &writer.fenced).await?;
                writer.service_starts = all_read_service_starts(felix).await;
                writer.lost(serving).await?;
                return Ok(writer);
            }
            let claim = response::encode_claim(fence.epoch(), fence.node());
            match felix.publish_if(stream, vec![claim], tail).await? {
                ConditionalWrite::Written { offset } if offset == tail => {
                    writer.tail = tail + 1;
                    writer.fenced = writer.to_fence();
                    fence_targets(serving, &writer.fenced).await?;
                    writer.service_starts = all_read_service_starts(felix).await;
                    writer.lost(serving).await?;
                    return Ok(writer);
                }
                ConditionalWrite::Written { offset } => {
                    anyhow::bail!("{stream} wrote a claim at {offset}, expected {tail}");
                }
                // Read again: the records past the tail decide.
                ConditionalWrite::Refused { .. } => {}
            }
        }
    }

    /// The services to fence before the lost requests, those started and not
    /// answered, are answered: their kinds' services, or every service when a
    /// start does not name its kind.
    fn to_fence(&self) -> FenceAt {
        let mut kinds = BTreeSet::new();
        for request in self.started.iter().filter(|r| !self.answered.contains(r)) {
            match self.started_kinds.get(request) {
                Some(start) => {
                    kinds.insert(start.kind.clone());
                }
                None => return FenceAt::All,
            }
        }
        FenceAt::Kinds(kinds)
    }

    /// Answers each request started and not answered: the executor that
    /// started it was lost, and may have acted. That includes one this
    /// holder's executor started before an error made it start again. A call
    /// to a service whose start names it is settled with that service once
    /// its deadline has passed: `timeout` when the service never started it,
    /// what came of it when it did, and `unknown` when it cannot tell. Any
    /// other is `unknown`, as is one whose service cannot be reached.
    async fn lost(&mut self, serving: &Serving<'_>) -> Result<()> {
        let mut seen = HashSet::new();
        let lost: Vec<EffectId> = self
            .started
            .iter()
            .filter(|request| !self.answered.contains(request) && seen.insert(**request))
            .copied()
            .collect();
        for request in lost {
            let outcome = match (self.started_kinds.get(&request), serving.services) {
                (Some(start), Some(services)) if services.serves(&start.kind) => {
                    match services
                        .settle(
                            &start.kind,
                            serving.token,
                            &request,
                            start.key.as_deref(),
                            start.deadline,
                        )
                        .await
                    {
                        Ok(outcome) => outcome,
                        // `unknown` is true of any lost call, so a service
                        // that cannot settle it holds nothing up.
                        Err(e) => {
                            tracing::warn!(
                                stream = self.stream,
                                request = ?request,
                                kind = start.kind,
                                "could not settle a lost call with its service: {e}"
                            );
                            Outcome::Unknown
                        }
                    }
                }
                _ => Outcome::Unknown,
            };
            tracing::warn!(
                stream = self.stream,
                request = ?request,
                outcome = ?outcome,
                "an effect's executor was lost after it started it"
            );
            let (record, response) = bounded(self.fence.epoch(), Response { request, outcome });
            self.append(record, request).await?;
            self.lost.insert(request, response.outcome);
        }
        Ok(())
    }

    /// Reads the records at `from..end`, noting each request they answer,
    /// moves the tail to `end` and returns the last record's epoch. A later
    /// epoch than this holder's is [`Superseded`].
    async fn read(&mut self, from: u64, end: u64) -> Result<Option<u64>> {
        let mut last = None;
        let mut next = from;
        while next < end {
            let (page, after) = self.felix.read_page(self.stream, next, end).await?;
            for record in page {
                let decoded = response::decode(&record.payload).with_context(|| {
                    format!("{}:{} is not a response record", self.stream, record.offset)
                })?;
                if decoded.epoch() > self.fence.epoch() {
                    return Err(Superseded(decoded.epoch()).into());
                }
                match &decoded {
                    response::Record::Response { response, .. } => {
                        self.answered.insert(response.request);
                    }
                    response::Record::Started {
                        request, service, ..
                    } => {
                        self.started.push(*request);
                        if let Some(service) = service {
                            self.started_kinds.insert(*request, service.clone());
                        }
                    }
                    response::Record::Claim { .. } => {}
                }
                last = Some(decoded.epoch());
            }
            next = after;
        }
        self.tail = end;
        Ok(last)
    }

    /// Counts a response this executor appended.
    fn counted(&self) {
        if let Some(w) = self.workload {
            w.effect_answered();
        }
    }

    /// Appends `record`, a start or a response for `request`, at the tail.
    /// A refused write reads the records past the tail, and is not tried
    /// again if they already hold it: the write landed and its answer was
    /// lost.
    async fn append(&mut self, record: Vec<u8>, request: EffectId) -> Result<()> {
        let (started, kind) = match response::decode(&record) {
            Ok(response::Record::Started { service, .. }) => (true, service),
            _ => (false, None),
        };
        loop {
            if !self.fence.held().await {
                return Err(LostLease.into());
            }
            match self
                .felix
                .publish_if(self.stream, vec![record.clone()], self.tail)
                .await?
            {
                ConditionalWrite::Written { offset } if offset == self.tail => {
                    self.tail += 1;
                    if started {
                        self.started.push(request);
                        if let Some(kind) = kind {
                            self.started_kinds.insert(request, kind);
                        }
                    } else {
                        self.answered.insert(request);
                        self.counted();
                    }
                    return Ok(());
                }
                ConditionalWrite::Written { offset } => {
                    anyhow::bail!("{} wrote at {offset}, expected {}", self.stream, self.tail);
                }
                ConditionalWrite::Refused { tail } => {
                    self.read(self.tail, tail).await?;
                    let landed = if started {
                        self.started.contains(&request)
                    } else {
                        self.answered.contains(&request)
                    };
                    if landed {
                        if !started {
                            self.counted();
                        }
                        return Ok(());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
