//! A workload's alarm (#456): one time it asks to be woken at.
//!
//! A step sets it with a request of [`KIND`] whose body is the time, in
//! microseconds since the Unix epoch as 8 bytes big endian, and clears it
//! with one whose body is empty. Asking again replaces it, and within one
//! step the last request counts. Its holder's executor answers the request
//! that set it once it is due, with [`Outcome::Fired`], which the step reads
//! as `ok` with the time, as `now` answers.
//!
//! The alarm in force is part of the fold: it follows from the inputs alone,
//! so every holder, `check` and replay agree on it. A firing can cross a step
//! that replaces the alarm, so a firing of an alarm that is no longer in
//! force is not stepped ([`passes_over`]), as a claim is not. An alarm is
//! never held and does not count as an outstanding request. A snapshot
//! names the alarm in force, so a restore needs no old output to know it.

use crate::output::OutputHeader;
use crate::response::{Outcome, Response};
use crate::workload::{Emit, Request, Stepped};

/// The kind of the request that sets or clears a workload's alarm.
pub const KIND: &str = "felixd:time/alarm@0.1.0";

/// The record level a build reads a firing ([`Outcome::Fired`]) and a
/// manifest that names an alarm at. A spec that binds [`KIND`] needs it.
pub const READS: u32 = 15;

/// The alarm in force: when it is due, and the request that set it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Alarm {
    /// The header of the request that set it: the step's offset and the
    /// request's place among its outputs. A firing names it.
    pub request: OutputHeader,
    /// When it is due, in microseconds since the Unix epoch.
    pub due: u64,
}

/// Why a request of [`KIND`] breaks the contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Invalid {
    #[error("an alarm's body is a time as 8 bytes, or nothing to clear it")]
    Body,
    #[error("an alarm takes no credential, target or key")]
    Addressed,
}

/// The time a request of [`KIND`] asks to be woken at, or `None` for one
/// that clears the alarm.
pub fn due_of(request: &Request) -> Result<Option<u64>, Invalid> {
    if request.credential.is_some() || request.target.is_some() || request.key.is_some() {
        return Err(Invalid::Addressed);
    }
    match request.body.as_slice() {
        [] => Ok(None),
        body => <[u8; 8]>::try_from(body)
            .map(|due| Some(u64::from_be_bytes(due)))
            .map_err(|_| Invalid::Body),
    }
}

/// Whether `response` is a firing of an alarm other than `alarm`, the one
/// in force: such a firing crossed a step that replaced or cleared it, and
/// is passed over with no step.
pub fn passes_over(alarm: Option<&Alarm>, response: Option<&Response>) -> bool {
    match response {
        Some(Response {
            request,
            outcome: Outcome::Fired { .. },
        }) => alarm.is_none_or(|alarm| alarm.request != request.header),
        _ => false,
    }
}

/// The alarm in force after the step at `at` that read `response` and
/// returned `stepped`, from `alarm`, the one in force before it. The step
/// must not be one [`passes_over`] passes over. A firing it read ends the
/// alarm, and the last request of [`KIND`] it made sets the next one. A
/// request whose body does not read leaves it as it was; the step that made
/// it broke the contract.
pub fn after(
    alarm: Option<Alarm>,
    at: u64,
    response: Option<&Response>,
    stepped: &Stepped,
) -> Option<Alarm> {
    let mut alarm = alarm;
    if response.is_some_and(|r| matches!(r.outcome, Outcome::Fired { .. })) {
        alarm = None;
    }
    let Stepped::Outputs(outputs) = stepped else {
        return alarm;
    };
    for (index, output) in outputs.iter().enumerate() {
        let Emit::Request(request) = output else {
            continue;
        };
        if request.kind != KIND {
            continue;
        }
        if let Ok(due) = due_of(request) {
            alarm = due.map(|due| Alarm {
                request: OutputHeader {
                    input_offset: at,
                    index: index as u32,
                },
                due,
            });
        }
    }
    alarm
}

/// Whether an alarm due at `due` has come due, by the holder's clock `now`
/// or by `newest`, the latest append time the holder has read on the
/// workload's streams, so a holder whose clock is behind still fires once
/// later records arrive. With the time to answer, the later of the two.
pub fn fires(due: u64, now: u64, newest: u64) -> Option<u64> {
    let at = now.max(newest);
    (at >= due).then_some(at)
}

#[cfg(test)]
mod tests;
