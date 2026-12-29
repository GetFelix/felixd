//! Generated from `wit/0.2` to `wit/0.8`, one module per contract version.
//! `step` and `state` differ between them only in `input` and
//! `effect-request`, so everything else is written once and expanded in
//! each. 0.5 adds `settings`, which [`Guest::configure`] calls, and 0.6 puts
//! names in it, in `record-in` and in `effect-request`; 0.7 adds `call`, a
//! call from another workload (#457); 0.8 adds `step-offset` to `input`
//! (#458).

use wasmtime::Store;
use wasmtime::component::{Component, Linker};

use felixd_core::guest_names::{Bound, Given};
use felixd_core::response::{Outcome, Response};

use crate::Input;
use crate::limiter::HostLimits;
use crate::workload::{Emitted, Refused};

macro_rules! contract {
    ($version:ident, $dir:literal, $input:expr, $request:expr) => {
        mod $version {
            use super::*;

            wasmtime::component::bindgen!({
                path: $dir,
                world: "workload",
            });

            use exports::felixd::workload::step as wit;

            pub(super) fn instantiate(
                store: &mut Store<HostLimits>,
                component: &Component,
                linker: &Linker<HostLimits>,
            ) -> wasmtime::Result<Workload> {
                Workload::instantiate(store, component, linker)
            }

            pub(super) fn step(
                guest: &Workload,
                store: &mut Store<HostLimits>,
                input: &Input<'_>,
                name: &str,
            ) -> wasmtime::Result<Result<Vec<Emitted>, Refused>> {
                let place: fn(&Input<'_>, &str, Option<wit::EffectResponse>) -> wit::Input = $input;
                let input = place(input, name, input.response.map(effect_response));
                let stepped = guest.felixd_workload_step().call_step(store, &input)?;
                Ok(stepped
                    .map(|outputs| outputs.into_iter().map(output).collect())
                    .map_err(step_error))
            }

            fn effect_response(response: &Response) -> wit::EffectResponse {
                let id = response.request;
                wit::EffectResponse {
                    request: wit::EffectId {
                        input_offset: id.header.input_offset,
                        index: id.header.index,
                        epoch: id.epoch,
                    },
                    outcome: match &response.outcome {
                        Outcome::Ok(result) => wit::Outcome::Ok(result.clone()),
                        Outcome::Error { code, detail } => wit::Outcome::Error(wit::ErrorCode {
                            code: *code,
                            detail: detail.clone(),
                        }),
                        Outcome::Timeout => wit::Outcome::Timeout,
                        Outcome::Unknown => wit::Outcome::Unknown,
                        // A held request is the workload's own backpressure.
                        Outcome::Backpressure | Outcome::Held => wit::Outcome::Backpressure,
                        // An alarm's firing reads as `now` answers: the time.
                        Outcome::Fired { at } => wit::Outcome::Ok(at.to_be_bytes().to_vec()),
                    },
                }
            }

            fn output(output: wit::Output) -> Emitted {
                match output {
                    wit::Output::Record(addressed) => Emitted::Record {
                        name: addressed.name,
                        key: addressed.key,
                        payload: addressed.payload,
                    },
                    wit::Output::Request(request) => {
                        let asked: fn(wit::EffectRequest) -> Emitted = $request;
                        asked(request)
                    }
                }
            }

            fn step_error(error: wit::StepError) -> Refused {
                match error {
                    wit::StepError::Reject(error) => Refused::Reject {
                        code: error.code,
                        detail: error.detail,
                    },
                    wit::StepError::Poison(reason) => Refused::Poison(reason),
                }
            }

            pub(super) fn snapshot(
                guest: &Workload,
                store: &mut Store<HostLimits>,
            ) -> wasmtime::Result<u32> {
                guest.felixd_workload_state().call_snapshot(store)
            }

            pub(super) fn snapshot_chunk(
                guest: &Workload,
                store: &mut Store<HostLimits>,
                index: u32,
            ) -> wasmtime::Result<Vec<u8>> {
                guest.felixd_workload_state().call_snapshot_chunk(store, index)
            }

            pub(super) fn restore(
                guest: &Workload,
                store: &mut Store<HostLimits>,
                chunks: u32,
            ) -> wasmtime::Result<()> {
                guest.felixd_workload_state().call_restore(store, chunks)
            }

            pub(super) fn restore_chunk(
                guest: &Workload,
                store: &mut Store<HostLimits>,
                index: u32,
                chunk: &[u8],
            ) -> wasmtime::Result<()> {
                guest
                    .felixd_workload_state()
                    .call_restore_chunk(store, index, chunk)
            }

            pub(super) fn inspect(
                guest: &Workload,
                store: &mut Store<HostLimits>,
            ) -> wasmtime::Result<String> {
                guest.felixd_workload_state().call_inspect(store)
            }
        }
    };
}

/// The input of a contract that names the stream it came from.
macro_rules! from_stream {
    ($record_in:expr) => {
        |input, _, response| wit::Input {
            source: wit::Source {
                stream: input.stream.to_owned(),
                incarnation: input.incarnation,
            },
            offset: input.offset,
            timestamp_micros: input.timestamp_micros,
            body: match response {
                Some(response) => wit::InputBody::Response(response),
                None => wit::InputBody::Record($record_in(input)),
            },
        }
    };
}

/// A record with the principal that published it.
macro_rules! published {
    () => {
        |input: &Input<'_>| wit::RecordIn {
            key: input.key.map(<[u8]>::to_vec),
            payload: input.payload.to_vec(),
            publisher: input.publisher.map(str::to_owned),
        }
    };
}

/// A request that names its kind and nothing it acts on.
macro_rules! by_kind {
    () => {
        |request| Emitted::Request {
            kind: request.kind,
            credential: request.credential,
            body: request.body,
            target: None,
            key: None,
        }
    };
}

/// A request that names its kind, its target and its key.
macro_rules! addressed {
    () => {
        |request| Emitted::Request {
            kind: request.kind,
            credential: request.credential,
            body: request.body,
            target: request.target,
            key: request.key,
        }
    };
}

contract!(
    v02,
    "../../wit/0.2",
    from_stream!(|input: &Input<'_>| wit::RecordIn {
        key: input.key.map(<[u8]>::to_vec),
        payload: input.payload.to_vec(),
    }),
    by_kind!()
);

contract!(v03, "../../wit/0.3", from_stream!(published!()), by_kind!());

contract!(
    v04,
    "../../wit/0.4",
    from_stream!(published!()),
    addressed!()
);

contract!(
    v05,
    "../../wit/0.5",
    from_stream!(published!()),
    addressed!()
);

contract!(
    v06,
    "../../wit/0.6",
    |input, name, response| wit::Input {
        offset: input.offset,
        timestamp_micros: input.timestamp_micros,
        body: match response {
            Some(response) => wit::InputBody::Response(response),
            None => wit::InputBody::Record(wit::RecordIn {
                name: name.to_owned(),
                key: input.key.map(<[u8]>::to_vec),
                payload: input.payload.to_vec(),
                publisher: input.publisher.map(str::to_owned),
            }),
        },
    },
    |request| Emitted::Asked {
        name: request.name,
        path: request.path,
        body: request.body,
        key: request.key,
    }
);

contract!(
    v07,
    "../../wit/0.7",
    |input, name, response| wit::Input {
        offset: input.offset,
        timestamp_micros: input.timestamp_micros,
        body: match (response, input.asker) {
            (Some(response), _) => wit::InputBody::Response(response),
            (None, Some(asker)) => wit::InputBody::Call(wit::CallIn {
                asker: asker.to_owned(),
                payload: input.payload.to_vec(),
            }),
            (None, None) => wit::InputBody::Record(wit::RecordIn {
                name: name.to_owned(),
                key: input.key.map(<[u8]>::to_vec),
                payload: input.payload.to_vec(),
                publisher: input.publisher.map(str::to_owned),
            }),
        },
    },
    |request| Emitted::Asked {
        name: request.name,
        path: request.path,
        body: request.body,
        key: request.key,
    }
);

contract!(
    v08,
    "../../wit/0.8",
    |input, name, response| wit::Input {
        offset: input.offset,
        step_offset: input.step_offset,
        timestamp_micros: input.timestamp_micros,
        body: match (response, input.asker) {
            (Some(response), _) => wit::InputBody::Response(response),
            (None, Some(asker)) => wit::InputBody::Call(wit::CallIn {
                asker: asker.to_owned(),
                payload: input.payload.to_vec(),
            }),
            (None, None) => wit::InputBody::Record(wit::RecordIn {
                name: name.to_owned(),
                key: input.key.map(<[u8]>::to_vec),
                payload: input.payload.to_vec(),
                publisher: input.publisher.map(str::to_owned),
            }),
        },
    },
    |request| Emitted::Asked {
        name: request.name,
        path: request.path,
        body: request.body,
        key: request.key,
    }
);

/// The contract version a component implements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Version {
    V02,
    V03,
    V04,
    V05,
    V06,
    V07,
    V08,
}

impl Version {
    /// The version number the interfaces carry.
    pub(crate) const fn number(self) -> &'static str {
        match self {
            Version::V02 => "0.2.0",
            Version::V03 => "0.3.0",
            Version::V04 => "0.4.0",
            Version::V05 => "0.5.0",
            Version::V06 => "0.6.0",
            Version::V07 => "0.7.0",
            Version::V08 => "0.8.0",
        }
    }

    /// The `step` and `state` interfaces a workload of this version exports.
    pub(crate) const fn interfaces(self) -> (&'static str, &'static str) {
        match self {
            Version::V02 => ("felixd:workload/step@0.2.0", "felixd:workload/state@0.2.0"),
            Version::V03 => ("felixd:workload/step@0.3.0", "felixd:workload/state@0.3.0"),
            Version::V04 => ("felixd:workload/step@0.4.0", "felixd:workload/state@0.4.0"),
            Version::V05 => ("felixd:workload/step@0.5.0", "felixd:workload/state@0.5.0"),
            Version::V06 => ("felixd:workload/step@0.6.0", "felixd:workload/state@0.6.0"),
            Version::V07 => ("felixd:workload/step@0.7.0", "felixd:workload/state@0.7.0"),
            Version::V08 => ("felixd:workload/step@0.8.0", "felixd:workload/state@0.8.0"),
        }
    }

    /// The interface a workload of this version takes its settings through,
    /// when it takes any.
    pub(crate) const fn settings(self) -> Option<&'static str> {
        match self {
            Version::V02 | Version::V03 | Version::V04 => None,
            Version::V05 => Some("felixd:workload/settings@0.5.0"),
            Version::V06 => Some("felixd:workload/settings@0.6.0"),
            Version::V07 => Some("felixd:workload/settings@0.7.0"),
            Version::V08 => Some("felixd:workload/settings@0.8.0"),
        }
    }

    /// Whether a workload of this version reads its streams and asks for
    /// effects by name (#454).
    pub(crate) const fn by_name(self) -> bool {
        matches!(self, Version::V06 | Version::V07 | Version::V08)
    }
}

/// An instantiated workload of any version.
pub(crate) enum Guest {
    V02(v02::Workload),
    V03(v03::Workload),
    V04(v04::Workload),
    V05(v05::Workload),
    V06(v06::Workload),
    V07(v07::Workload),
    V08(v08::Workload),
}

impl Guest {
    pub(crate) fn instantiate(
        version: Version,
        store: &mut Store<HostLimits>,
        component: &Component,
        linker: &Linker<HostLimits>,
    ) -> wasmtime::Result<Guest> {
        Ok(match version {
            Version::V02 => Guest::V02(v02::instantiate(store, component, linker)?),
            Version::V03 => Guest::V03(v03::instantiate(store, component, linker)?),
            Version::V04 => Guest::V04(v04::instantiate(store, component, linker)?),
            Version::V05 => Guest::V05(v05::instantiate(store, component, linker)?),
            Version::V06 => Guest::V06(v06::instantiate(store, component, linker)?),
            Version::V07 => Guest::V07(v07::instantiate(store, component, linker)?),
            Version::V08 => Guest::V08(v08::instantiate(store, component, linker)?),
        })
    }

    /// Gives the guest its settings and names. The inner error is the guest's
    /// own, that it cannot use them. A guest of a contract without them is
    /// given none, which the runtime checks before it comes here.
    pub(crate) fn configure(
        &self,
        store: &mut Store<HostLimits>,
        given: &Given,
    ) -> wasmtime::Result<Result<(), String>> {
        let settings = given.settings.iter();
        match self {
            Guest::V02(_) | Guest::V03(_) | Guest::V04(_) => Ok(Ok(())),
            Guest::V05(guest) => {
                use v05::exports::felixd::workload::settings as wit;
                let settings: Vec<_> = settings
                    .map(|(name, value)| wit::Setting {
                        name: name.to_owned(),
                        value: value.to_owned(),
                    })
                    .collect();
                guest
                    .felixd_workload_settings()
                    .call_configure(store, &settings)
            }
            Guest::V06(guest) => {
                use v06::exports::felixd::workload::settings as wit;
                let settings: Vec<_> = settings
                    .map(|(name, value)| wit::Setting {
                        name: name.to_owned(),
                        value: value.to_owned(),
                    })
                    .collect();
                let names: Vec<_> = given
                    .names
                    .iter()
                    .map(|(name, binding)| wit::Name {
                        name: name.to_owned(),
                        use_: match binding.to {
                            Bound::Read(_) => wit::Binding::Read,
                            Bound::Ask(_) => wit::Binding::Ask,
                        },
                    })
                    .collect();
                guest
                    .felixd_workload_settings()
                    .call_configure(store, &names, &settings)
            }
            Guest::V07(guest) => {
                use v07::exports::felixd::workload::settings as wit;
                let settings: Vec<_> = settings
                    .map(|(name, value)| wit::Setting {
                        name: name.to_owned(),
                        value: value.to_owned(),
                    })
                    .collect();
                let names: Vec<_> = given
                    .names
                    .iter()
                    .map(|(name, binding)| wit::Name {
                        name: name.to_owned(),
                        use_: match binding.to {
                            Bound::Read(_) => wit::Binding::Read,
                            Bound::Ask(_) => wit::Binding::Ask,
                        },
                    })
                    .collect();
                guest
                    .felixd_workload_settings()
                    .call_configure(store, &names, &settings)
            }
            Guest::V08(guest) => {
                use v08::exports::felixd::workload::settings as wit;
                let settings: Vec<_> = settings
                    .map(|(name, value)| wit::Setting {
                        name: name.to_owned(),
                        value: value.to_owned(),
                    })
                    .collect();
                let names: Vec<_> = given
                    .names
                    .iter()
                    .map(|(name, binding)| wit::Name {
                        name: name.to_owned(),
                        use_: match binding.to {
                            Bound::Read(_) => wit::Binding::Read,
                            Bound::Ask(_) => wit::Binding::Ask,
                        },
                    })
                    .collect();
                guest
                    .felixd_workload_settings()
                    .call_configure(store, &names, &settings)
            }
        }
    }

    /// `name` is the workload's own for the stream `input` came from, and
    /// empty for an answer and for a contract without names.
    pub(crate) fn step(
        &self,
        store: &mut Store<HostLimits>,
        input: &Input<'_>,
        name: &str,
    ) -> wasmtime::Result<Result<Vec<Emitted>, Refused>> {
        // A call from another workload (#457) is given only to a workload
        // that can tell it from a record; an older one passes it over.
        if input.asker.is_some() && !matches!(self, Guest::V07(_) | Guest::V08(_)) {
            return Ok(Ok(Vec::new()));
        }
        match self {
            Guest::V02(guest) => v02::step(guest, store, input, name),
            Guest::V03(guest) => v03::step(guest, store, input, name),
            Guest::V04(guest) => v04::step(guest, store, input, name),
            Guest::V05(guest) => v05::step(guest, store, input, name),
            Guest::V06(guest) => v06::step(guest, store, input, name),
            Guest::V07(guest) => v07::step(guest, store, input, name),
            Guest::V08(guest) => v08::step(guest, store, input, name),
        }
    }

    pub(crate) fn snapshot(&self, store: &mut Store<HostLimits>) -> wasmtime::Result<u32> {
        match self {
            Guest::V02(guest) => v02::snapshot(guest, store),
            Guest::V03(guest) => v03::snapshot(guest, store),
            Guest::V04(guest) => v04::snapshot(guest, store),
            Guest::V05(guest) => v05::snapshot(guest, store),
            Guest::V06(guest) => v06::snapshot(guest, store),
            Guest::V07(guest) => v07::snapshot(guest, store),
            Guest::V08(guest) => v08::snapshot(guest, store),
        }
    }

    pub(crate) fn snapshot_chunk(
        &self,
        store: &mut Store<HostLimits>,
        index: u32,
    ) -> wasmtime::Result<Vec<u8>> {
        match self {
            Guest::V02(guest) => v02::snapshot_chunk(guest, store, index),
            Guest::V03(guest) => v03::snapshot_chunk(guest, store, index),
            Guest::V04(guest) => v04::snapshot_chunk(guest, store, index),
            Guest::V05(guest) => v05::snapshot_chunk(guest, store, index),
            Guest::V06(guest) => v06::snapshot_chunk(guest, store, index),
            Guest::V07(guest) => v07::snapshot_chunk(guest, store, index),
            Guest::V08(guest) => v08::snapshot_chunk(guest, store, index),
        }
    }

    pub(crate) fn restore(
        &self,
        store: &mut Store<HostLimits>,
        chunks: u32,
    ) -> wasmtime::Result<()> {
        match self {
            Guest::V02(guest) => v02::restore(guest, store, chunks),
            Guest::V03(guest) => v03::restore(guest, store, chunks),
            Guest::V04(guest) => v04::restore(guest, store, chunks),
            Guest::V05(guest) => v05::restore(guest, store, chunks),
            Guest::V06(guest) => v06::restore(guest, store, chunks),
            Guest::V07(guest) => v07::restore(guest, store, chunks),
            Guest::V08(guest) => v08::restore(guest, store, chunks),
        }
    }

    pub(crate) fn restore_chunk(
        &self,
        store: &mut Store<HostLimits>,
        index: u32,
        chunk: &[u8],
    ) -> wasmtime::Result<()> {
        match self {
            Guest::V02(guest) => v02::restore_chunk(guest, store, index, chunk),
            Guest::V03(guest) => v03::restore_chunk(guest, store, index, chunk),
            Guest::V04(guest) => v04::restore_chunk(guest, store, index, chunk),
            Guest::V05(guest) => v05::restore_chunk(guest, store, index, chunk),
            Guest::V06(guest) => v06::restore_chunk(guest, store, index, chunk),
            Guest::V07(guest) => v07::restore_chunk(guest, store, index, chunk),
            Guest::V08(guest) => v08::restore_chunk(guest, store, index, chunk),
        }
    }

    pub(crate) fn inspect(&self, store: &mut Store<HostLimits>) -> wasmtime::Result<String> {
        match self {
            Guest::V02(guest) => v02::inspect(guest, store),
            Guest::V03(guest) => v03::inspect(guest, store),
            Guest::V04(guest) => v04::inspect(guest, store),
            Guest::V05(guest) => v05::inspect(guest, store),
            Guest::V06(guest) => v06::inspect(guest, store),
            Guest::V07(guest) => v07::inspect(guest, store),
            Guest::V08(guest) => v08::inspect(guest, store),
        }
    }
}
