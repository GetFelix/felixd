//! Declarative WIT export macro for `felixd-sdk` workloads (#458).
//!
//! [`export_service!`] generates the `wit-bindgen` glue, `felixd.snapshot`
//! layout section, shard-settings wiring, and `step`/`state`/`settings`
//! exports for any [`crate::Service`] implementation.

/// Exports a [`crate::Service`] implementation as a felixd WebAssembly
/// component.
///
/// # Forms
///
/// - **Contract 0.8 (default — timers, workload calls, named effects, sharding):**
///   ```ignore
///   felixd_sdk::export_service!(MyService, wit = "../../wit/0.8");
///   ```
///   Maps `felixd_sdk::NOW` (`felixd:time/now@0.1.0`) to the bound guest name
///   `"now"`, `felixd_sdk::ALARM` (`felixd:time/alarm@0.1.0`) to `"alarm"`,
///   and forwards all other effect names directly. Parses optional `shard` and
///   `shards` settings into [`crate::ShardConfig`] and preserves them across
///   `restore`.
///
/// - **Contract 0.5 (legacy — raw effect kinds without `--names`):**
///   ```ignore
///   felixd_sdk::export_service!(Account, contract = "0.5", wit = "../../wit/0.5");
///   ```
#[macro_export]
macro_rules! export_service {
    ($service:ty, wit = $wit:literal $(,)?) => {
        wit_bindgen::generate!({
            path: $wit,
            world: "workload",
        });

        #[used]
        #[unsafe(link_section = "felixd.snapshot")]
        static __FELIXD_SDK_SNAPSHOT_LAYOUT: [u8; 25] = *br#"{"format":"felixd-sdk.1"}"#;

        ::std::thread_local! {
            static __FELIXD_SDK_WORKLOAD: ::std::cell::RefCell<$crate::Workload<$service>> =
                ::std::cell::RefCell::new($crate::Workload::default());
            static __FELIXD_SDK_SHARD: ::std::cell::Cell<::std::option::Option<$crate::ShardConfig>> =
                const { ::std::cell::Cell::new(::std::option::Option::None) };
            static __FELIXD_SDK_SNAPSHOT: ::std::cell::RefCell<::std::vec::Vec<::std::vec::Vec<u8>>> =
                const { ::std::cell::RefCell::new(::std::vec::Vec::new()) };
            static __FELIXD_SDK_RESTORING: ::std::cell::RefCell<(::std::vec::Vec<::std::vec::Vec<u8>>, u32)> =
                const { ::std::cell::RefCell::new((::std::vec::Vec::new(), 0)) };
        }

        struct __FelixdSdkComponent;

        impl exports::felixd::workload::settings::Guest for __FelixdSdkComponent {
            fn configure(
                _names: ::std::vec::Vec<exports::felixd::workload::settings::Name>,
                settings: ::std::vec::Vec<exports::felixd::workload::settings::Setting>,
            ) -> ::std::result::Result<(), ::std::string::String> {
                for setting in &settings {
                    if setting.name != "shard" && setting.name != "shards" {
                        return ::std::result::Result::Err(::std::format!(
                            "unknown setting: {}",
                            setting.name
                        ));
                    }
                }
                let shard = $crate::ShardConfig::from_settings(
                    settings
                        .iter()
                        .map(|s| (s.name.as_str(), s.value.as_str())),
                )?;
                __FELIXD_SDK_SHARD.set(shard);
                __FELIXD_SDK_WORKLOAD.with_borrow_mut(|w| w.set_shard(shard));
                ::std::result::Result::Ok(())
            }
        }

        impl exports::felixd::workload::step::Guest for __FelixdSdkComponent {
            fn step(
                input: exports::felixd::workload::step::Input,
            ) -> ::std::result::Result<
                ::std::vec::Vec<exports::felixd::workload::step::Output>,
                exports::felixd::workload::step::StepError,
            > {
                use exports::felixd::workload::step::{
                    Addressed, EffectRequest, ErrorCode, InputBody, Outcome as WitOutcome, Output,
                    StepError,
                };

                let map_outcome = |outcome: &WitOutcome| -> $crate::Outcome {
                    match outcome {
                        WitOutcome::Ok(bytes) => $crate::Outcome::Ok(bytes.clone()),
                        WitOutcome::Error(error) => $crate::Outcome::Error {
                            code: error.code,
                            detail: error.detail.clone(),
                        },
                        WitOutcome::Timeout => $crate::Outcome::Timeout,
                        WitOutcome::Unknown => $crate::Outcome::Unknown,
                        WitOutcome::Backpressure => $crate::Outcome::Backpressure,
                    }
                };

                let map_output = |out: $crate::Out| -> Output {
                    match out {
                        $crate::Out::Answer { name, key, payload } => Output::Record(Addressed {
                            name,
                            key: ::std::option::Option::Some(key),
                            payload,
                        }),
                        $crate::Out::Request(asked) => {
                            let name = if asked.kind == $crate::NOW {
                                "now".to_owned()
                            } else if asked.kind == $crate::ALARM {
                                "alarm".to_owned()
                            } else {
                                asked.kind
                            };
                            Output::Request(EffectRequest {
                                name,
                                path: ::std::option::Option::None,
                                key: ::std::option::Option::None,
                                body: asked.body,
                            })
                        }
                    }
                };

                let stepped = __FELIXD_SDK_WORKLOAD.with_borrow_mut(|w| match &input.body {
                    InputBody::Record(record) => w.step_at(
                        input.step_offset,
                        $crate::Input::Record {
                            key: record.key.as_deref(),
                            payload: &record.payload,
                            publisher: record.publisher.as_deref(),
                            appended: input.timestamp_micros,
                        },
                    ),
                    InputBody::Response(response) => w.step_at(
                        input.step_offset,
                        $crate::Input::Response {
                            input_offset: ::std::option::Option::Some(
                                response.request.input_offset,
                            ),
                            index: response.request.index,
                            outcome: map_outcome(&response.outcome),
                        },
                    ),
                    InputBody::Call(call) => w.step_at(
                        input.step_offset,
                        $crate::Input::Call {
                            asker: &call.asker,
                            payload: &call.payload,
                            appended: input.timestamp_micros,
                        },
                    ),
                });

                match stepped {
                    $crate::Stepped::Outputs(outs) => {
                        ::std::result::Result::Ok(outs.into_iter().map(map_output).collect())
                    }
                    $crate::Stepped::Rejected($crate::Refused { code, detail }) => {
                        ::std::result::Result::Err(StepError::Reject(ErrorCode { code, detail }))
                    }
                    $crate::Stepped::Poison(reason) => {
                        ::std::result::Result::Err(StepError::Poison(reason))
                    }
                }
            }
        }

        impl exports::felixd::workload::state::Guest for __FelixdSdkComponent {
            fn snapshot() -> u32 {
                let chunks = __FELIXD_SDK_WORKLOAD.with_borrow_mut($crate::Workload::snapshot);
                let count = chunks.len() as u32;
                __FELIXD_SDK_SNAPSHOT.set(chunks);
                count
            }

            fn snapshot_chunk(index: u32) -> ::std::vec::Vec<u8> {
                __FELIXD_SDK_SNAPSHOT
                    .with_borrow_mut(|chunks| ::std::mem::take(&mut chunks[index as usize]))
            }

            fn restore(chunks: u32) {
                __FELIXD_SDK_RESTORING.set((::std::vec::Vec::new(), chunks));
                if chunks == 0 {
                    let mut workload = $crate::Workload::default();
                    workload.set_shard(__FELIXD_SDK_SHARD.get());
                    __FELIXD_SDK_WORKLOAD.set(workload);
                }
            }

            fn restore_chunk(index: u32, chunk: ::std::vec::Vec<u8>) {
                let done = __FELIXD_SDK_RESTORING.with_borrow_mut(|(given, count)| {
                    given.push(chunk);
                    index + 1 == *count
                });
                if done {
                    let (chunks, _) = __FELIXD_SDK_RESTORING.take();
                    let mut restored = $crate::Workload::restore(
                        chunks.iter().map(::std::vec::Vec::as_slice),
                    )
                    .unwrap_or_else(|e| ::std::panic!("the snapshot does not restore: {e}"));
                    restored.set_shard(__FELIXD_SDK_SHARD.get());
                    __FELIXD_SDK_WORKLOAD.set(restored);
                }
            }

            fn inspect() -> ::std::string::String {
                __FELIXD_SDK_WORKLOAD.with_borrow($crate::Workload::inspect)
            }
        }

        export!(__FelixdSdkComponent);
    };

    ($service:ty, contract = "0.5", wit = $wit:literal $(,)?) => {
        wit_bindgen::generate!({
            path: $wit,
            world: "workload",
        });

        #[used]
        #[unsafe(link_section = "felixd.snapshot")]
        static __FELIXD_SDK_SNAPSHOT_LAYOUT: [u8; 25] = *br#"{"format":"felixd-sdk.1"}"#;

        ::std::thread_local! {
            static __FELIXD_SDK_WORKLOAD: ::std::cell::RefCell<$crate::Workload<$service>> =
                ::std::cell::RefCell::new($crate::Workload::default());
            static __FELIXD_SDK_SHARD: ::std::cell::Cell<::std::option::Option<$crate::ShardConfig>> =
                const { ::std::cell::Cell::new(::std::option::Option::None) };
            static __FELIXD_SDK_SNAPSHOT: ::std::cell::RefCell<::std::vec::Vec<::std::vec::Vec<u8>>> =
                const { ::std::cell::RefCell::new(::std::vec::Vec::new()) };
            static __FELIXD_SDK_RESTORING: ::std::cell::RefCell<(::std::vec::Vec<::std::vec::Vec<u8>>, u32)> =
                const { ::std::cell::RefCell::new((::std::vec::Vec::new(), 0)) };
        }

        struct __FelixdSdkComponent;

        impl exports::felixd::workload::settings::Guest for __FelixdSdkComponent {
            fn configure(
                settings: ::std::vec::Vec<exports::felixd::workload::settings::Setting>,
            ) -> ::std::result::Result<(), ::std::string::String> {
                for setting in &settings {
                    if setting.name != "shard" && setting.name != "shards" {
                        return ::std::result::Result::Err(::std::format!(
                            "unknown setting: {}",
                            setting.name
                        ));
                    }
                }
                let shard = $crate::ShardConfig::from_settings(
                    settings
                        .iter()
                        .map(|s| (s.name.as_str(), s.value.as_str())),
                )?;
                __FELIXD_SDK_SHARD.set(shard);
                __FELIXD_SDK_WORKLOAD.with_borrow_mut(|w| w.set_shard(shard));
                ::std::result::Result::Ok(())
            }
        }

        impl exports::felixd::workload::step::Guest for __FelixdSdkComponent {
            fn step(
                input: exports::felixd::workload::step::Input,
            ) -> ::std::result::Result<
                ::std::vec::Vec<exports::felixd::workload::step::Output>,
                exports::felixd::workload::step::StepError,
            > {
                use exports::felixd::workload::step::{
                    Addressed, EffectRequest, ErrorCode, InputBody, Outcome as WitOutcome, Output,
                    StepError,
                };

                let map_outcome = |outcome: &WitOutcome| -> $crate::Outcome {
                    match outcome {
                        WitOutcome::Ok(bytes) => $crate::Outcome::Ok(bytes.clone()),
                        WitOutcome::Error(error) => $crate::Outcome::Error {
                            code: error.code,
                            detail: error.detail.clone(),
                        },
                        WitOutcome::Timeout => $crate::Outcome::Timeout,
                        WitOutcome::Unknown => $crate::Outcome::Unknown,
                        WitOutcome::Backpressure => $crate::Outcome::Backpressure,
                    }
                };

                let map_output = |out: $crate::Out| -> Output {
                    match out {
                        $crate::Out::Answer { name, key, payload } => Output::Record(Addressed {
                            name,
                            key: ::std::option::Option::Some(key),
                            payload,
                        }),
                        $crate::Out::Request(asked) => Output::Request(EffectRequest {
                            kind: asked.kind,
                            credential: ::std::option::Option::None,
                            target: ::std::option::Option::None,
                            key: ::std::option::Option::None,
                            body: asked.body,
                        }),
                    }
                };

                let stepped = __FELIXD_SDK_WORKLOAD.with_borrow_mut(|w| match &input.body {
                    InputBody::Record(record) => w.step($crate::Input::Record {
                        key: record.key.as_deref(),
                        payload: &record.payload,
                        publisher: record.publisher.as_deref(),
                        appended: input.timestamp_micros,
                    }),
                    InputBody::Response(response) => w.step($crate::Input::Response {
                        input_offset: ::std::option::Option::None,
                        index: response.request.index,
                        outcome: map_outcome(&response.outcome),
                    }),
                });

                match stepped {
                    $crate::Stepped::Outputs(outs) => {
                        ::std::result::Result::Ok(outs.into_iter().map(map_output).collect())
                    }
                    $crate::Stepped::Rejected($crate::Refused { code, detail }) => {
                        ::std::result::Result::Err(StepError::Reject(ErrorCode { code, detail }))
                    }
                    $crate::Stepped::Poison(reason) => {
                        ::std::result::Result::Err(StepError::Poison(reason))
                    }
                }
            }
        }

        impl exports::felixd::workload::state::Guest for __FelixdSdkComponent {
            fn snapshot() -> u32 {
                let chunks = __FELIXD_SDK_WORKLOAD.with_borrow_mut($crate::Workload::snapshot);
                let count = chunks.len() as u32;
                __FELIXD_SDK_SNAPSHOT.set(chunks);
                count
            }

            fn snapshot_chunk(index: u32) -> ::std::vec::Vec<u8> {
                __FELIXD_SDK_SNAPSHOT
                    .with_borrow_mut(|chunks| ::std::mem::take(&mut chunks[index as usize]))
            }

            fn restore(chunks: u32) {
                __FELIXD_SDK_RESTORING.set((::std::vec::Vec::new(), chunks));
                if chunks == 0 {
                    let mut workload = $crate::Workload::default();
                    workload.set_shard(__FELIXD_SDK_SHARD.get());
                    __FELIXD_SDK_WORKLOAD.set(workload);
                }
            }

            fn restore_chunk(index: u32, chunk: ::std::vec::Vec<u8>) {
                let done = __FELIXD_SDK_RESTORING.with_borrow_mut(|(given, count)| {
                    given.push(chunk);
                    index + 1 == *count
                });
                if done {
                    let (chunks, _) = __FELIXD_SDK_RESTORING.take();
                    let mut restored = $crate::Workload::restore(
                        chunks.iter().map(::std::vec::Vec::as_slice),
                    )
                    .unwrap_or_else(|e| ::std::panic!("the snapshot does not restore: {e}"));
                    restored.set_shard(__FELIXD_SDK_SHARD.get());
                    __FELIXD_SDK_WORKLOAD.set(restored);
                }
            }

            fn inspect() -> ::std::string::String {
                __FELIXD_SDK_WORKLOAD.with_borrow($crate::Workload::inspect)
            }
        }

        export!(__FelixdSdkComponent);
    };
}
