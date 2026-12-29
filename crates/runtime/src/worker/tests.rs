use std::thread::JoinHandle;

use crate::{Emit, Stepped};
use felixd_core::spec::RunsUnder;
use felixd_core::worker::{InFlight, Input, Kind};

use super::*;

/// A worker serving one end of a socket pair on a thread, and the other end
/// to drive it with.
struct Driver {
    channel: UnixStream,
    next: u64,
    serving: Option<JoinHandle<Result<()>>>,
}

impl Driver {
    fn start() -> Driver {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let serving = thread::spawn(move || serve(theirs));
        let mut driver = Driver {
            channel: ours,
            next: 0,
            serving: Some(serving),
        };
        let ready = driver.call(Call::Hello {
            abi: crate::abi(),
            build: build_id(),
            threads: 2,
        });
        worker::check_ready(&ready, &crate::abi(), &build_id()).unwrap();
        driver
    }

    fn send(&mut self, call: u64, frame: &Call) {
        self.channel
            .write_all(&worker::encode_call(call, frame).unwrap())
            .unwrap();
    }

    /// Sends `frame` and reads its answer as the agent does.
    fn call(&mut self, frame: Call) -> Answer {
        let id = self.next;
        self.next += 1;
        self.send(id, &frame);
        self.answer(id, frame.kind())
    }

    fn answer(&mut self, id: u64, kind: Kind) -> Answer {
        let mut in_flight = InFlight::new();
        in_flight.sent(id, kind);
        let mut head = [0; HEADER_BYTES];
        self.channel.read_exact(&mut head).unwrap();
        let header = Header::read(&head).unwrap();
        assert_eq!(header.call, id);
        let call = in_flight.admit(&header).unwrap();
        let mut body = vec![0; header.body];
        self.channel.read_exact(&mut body).unwrap();
        let answer = worker::decode_answer(&header, body).unwrap();
        worker::check_answer(call, &answer).unwrap();
        answer
    }

    /// Closes the channel and returns how the worker ended.
    fn close(mut self) -> Result<()> {
        self.channel.shutdown(std::net::Shutdown::Both).unwrap();
        self.serving.take().unwrap().join().unwrap()
    }
}

fn compiled(driver: &mut Driver, name: &str) -> String {
    let bytes = felixd_testkit::workload(name);
    let module = felixd_core::module::hash(&bytes);
    let answer = driver.call(Call::Compile {
        module: module.clone(),
        bytes,
    });
    assert!(matches!(answer, Answer::Compiled { .. }), "{answer:?}");
    module
}

fn instance(driver: &mut Driver, module: &str, id: u64) {
    let answer = driver.call(Call::Instantiate {
        given: Default::default(),
        instance: id,
        module: module.to_owned(),
        under: RunsUnder::default(),
    });
    assert_eq!(answer, Answer::Instantiated);
}

fn input(offset: u64, payload: &[u8]) -> Input {
    Input {
        stream: "in".to_owned(),
        incarnation: 0,
        offset,
        step_offset: offset,
        timestamp_micros: 1_000 * offset,
        key: None,
        payload: payload.to_vec(),
        publisher: None,
        response: None,
        asker: None,
    }
}

fn step(driver: &mut Driver, id: u64, offset: u64, payload: &[u8]) -> Answer {
    driver.call(Call::Step {
        instance: id,
        input: input(offset, payload),
    })
}

fn pull(driver: &mut Driver, id: u64) -> Vec<Vec<u8>> {
    assert_eq!(driver.call(Call::Snapshot { instance: id }), Answer::Done);
    let mut chunks = Vec::new();
    loop {
        match driver.call(Call::NextChunk { instance: id }) {
            Answer::Chunk(chunk) => chunks.push(chunk),
            Answer::ChunksDone => return chunks,
            other => panic!("{other:?}"),
        }
    }
}

/// An agent that is done closes the channel while the worker may still have an
/// answer to give, which is no fault to log.
#[test]
fn an_answer_to_an_agent_that_has_gone_is_told_from_one_that_cannot_be_written() {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let ready = Answer::Ready {
        abi: crate::abi(),
        build: build_id(),
        sandbox: Sandbox::default(),
    };
    let writer = Mutex::new(ours);
    send(&writer, 0, &ready).unwrap();
    drop(theirs);
    assert!(closed(&send(&writer, 1, &ready).unwrap_err()));
    assert!(!closed(&anyhow::anyhow!("an answer too large")));
}

#[test]
fn a_worker_steps_snapshots_and_restores_as_the_runtime_does() {
    let mut driver = Driver::start();
    let module = compiled(&mut driver, "counter");
    instance(&mut driver, &module, 1);
    for offset in 0..3 {
        let answer = step(&mut driver, 1, offset, b"1");
        let Answer::Stepped(step) = answer else {
            panic!("{answer:?}");
        };
        assert!(
            matches!(&step.stepped, Stepped::Outputs(o) if o.iter().all(|o| matches!(o, Emit::Record(_))))
        );
        assert!(step.step_fuel > 0);
    }
    let chunks = pull(&mut driver, 1);
    // The same steps in process give the same state, chunk for chunk.
    let runtime = Runtime::new().unwrap();
    let mut local = runtime
        .load(&felixd_testkit::workload("counter"), Default::default())
        .unwrap();
    for offset in 0..3 {
        let i = input(offset, b"1");
        local
            .step(crate::Input {
                stream: &i.stream,
                incarnation: 0,
                offset,
                step_offset: offset,
                timestamp_micros: i.timestamp_micros,
                key: None,
                payload: &i.payload,
                publisher: None,
                response: None,
                asker: None,
            })
            .unwrap();
    }
    assert_eq!(chunks, local.snapshot().unwrap());
    // Restored into another instance, the state reads the same.
    instance(&mut driver, &module, 2);
    let id = driver.next;
    driver.next += 1;
    driver.send(
        id,
        &Call::Restore {
            instance: 2,
            chunks: chunks.len() as u32,
        },
    );
    for chunk in &chunks {
        driver.send(id, &Call::RestoreChunk(chunk.clone()));
    }
    assert_eq!(driver.answer(id, Kind::Restore), Answer::Done);
    let first = driver.call(Call::Inspect { instance: 1 });
    let second = driver.call(Call::Inspect { instance: 2 });
    assert_eq!(first, second);
    assert_eq!(first, Answer::Inspected(local.inspect().unwrap()));
    assert_eq!(driver.call(Call::Drop { instance: 1 }), Answer::Done);
    // A drop of an instance it no longer has changes nothing.
    assert_eq!(driver.call(Call::Drop { instance: 1 }), Answer::Done);
    driver.close().unwrap();
}

#[test]
fn a_step_whose_records_do_not_fit_is_answered_with_their_size() {
    let mut driver = Driver::start();
    let module = compiled(&mut driver, "faulty");
    instance(&mut driver, &module, 1);
    let answer = step(&mut driver, 1, 0, b"huge");
    let Answer::TooMuchOutput { bytes, .. } = answer else {
        panic!("{answer:?}");
    };
    assert!(bytes > MAX_WRITE_BYTES as u64);
    // The workload carries on.
    assert!(matches!(step(&mut driver, 1, 1, b"x"), Answer::Stepped(_)));
    driver.close().unwrap();
}

#[test]
fn failures_and_refused_modules_come_back_as_answers() {
    let mut driver = Driver::start();
    let module = compiled(&mut driver, "faulty");
    instance(&mut driver, &module, 1);
    assert!(matches!(
        step(&mut driver, 1, 0, b"trap"),
        Answer::Failed(WorkloadError::Failed(Failure {
            kind: FailureKind::Trap,
            ..
        }))
    ));
    let answer = driver.call(Call::Compile {
        module: felixd_core::module::hash(b"not wasm"),
        bytes: b"not wasm".to_vec(),
    });
    assert!(matches!(answer, Answer::NotLoaded(_)), "{answer:?}");
    let answer = driver.call(Call::Instantiate {
        given: Default::default(),
        instance: 2,
        module: "0".repeat(64),
        under: RunsUnder::default(),
    });
    assert!(matches!(answer, Answer::NotLoaded(_)), "{answer:?}");
    driver.close().unwrap();
}

#[test]
fn a_worker_gives_an_instance_its_settings_or_says_why_not() {
    let given = |pairs: &[(&str, &str)]| -> felixd_core::guest_settings::GuestSettings {
        let map: std::collections::BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        map.try_into().unwrap()
    };
    let mut driver = Driver::start();
    let threshold = compiled(&mut driver, "threshold");
    let counter = compiled(&mut driver, "counter");
    let mut instantiate =
        |instance, module: &str, settings: felixd_core::guest_settings::GuestSettings| {
            driver.call(Call::Instantiate {
                instance,
                module: module.to_owned(),
                under: RunsUnder::default(),
                given: settings.into(),
            })
        };
    assert_eq!(
        instantiate(1, &threshold, given(&[("above", "80")])),
        Answer::Instantiated
    );
    let refused = instantiate(2, &threshold, given(&[("above", "warm")]));
    assert!(
        matches!(&refused, Answer::NotLoaded(felixd_core::workload::LoadError::Settings(why)) if why.contains("above")),
        "{refused:?}"
    );
    assert_eq!(
        instantiate(3, &counter, given(&[("above", "80")])),
        Answer::NotLoaded(felixd_core::workload::LoadError::TakesNoSettings(
            "0.2.0".to_owned()
        ))
    );
    // The refused instances are not there, and the first runs under its own.
    let Answer::Stepped(quiet) = step(&mut driver, 1, 0, br#"{"value":80}"#) else {
        panic!("a step");
    };
    assert!(matches!(quiet.stepped, Stepped::Outputs(o) if o.is_empty()));
    let Answer::Stepped(alert) = step(&mut driver, 1, 1, br#"{"value":81}"#) else {
        panic!("a step");
    };
    assert!(matches!(alert.stepped, Stepped::Outputs(o) if o.len() == 1));
    driver.close().unwrap();
}

#[test]
fn a_worker_ends_at_the_end_of_its_channel_or_a_frame_out_of_order() {
    // Closed before hello.
    let (ours, theirs) = UnixStream::pair().unwrap();
    drop(ours);
    serve(theirs).unwrap();
    // A first frame that is not hello.
    let (mut ours, theirs) = UnixStream::pair().unwrap();
    ours.write_all(&worker::encode_call(0, &Call::Snapshot { instance: 1 }).unwrap())
        .unwrap();
    assert!(serve(theirs).is_err());
    // A restore chunk that follows no restore.
    let mut driver = Driver::start();
    driver.send(9, &Call::RestoreChunk(vec![1]));
    assert!(driver.close().is_err());
}

/// The worker's seccomp filters build for this architecture.
#[cfg(target_os = "linux")]
#[test]
fn the_sandbox_filters_build() {
    let filters = sandbox::filters().unwrap();
    assert!(filters.iter().all(|filter| !filter.is_empty()));
}

/// A call on an instance the agent never made breaks the protocol. Left
/// unanswered it would wait for good, so the worker ends the channel, which
/// the agent counts as losing every call there.
#[test]
fn a_call_on_an_unknown_instance_ends_the_channel() {
    let mut driver = Driver::start();
    driver.send(7, &Call::Inspect { instance: 9 });
    let mut head = [0; HEADER_BYTES];
    let read = driver.channel.read_exact(&mut head);
    assert!(read.is_err(), "the worker answered {head:?}");
    // The worker stops serving once the channel is gone.
    driver.serving.take().unwrap().join().unwrap().unwrap();
}

impl Driver {
    /// Sends each of `frames` under its own new call without waiting, then
    /// reads their answers, in whatever order they come.
    fn all_at_once(&mut self, frames: Vec<Call>) -> std::collections::BTreeMap<u64, Answer> {
        let mut in_flight = InFlight::new();
        for frame in &frames {
            let id = self.next;
            self.next += 1;
            in_flight.sent(id, frame.kind());
            self.send(id, frame);
        }
        let mut answers = std::collections::BTreeMap::new();
        while answers.len() < frames.len() {
            let mut head = [0; HEADER_BYTES];
            self.channel.read_exact(&mut head).unwrap();
            let header = Header::read(&head).unwrap();
            let call = in_flight.admit(&header).unwrap();
            let mut body = vec![0; header.body];
            self.channel.read_exact(&mut body).unwrap();
            let answer = worker::decode_answer(&header, body).unwrap();
            worker::check_answer(call, &answer).unwrap();
            answers.insert(header.call, answer);
        }
        answers
    }
}

/// A drop sent right behind a step, as when the agent stops a workload
/// mid-step, runs after the step: the calls on one instance run in the
/// order they came, though the worker runs calls side by side. Run the
/// other way round, the step would find no instance and end the channel,
/// and every neighbour with it.
#[test]
fn a_drop_sent_behind_a_step_runs_after_it_and_the_neighbours_carry_on() {
    let mut driver = Driver::start();
    let module = compiled(&mut driver, "counter");
    instance(&mut driver, &module, 1);
    for round in 0..200 {
        let id = 100 + round;
        instance(&mut driver, &module, id);
        let answers = driver.all_at_once(vec![
            Call::Step {
                instance: id,
                input: input(0, b"1"),
            },
            Call::Drop { instance: id },
            Call::Step {
                instance: 1,
                input: input(round, b"1"),
            },
        ]);
        assert!(
            answers.values().all(|a| !matches!(a, Answer::Failed(_))),
            "round {round}: {answers:?}"
        );
    }
    assert_eq!(
        driver.call(Call::Inspect { instance: 1 }),
        Answer::Inspected(r#"{"count":200}"#.to_owned())
    );
    driver.close().unwrap();
}

/// An instantiate the agent stopped waiting for is followed by its drop,
/// which runs after it, so no instance is left behind.
#[test]
fn an_instantiate_dropped_before_its_answer_leaves_no_instance() {
    let mut driver = Driver::start();
    let module = compiled(&mut driver, "counter");
    for id in 1..=50 {
        let answers = driver.all_at_once(vec![
            Call::Instantiate {
                given: Default::default(),
                instance: id,
                module: module.clone(),
                under: RunsUnder::default(),
            },
            Call::Drop { instance: id },
        ]);
        assert!(
            answers
                .values()
                .all(|a| matches!(a, Answer::Instantiated | Answer::Done))
        );
    }
    // Instance 50 is gone: a call on it breaks the protocol.
    driver.send(999, &Call::Inspect { instance: 50 });
    let mut head = [0; HEADER_BYTES];
    assert!(driver.channel.read_exact(&mut head).is_err());
    driver.serving.take().unwrap().join().unwrap().unwrap();
}

/// A compile that exceeds the worker's compile deadline ends the worker
/// channel promptly instead of hanging (#381).
#[test]
fn a_compile_past_its_deadline_ends_the_worker_channel() {
    fn slow_compile(_runtime: &Runtime, _bytes: &[u8]) -> Result<Compiled, LoadError> {
        thread::sleep(Duration::from_secs(2));
        Err(LoadError::Invalid("slow".to_owned()))
    }

    let (ours, theirs) = UnixStream::pair().unwrap();
    let reader = theirs.try_clone().unwrap();
    let runtime = Runtime::new().unwrap();
    let timed_out = Arc::new(AtomicBool::new(false));
    let flag = timed_out.clone();
    let serving = thread::spawn(move || {
        serve_with(
            (reader, theirs),
            runtime,
            Sandbox::default(),
            Duration::from_millis(100),
            flag,
            slow_compile,
        )
    });
    let mut driver = Driver {
        channel: ours,
        next: 0,
        serving: Some(serving),
    };
    let ready = driver.call(Call::Hello {
        abi: crate::abi(),
        build: build_id(),
        threads: 1,
    });
    worker::check_ready(&ready, &crate::abi(), &build_id()).unwrap();

    let started = std::time::Instant::now();
    driver.send(
        1,
        &Call::Compile {
            module: felixd_core::module::hash(b"slow"),
            bytes: b"slow".to_vec(),
        },
    );
    let mut head = [0; HEADER_BYTES];
    assert!(driver.channel.read_exact(&mut head).is_err());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "compile timeout took {:?}",
        started.elapsed()
    );
    assert!(timed_out.load(Ordering::SeqCst));
    driver.serving.take().unwrap().join().unwrap().unwrap();
}
