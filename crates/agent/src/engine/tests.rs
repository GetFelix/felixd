use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use anyhow::Context;

use super::*;

/// On a single runtime thread a blocking call made inline would stop the
/// ticker, as a long step stops lease renewals.
#[tokio::test(flavor = "current_thread")]
async fn a_blocking_call_leaves_the_runtime_free() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let ticker = tokio::spawn({
        let ticks = ticks.clone();
        async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                ticks.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    let permits = Semaphore::new(1);
    let mut slot = Some(0u32);
    let out = blocking(&permits, &mut slot, |n| {
        // Deliberately blocking: the closure runs on the blocking pool, and the test checks the ticker still ran.
        std::thread::sleep(Duration::from_millis(300));
        *n += 1;
        *n
    })
    .await
    .unwrap();
    ticker.abort();
    assert_eq!((out, slot), (1, Some(1)));
    assert!(ticks.load(Ordering::SeqCst) >= 5, "the runtime was blocked");
}

async fn counter() -> Instance {
    counter_on(Engine::new().unwrap()).await
}

async fn counter_on(engine: Engine) -> Instance {
    let bytes = felixd_testkit::workload("counter");
    engine
        .load(
            &key("operator", b"counter"),
            bytes.into(),
            RunsUnder::default(),
            &Given::default(),
        )
        .await
        .unwrap()
}

fn input(offset: u64) -> StepInput {
    StepInput::read("in", "out", offset, 0, None, None, &Bytes::new())
        .unwrap()
        .unwrap()
}

/// A holder that loses its lease drops its run while a call may still be on
/// its thread. The call keeps the workload to its end, and nothing can call
/// the instance again.
#[tokio::test]
async fn a_dropped_call_runs_to_its_end_and_takes_the_workload_with_it() {
    let mut instance = counter().await;
    let (started, running) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let (done, ended) = mpsc::channel();
    let call = instance.call(move |w| {
        started.send(()).unwrap();
        wait.recv().unwrap();
        done.send(w.step(input(0).as_input(0)).is_ok()).unwrap();
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), call)
            .await
            .is_err()
    );
    running.recv().unwrap();
    assert!(matches!(
        instance.inner,
        Inner::Local { workload: None, .. }
    ));
    let error = instance.step(1, input(1)).await.unwrap_err();
    assert!(error.is::<CallLost>());
    assert!(instance.run_under(RunsUnder::default()).await.is_err());
    go.send(()).unwrap();
    assert!(ended.recv_timeout(Duration::from_secs(10)).unwrap());
}

/// `felixd check` ends its replay at a failure of the workload, so it must
/// be able to tell a call that never finished from one.
#[tokio::test]
async fn a_call_that_panics_is_lost_and_not_the_workload_failing() {
    let mut instance = counter().await;
    let error = instance
        .call::<()>(|_| panic!("injected"))
        .await
        .context("around it")
        .unwrap_err();
    assert!(error.is::<CallLost>());
    let error = instance.step(0, input(0)).await.unwrap_err();
    assert!(error.is::<CallLost>());
}

/// Chunks come out one at a time, in order, and then no more.
#[tokio::test]
async fn a_snapshots_chunks_are_taken_one_at_a_time() {
    let mut chunks = Chunks::from(vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")]);
    assert_eq!(chunks.next().await.unwrap(), Some(Bytes::from_static(b"a")));
    assert_eq!(chunks.all().await.unwrap(), [Bytes::from_static(b"b")]);
    let mut none = Chunks::default();
    assert_eq!(none.next().await.unwrap(), None);
    assert_eq!(none.next().await.unwrap(), None);
}

/// A run hands a snapshot on without copying the state: the chunks a render
/// restores are the ones the snapshot write then uses.
#[tokio::test]
async fn a_restore_leaves_the_callers_chunks_and_carries_the_outstanding_count() {
    let mut instance = counter().await;
    let inputs = (0..3).map(|offset| (offset, input(offset))).collect();
    instance.step_all(inputs).await.unwrap().unwrap();
    let chunks = instance
        .snapshot()
        .await
        .unwrap()
        .unwrap()
        .all()
        .await
        .unwrap();
    let mut fresh = counter().await;
    fresh
        .restore(chunks.clone(), 2, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.outstanding(), 2);
    assert_eq!(
        fresh.inspect().await.unwrap().unwrap(),
        instance.inspect().await.unwrap().unwrap()
    );
    let again = fresh.snapshot().await.unwrap().unwrap();
    assert_eq!(again.all().await.unwrap(), chunks);
    let mut fresh = counter().await;
    assert_eq!(
        fresh.restore_and_inspect(chunks).await.unwrap().unwrap(),
        instance.inspect().await.unwrap().unwrap()
    );
}

/// A replay makes one call per input, so a hand-off to another thread on each
/// is most of its time when the steps are cheap.
#[tokio::test]
async fn an_inline_call_stays_on_the_callers_thread() {
    let mut instance = counter_on(Engine::inline().unwrap()).await;
    let ran_on = instance.call(|_| std::thread::current().id()).await;
    assert_eq!(ran_on.unwrap(), std::thread::current().id());
    instance.step(0, input(0)).await.unwrap().unwrap();
    assert_eq!(instance.inspect().await.unwrap().unwrap(), r#"{"count":1}"#);
}

#[tokio::test]
#[should_panic(expected = "injected")]
async fn an_inline_panic_reaches_the_caller() {
    let mut instance = counter_on(Engine::inline().unwrap()).await;
    let _ = instance.call::<()>(|_| panic!("injected")).await;
}

/// A pool whose workers are served on threads of this process, over socket
/// pairs, as `felixd worker` serves one over its stdin.
async fn worker_engine() -> Engine {
    Engine::pooled_by(Start::Thread)
}

fn key(owner: &str, module: &[u8]) -> Key {
    Key {
        principal: felixd_core::worker::Principal::Owner(owner.to_owned()),
        module: felixd_core::module::hash(module),
        kinds: Default::default(),
        credentials: Default::default(),
        asks: Default::default(),
        inputs: vec!["in".to_owned()],
    }
}

/// An instance of `bytes`, for owner `owner` when the engine has workers.
async fn load_as(engine: &Engine, owner: &str, bytes: Vec<u8>, under: RunsUnder) -> Instance {
    let compiled = engine
        .compile_for(&key(owner, &bytes), bytes.into())
        .await
        .unwrap()
        .unwrap();
    engine
        .instantiate(&compiled, under, &Given::default())
        .await
        .unwrap()
        .unwrap()
}

fn under(max_outstanding: Option<u32>) -> RunsUnder {
    let mut under = RunsUnder::default();
    under
        .effects
        .kinds
        .insert("felixd:http/fetch@0.1.0".to_owned());
    under.effects.max_outstanding = max_outstanding;
    under
}

fn input_of(offset: u64, payload: &[u8]) -> StepInput {
    StepInput::read(
        "in",
        "out",
        offset,
        1_000 * offset,
        Some("tenant"),
        None,
        &Bytes::copy_from_slice(payload),
    )
    .unwrap()
    .unwrap()
}

/// Everything a run of `inputs` shows: each step's result, fuel and
/// outstanding count, then the snapshot's chunks and the rendering.
async fn run(engine: &Engine, module: &str, under: RunsUnder, inputs: &[&[u8]]) -> Vec<String> {
    let bytes = felixd_testkit::workload(module);
    let mut instance = load_as(engine, "tenant", bytes, under).await;
    let mut seen = Vec::new();
    for (offset, payload) in inputs.iter().enumerate() {
        let stepped = instance
            .step(offset as u64, input_of(offset as u64, payload))
            .await;
        seen.push(format!(
            "{:?} fuel {} outstanding {}",
            stepped.map_err(|e| e.to_string()),
            instance.step_fuel(),
            instance.outstanding()
        ));
    }
    match instance.snapshot().await.unwrap() {
        Ok(chunks) => seen.push(format!("{:?}", chunks.all().await.unwrap())),
        Err(error) => seen.push(format!("snapshot: {error:?}")),
    }
    seen.push(format!("{:?}", instance.inspect().await.unwrap()));
    seen
}

/// The same module stepped in process and in a worker gives the same
/// outputs, rejections, failures, fuel, outstanding counts, snapshot bytes
/// and renderings.
#[tokio::test]
async fn a_worker_runs_every_workload_as_this_process_does() {
    let local = Engine::new().unwrap();
    let remote = worker_engine().await;
    let cases: Vec<(&str, RunsUnder, Vec<&[u8]>)> = vec![
        (
            "counter",
            RunsUnder::default(),
            vec![b"1", b"2", b"x", b"4"],
        ),
        (
            "window",
            RunsUnder::default(),
            vec![b"1", b"2", b"3", b"4", b"5"],
        ),
        (
            "faulty",
            under(Some(1)),
            vec![
                b"split:abc",
                b"reject:7",
                b"named:audit:k:v",
                b"meta",
                b"publisher",
                b"request",
                b"request",
                b"chunks:3",
                b"touch:1",
                b"x",
            ],
        ),
        ("faulty", RunsUnder::default(), vec![b"x", b"poison", b"x"]),
        ("faulty", RunsUnder::default(), vec![b"trap"]),
        ("faulty", RunsUnder::default(), vec![b"recurse"]),
        ("faulty", RunsUnder::default(), vec![b"named:Bad Name::v"]),
        ("faulty", RunsUnder::default(), vec![b"big-chunk"]),
    ];
    for (module, under, inputs) in cases {
        let here = run(&local, module, under.clone(), &inputs).await;
        let there = run(&remote, module, under, &inputs).await;
        assert_eq!(here, there, "{module} {inputs:?}");
    }
}

/// A step whose records do not fit in one write is told apart in a worker,
/// where the outputs are not sent; a rebuild drops outputs and carries on.
#[tokio::test]
async fn a_worker_reports_a_step_too_large_to_write() {
    let remote = worker_engine().await;
    let bytes = felixd_testkit::workload("faulty");
    let mut instance = load_as(&remote, "tenant", bytes.clone(), RunsUnder::default()).await;
    let error = instance.step(0, input_of(0, b"huge")).await.unwrap_err();
    let too_much = error.downcast_ref::<TooMuchOutput>().unwrap();
    assert!(too_much.bytes > felixd_core::MAX_WRITE_BYTES as u64);
    let mut rebuilt = load_as(&remote, "tenant", bytes, RunsUnder::default()).await;
    let inputs = vec![(0, input_of(0, b"huge")), (1, input_of(1, b"x"))];
    rebuilt.step_all(inputs).await.unwrap().unwrap();
}

/// A worker on a thread that answers the hello, then hands the channel to
/// `then`.
async fn fake_worker(
    then: impl FnOnce(std::os::unix::net::UnixStream) + Send + 'static,
) -> Arc<Worker> {
    fake_worker_with(None, then).await
}

/// As [`fake_worker`], with `child` as the worker's process.
async fn fake_worker_of(
    child: tokio::process::Child,
    then: impl FnOnce(std::os::unix::net::UnixStream) + Send + 'static,
) -> Arc<Worker> {
    fake_worker_with(Some(child), then).await
}

async fn fake_worker_with(
    child: Option<tokio::process::Child>,
    then: impl FnOnce(std::os::unix::net::UnixStream) + Send + 'static,
) -> Arc<Worker> {
    use std::io::{Read, Write};

    use felixd_core::worker::{self, Answer, HEADER_BYTES, Header, Sandbox};

    let (ours, mut theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    std::thread::spawn(move || {
        let mut head = [0; HEADER_BYTES];
        theirs.read_exact(&mut head).unwrap();
        let header = Header::read(&head).unwrap();
        let mut body = vec![0; header.body];
        theirs.read_exact(&mut body).unwrap();
        let ready = Answer::Ready {
            abi: felixd_runtime::abi(),
            build: crate::worker::build_id(),
            sandbox: Sandbox::default(),
        };
        theirs
            .write_all(&worker::encode_answer(header.call, &ready).unwrap())
            .unwrap();
        then(theirs);
    });
    Worker::connect(ours, child, 1, DEFAULT_NS_PER_FUEL)
        .await
        .unwrap()
}

/// Reads one call's header and body, and returns its call id.
fn read_call(channel: &mut std::os::unix::net::UnixStream) -> u64 {
    use std::io::Read;

    use felixd_core::worker::{HEADER_BYTES, Header};

    let mut head = [0; HEADER_BYTES];
    channel.read_exact(&mut head).unwrap();
    let header = Header::read(&head).unwrap();
    let mut body = vec![0; header.body];
    channel.read_exact(&mut body).unwrap();
    header.call
}

fn lost(error: &anyhow::Error) -> &CallLost {
    error
        .downcast_ref::<CallLost>()
        .unwrap_or_else(|| panic!("not a lost call: {error:#}"))
}

fn drop_call(instance: u64) -> Call {
    Call::Drop { instance }
}

/// A worker that answers what was never asked is lost with every call on
/// it, and is never taken at its word. With one call in flight, the broken
/// answer is that call's.
#[tokio::test]
async fn a_worker_that_breaks_the_protocol_loses_its_calls() {
    use std::io::Write;

    use felixd_core::worker::{self, Answer};

    let worker = fake_worker(|mut theirs| {
        read_call(&mut theirs);
        // Answers a call that was never sent.
        theirs
            .write_all(&worker::encode_answer(77, &Answer::Done).unwrap())
            .unwrap();
        // Keeps the channel open, so the loss is the answer's doing.
        std::thread::sleep(Duration::from_secs(5));
    })
    .await;
    let error = worker.call(drop_call(1), 0).await.unwrap_err();
    assert_eq!(lost(&error).why, Lost::Broke, "{error:#}");
    assert!(error.to_string().contains("not in flight"), "{error:#}");
    assert!(worker.is_lost());
    let later = worker.call(drop_call(2), 0).await.unwrap_err();
    assert_eq!(lost(&later).why, Lost::Ended, "{later:#}");
}

/// An answer that breaks the protocol is the call's it answers. The other
/// calls in flight in the worker end with it, and none of them was alone.
#[tokio::test]
async fn a_broken_answer_is_its_calls_and_the_others_end() {
    use std::io::Write;

    use felixd_core::worker::{self, Answer};

    let worker = fake_worker(|mut theirs| {
        let first = read_call(&mut theirs);
        read_call(&mut theirs);
        // A chunk does not answer a drop.
        theirs
            .write_all(&worker::encode_answer(first, &Answer::Chunk(vec![1])).unwrap())
            .unwrap();
        std::thread::sleep(Duration::from_secs(5));
    })
    .await;
    let first = worker.call(drop_call(1), 0);
    let second = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        worker.call(drop_call(2), 0).await
    };
    let (first, second) = tokio::join!(first, second);
    let (first, second) = (first.unwrap_err(), second.unwrap_err());
    assert_eq!(lost(&first).why, Lost::Broke, "{first:#}");
    assert_eq!(lost(&second).why, Lost::Ended, "{second:#}");
    assert!(!lost(&second).alone);
}

/// A worker whose channel ends with one call in flight is lost on that call
/// alone, which the holder counts against the step.
#[tokio::test]
async fn a_worker_that_ends_loses_its_one_call_alone() {
    let worker = fake_worker(|mut theirs| {
        read_call(&mut theirs);
        drop(theirs);
    })
    .await;
    let error = worker.call(drop_call(1), 0).await.unwrap_err();
    let lost = lost(&error);
    assert_eq!((lost.why, lost.alone), (Lost::Ended, true), "{error:#}");
}

/// A call past its deadline kills its worker: the call is lost as hung, and
/// a call in flight beside it as ended, not alone.
#[tokio::test]
async fn a_call_past_its_deadline_is_lost_as_hung() {
    let worker = fake_worker(|mut theirs| {
        read_call(&mut theirs);
        read_call(&mut theirs);
        // Never answers, and keeps the channel open past the deadline.
        std::thread::sleep(Duration::from_secs(10));
    })
    .await;
    let started = std::time::Instant::now();
    // The first has the floor of 5 s; the second, sent behind it, waits that
    // out before its own, so the first misses its deadline first.
    let first = worker.call(drop_call(1), 0);
    let second = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        worker.call(drop_call(2), 80_000_000).await
    };
    let (first, second) = tokio::join!(first, second);
    let (first, second) = (first.unwrap_err(), second.unwrap_err());
    assert_eq!(lost(&first).why, Lost::Hung, "{first:#}");
    assert!(!lost(&first).alone);
    assert_eq!(lost(&second).why, Lost::Ended, "{second:#}");
    assert!(started.elapsed() >= remote::MIN_DEADLINE);
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    assert!(worker.is_lost());
}

/// A call's deadline grows with the fuel it may spend, from a floor.
#[tokio::test]
async fn a_deadline_scales_with_fuel() {
    let worker = fake_worker(|theirs| {
        std::thread::sleep(Duration::from_secs(1));
        drop(theirs);
    })
    .await;
    assert_eq!(worker.deadline(0), remote::MIN_DEADLINE);
    assert_eq!(worker.deadline(50_000_000), Duration::from_secs(5));
    assert_eq!(worker.deadline(200_000_000), Duration::from_secs(20));
    assert!(worker.deadline(u64::MAX) > Duration::from_secs(1 << 30));
}

/// While an instance asks to be alone, its worker takes one call at a time.
#[tokio::test]
async fn a_worker_held_alone_takes_one_call_at_a_time() {
    use std::io::Write;

    use felixd_core::worker::{self, Answer};

    let (seen, calls) = mpsc::channel();
    let worker = fake_worker(move |mut theirs| {
        for _ in 0..2 {
            let call = read_call(&mut theirs);
            seen.send(std::time::Instant::now()).unwrap();
            std::thread::sleep(Duration::from_millis(300));
            theirs
                .write_all(&worker::encode_answer(call, &Answer::Done).unwrap())
                .unwrap();
        }
        std::thread::sleep(Duration::from_secs(1));
    })
    .await;
    let alone = worker.alone();
    let (first, second) = tokio::join!(worker.call(drop_call(1), 0), worker.call(drop_call(2), 0));
    first.unwrap();
    second.unwrap();
    // The second call reached the worker only once the first was answered.
    let read: Vec<_> = calls.try_iter().collect();
    assert_eq!(read.len(), 2);
    assert!(read[1] - read[0] >= Duration::from_millis(300), "{read:?}");
    drop(alone);
}

/// Workloads share a worker only when their keys are equal, and a key's
/// worker stops once nothing holds it: no instance in it and no compiled
/// module of it.
#[tokio::test]
async fn a_pool_runs_one_worker_per_key() {
    // A dropped instance is dropped in its worker by a task of its own, which
    // holds the worker until it has sent that.
    async fn settles(engine: &Engine, workers: usize) {
        for _ in 0..200 {
            if engine.workers() == workers {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(engine.workers(), workers);
    }
    let engine = worker_engine().await;
    let bytes = felixd_testkit::workload("counter");
    let a = load_as(&engine, "a", bytes.clone(), RunsUnder::default()).await;
    let a2 = load_as(&engine, "a", bytes.clone(), RunsUnder::default()).await;
    assert_eq!(engine.workers(), 1);
    let b = load_as(&engine, "b", bytes.clone(), RunsUnder::default()).await;
    assert_eq!(engine.workers(), 2);
    drop(a);
    settles(&engine, 2).await;
    drop(a2);
    settles(&engine, 1).await;
    drop(b);
    settles(&engine, 0).await;
    // A compiled module alone keeps its worker, until it is dropped too.
    let compiled = engine
        .compile_for(&key("a", &bytes), bytes.clone().into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(engine.workers(), 1);
    drop(compiled);
    settles(&engine, 0).await;
    // A module that does not load leaves no worker behind.
    let refused = engine
        .compile_for(&key("c", b"not wasm"), Bytes::from_static(b"not wasm"))
        .await
        .unwrap();
    assert!(refused.is_err());
    settles(&engine, 0).await;
}

/// Two instances of one key in one worker keep their own state.
#[tokio::test]
async fn instances_in_one_worker_keep_their_own_state() {
    let engine = worker_engine().await;
    let bytes = felixd_testkit::workload("counter");
    let mut a = load_as(&engine, "a", bytes.clone(), RunsUnder::default()).await;
    let mut b = load_as(&engine, "a", bytes, RunsUnder::default()).await;
    a.step(0, input_of(0, b"5")).await.unwrap().unwrap();
    a.step(1, input_of(1, b"5")).await.unwrap().unwrap();
    b.step(0, input_of(0, b"1")).await.unwrap().unwrap();
    assert_ne!(
        a.inspect().await.unwrap().unwrap(),
        b.inspect().await.unwrap().unwrap()
    );
}

/// A call dropped while its frames are being written, as a stop or a lost
/// lease drops a restore, goes out whole or not at all, so the worker never
/// takes a neighbour's frames as the rest of it, and the neighbour's next
/// call is answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_dropped_while_it_is_written_leaves_the_channel_whole() {
    let engine = worker_engine().await;
    let bytes = felixd_testkit::workload("counter");
    let mut first = load_as(&engine, "tenant", bytes.clone(), RunsUnder::default()).await;
    let mut second = load_as(&engine, "tenant", bytes, RunsUnder::default()).await;
    let chunks: Vec<Bytes> = (0..64).map(|_| Bytes::from(vec![7; 1 << 20])).collect();
    let restore =
        tokio::time::timeout(Duration::from_millis(2), first.restore(chunks, 0, None)).await;
    assert!(restore.is_err(), "the restore finished in 2 ms");
    // Within less than the shortest call deadline, so the answer cannot be
    // a replaced worker's.
    let within = remote::MIN_DEADLINE / 2;
    let stepped = tokio::time::timeout(within, second.step(0, input(0)))
        .await
        .expect("the neighbour's step was answered");
    stepped.unwrap().unwrap();
}

/// Workloads stopped mid-step, their instances dropped right after, leave
/// the neighbours in their worker stepping: each drop runs after the step
/// it follows.
#[tokio::test(flavor = "multi_thread")]
async fn neighbours_step_on_while_others_are_stopped_mid_step() {
    let engine = worker_engine().await;
    let bytes = felixd_testkit::workload("counter");
    let mut neighbour = load_as(&engine, "tenant", bytes.clone(), RunsUnder::default()).await;
    for round in 0..300 {
        let mut stopped = load_as(&engine, "tenant", bytes.clone(), RunsUnder::default()).await;
        let cut = tokio::time::timeout(Duration::ZERO, stopped.step(0, input(0))).await;
        drop(cut);
        drop(stopped);
        neighbour
            .step(round, input(round))
            .await
            .unwrap_or_else(|e| panic!("round {round}: {e:#}"))
            .unwrap();
    }
    assert_eq!(
        neighbour.inspect().await.unwrap().unwrap(),
        r#"{"count":300}"#
    );
}

/// A caller that stops waiting for a long call drops its instance, and the
/// drop waits behind that call in the worker: it waits out the call's
/// deadline before its own, and the worker its neighbours share lives.
#[tokio::test]
async fn a_drop_behind_a_long_call_does_not_kill_the_worker() {
    use felixd_core::worker::{self, Answer};
    use std::io::Write;
    let worker = fake_worker(|mut theirs| {
        // The first call runs 7 s, within its 20 s deadline; the drop behind
        // it on the same instance is answered after it.
        let first = read_call(&mut theirs);
        let second = read_call(&mut theirs);
        std::thread::sleep(Duration::from_secs(7));
        for call in [first, second] {
            let _ = theirs.write_all(&worker::encode_answer(call, &Answer::Done).unwrap());
        }
        std::thread::sleep(Duration::from_secs(3));
    })
    .await;
    let long = tokio::time::timeout(
        Duration::from_millis(100),
        worker.call(drop_call(1), 200_000_000),
    );
    assert!(long.await.is_err());
    worker.forget(1);
    tokio::time::sleep(Duration::from_millis(7500)).await;
    assert!(!worker.is_lost(), "the worker was killed");
}

/// On a worker with one call thread, a short call behind a neighbour's long
/// one waits out the long call's deadline before its own: a busy worker is
/// not one that stopped answering.
#[tokio::test]
async fn a_short_call_behind_a_neighbour_s_long_one_on_one_thread_is_not_lost() {
    use felixd_core::worker::{self, Answer};
    use std::io::Write;
    let worker = fake_worker(|mut theirs| {
        // A 7 s call, within its 10 s deadline, then the short one.
        let long = read_call(&mut theirs);
        let short = read_call(&mut theirs);
        std::thread::sleep(Duration::from_secs(7));
        for call in [long, short] {
            let _ = theirs.write_all(&worker::encode_answer(call, &Answer::Done).unwrap());
        }
        std::thread::sleep(Duration::from_secs(3));
    })
    .await;
    let long = tokio::spawn({
        let worker = worker.clone();
        async move { worker.call(drop_call(1), 100_000_000).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let short = worker.call(drop_call(2), 0).await;
    assert!(matches!(short, Ok(Answer::Done)), "{short:?}");
    assert!(matches!(long.await.unwrap(), Ok(Answer::Done)));
    assert!(!worker.is_lost());
}

/// A stopped worker's process is killed and reaped: a pool that keeps its
/// watch keeps no zombie.
#[tokio::test]
async fn a_stopped_worker_leaves_no_zombie() {
    let child = tokio::process::Command::new("sleep")
        .arg("60")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    let worker = fake_worker_of(child, |theirs| {
        std::thread::sleep(Duration::from_secs(5));
        drop(theirs);
    })
    .await;
    let watch = worker.watch();
    drop(worker);
    // A zombie keeps its /proc entry until it is reaped.
    let reaped = || std::fs::metadata(format!("/proc/{pid}")).is_err();
    for _ in 0..50 {
        if reaped() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(reaped(), "worker process {pid} was not reaped");
    assert_eq!(watch.failed_after(), None);
}

/// A compile that hangs past the pool's compile deadline fails as `Lost::Hung`,
/// releases its compile permit, and does not block subsequent compiles on the
/// pool (#381).
#[tokio::test]
async fn a_hung_compile_times_out_and_leaves_the_pool_usable() {
    use std::io::Write;
    use std::sync::atomic::AtomicBool;

    let first_hangs = Arc::new(AtomicBool::new(true));
    let pool = Pool::with_compile_deadline(
        Start::Custom(Box::new({
            let first_hangs = first_hangs.clone();
            move |mut theirs| {
                if first_hangs.swap(false, Ordering::SeqCst) {
                    std::thread::spawn(move || {
                        let hello = read_call(&mut theirs);
                        let ready = felixd_core::worker::Answer::Ready {
                            abi: felixd_runtime::abi(),
                            build: crate::worker::build_id(),
                            sandbox: felixd_core::worker::Sandbox::default(),
                        };
                        theirs
                            .write_all(&felixd_core::worker::encode_answer(hello, &ready).unwrap())
                            .unwrap();
                        let _compile = read_call(&mut theirs);
                        // Hold the channel open without answering to simulate a hung compile.
                        std::thread::sleep(Duration::from_secs(2));
                    });
                } else {
                    std::thread::spawn(move || crate::worker::serve(theirs));
                }
            }
        })),
        1,
        // Single compile permit proves the hung compile releases the semaphore.
        1,
        (DEFAULT_NS_PER_FUEL, false),
        Duration::from_millis(150),
    );
    let engine = Engine {
        backend: Backend::Pool(pool),
    };
    let bytes = felixd_testkit::workload("counter");
    let started = std::time::Instant::now();
    let error = match engine
        .compile_for(&key("hung", &bytes), bytes.clone().into())
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("expected hung compile to fail"),
    };
    assert_eq!(lost(&error).why, Lost::Hung, "{error:#}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "compile timeout took {:?}",
        started.elapsed()
    );
    // The pool's single compile permit was released and another key's compile
    // reaches a fresh worker cleanly without hanging.
    let refused = engine
        .compile_for(
            &key("healthy", b"not wasm"),
            Bytes::from_static(b"not wasm"),
        )
        .await
        .unwrap();
    assert!(matches!(refused, Err(LoadError::Invalid(_))));
}

/// An external stream `StreamRecord` carrying a `RecordHeaders` key (such as
/// an MQTT topic) reaches the guest as `record-in.key`, both in-process and
/// across a worker process frame.
#[tokio::test]
async fn external_stream_record_key_reaches_guest_in_process_and_in_worker() {
    let encoded = felix_client::RecordHeaders {
        key: Some(Bytes::from_static(b"plant/7/line/3/temp")),
        headers: vec![("felix.mqtt.qos".to_owned(), Bytes::from_static(b"1"))],
    }
    .encode()
    .unwrap();
    let keyed = felix_client::StreamRecord {
        offset: 0,
        payload: Bytes::from_static(b"ask reading 21.5"),
        publisher: Some("p:sensor-7".to_owned()),
        timestamp_micros: 1_000,
        headers: Some(encoded),
    };
    let unkeyed = felix_client::StreamRecord {
        offset: 1,
        payload: Bytes::from_static(b"ask reading 22.0"),
        publisher: None,
        timestamp_micros: 2_000,
        headers: None,
    };

    let given = Given {
        names: serde_json::from_value(serde_json::json!({
            "sensors": {"read": "telemetry"},
            "service": {"ask": {"kind": "felixd:http/fetch@0.1.0", "target": "https://sink.example/"}},
        }))
        .unwrap(),
        ..Given::default()
    };
    let bytes = felixd_testkit::workload("relay");
    let engines = [Engine::new().unwrap(), worker_engine().await];
    for engine in engines {
        let mut instance = engine
            .load(
                &key("tenant", &bytes),
                bytes.clone().into(),
                under(Some(4)),
                &given,
            )
            .await
            .unwrap();

        let step0 = StepInput::read_record("telemetry", "out", &keyed)
            .unwrap()
            .unwrap();
        let Stepped::Outputs(out0) = instance.step(0, step0).await.unwrap().unwrap() else {
            panic!("expected outputs for keyed record");
        };
        assert_eq!(out0.len(), 1);
        let felixd_runtime::Emit::Request(req0) = &out0[0] else {
            panic!("expected request output");
        };
        assert_eq!(req0.key.as_deref(), Some("plant/7/line/3/temp"));
        assert_eq!(req0.body, b"21.5");

        let step1 = StepInput::read_record("telemetry", "out", &unkeyed)
            .unwrap()
            .unwrap();
        let Stepped::Outputs(out1) = instance.step(1, step1).await.unwrap().unwrap() else {
            panic!("expected outputs for unkeyed record");
        };
        assert_eq!(out1.len(), 1);
        let felixd_runtime::Emit::Request(req1) = &out1[0] else {
            panic!("expected request output");
        };
        assert_eq!(req1.key, None);
        assert_eq!(req1.body, b"22.0");
    }
}
