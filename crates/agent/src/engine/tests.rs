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
        .load(bytes.into(), RunsUnder::default())
        .await
        .unwrap()
}

fn input(offset: u64) -> StepInput {
    StepInput::read("in", offset, 0, None, &Bytes::new())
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
        done.send(w.step(input(0).as_input()).is_ok()).unwrap();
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
    let error = instance.step(input(1)).await.unwrap_err();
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
    let error = instance.step(input(0)).await.unwrap_err();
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
    fresh.restore(chunks.clone(), 2).await.unwrap().unwrap();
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
    instance.step(input(0)).await.unwrap().unwrap();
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
    engine.instantiate(&compiled, under).await.unwrap().unwrap()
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
        offset,
        1_000 * offset,
        Some("tenant"),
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
        let stepped = instance.step(input_of(offset as u64, payload)).await;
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
    let error = instance.step(input_of(0, b"huge")).await.unwrap_err();
    let too_much = error.downcast_ref::<TooMuchOutput>().unwrap();
    assert!(too_much.bytes > felixd_core::MAX_WRITE_BYTES as u64);
    let mut rebuilt = load_as(&remote, "tenant", bytes, RunsUnder::default()).await;
    let inputs = vec![(0, input_of(0, b"huge")), (1, input_of(1, b"x"))];
    rebuilt.step_all(inputs).await.unwrap().unwrap();
}

/// A worker that answers what was never asked is lost with every call on
/// it, and is never taken at its word.
#[tokio::test]
async fn a_worker_that_breaks_the_protocol_loses_its_calls() {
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
        // Answers a call that was never sent.
        theirs
            .write_all(&worker::encode_answer(77, &Answer::Done).unwrap())
            .unwrap();
        // Keeps the channel open, so the loss is the answer's doing.
        std::thread::sleep(Duration::from_secs(5));
    });
    let worker = Worker::connect(ours, None, 1).await.unwrap();
    let error = worker
        .call(felixd_core::worker::Call::Drop { instance: 1 })
        .await
        .unwrap_err();
    assert!(error.is::<CallLost>(), "{error:#}");
    assert!(error.to_string().contains("not in flight"), "{error:#}");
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
    a.step(input_of(0, b"5")).await.unwrap().unwrap();
    a.step(input_of(1, b"5")).await.unwrap().unwrap();
    b.step(input_of(0, b"1")).await.unwrap().unwrap();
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
    let restore = tokio::time::timeout(Duration::from_millis(2), first.restore(chunks, 0)).await;
    assert!(restore.is_err(), "the restore finished in 2 ms");
    let stepped = tokio::time::timeout(Duration::from_secs(10), second.step(input(0)))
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
        let cut = tokio::time::timeout(Duration::ZERO, stopped.step(input(0))).await;
        drop(cut);
        drop(stopped);
        neighbour
            .step(input(round))
            .await
            .unwrap_or_else(|e| panic!("round {round}: {e:#}"))
            .unwrap();
    }
    assert_eq!(
        neighbour.inspect().await.unwrap().unwrap(),
        r#"{"count":300}"#
    );
}
