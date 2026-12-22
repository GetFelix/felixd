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
    assert!(instance.workload.is_none());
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
