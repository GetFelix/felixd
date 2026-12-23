use std::sync::Mutex;

use serde_json::json;

use super::*;
use crate::claim::held_for_tests;

#[derive(Default)]
struct Cell {
    key: String,
    value: Mutex<Option<Vec<u8>>>,
    puts: Mutex<u32>,
}

impl Cell {
    fn new(key: &str) -> Cell {
        Cell {
            key: key.to_owned(),
            ..Cell::default()
        }
    }

    fn observed(&self) -> Option<Observed> {
        self.value
            .lock()
            .unwrap()
            .as_deref()
            .map(|b| Observed::decode(b).unwrap())
    }
}

impl Entry for Cell {
    fn key(&self) -> &str {
        &self.key
    }

    async fn get(&self) -> Result<Option<(Vec<u8>, u64)>> {
        let version = u64::from(*self.puts.lock().unwrap());
        Ok(self.value.lock().unwrap().clone().map(|v| (v, version)))
    }

    async fn put_if(&self, value: Vec<u8>, read: Option<u64>) -> Result<bool> {
        let mut now = self.value.lock().unwrap();
        let mut puts = self.puts.lock().unwrap();
        if read != now.as_ref().map(|_| u64::from(*puts)) {
            return Ok(false);
        }
        *puts += 1;
        *now = Some(value);
        Ok(true)
    }
}

#[derive(Default)]
struct Stream(Mutex<Vec<(String, Vec<u8>)>>);

impl Events for Stream {
    async fn publish(&self, resource: &str, payload: Vec<u8>) -> Result<u64> {
        let mut records = self.0.lock().unwrap();
        records.push((resource.to_owned(), payload));
        Ok(records.len() as u64 - 1)
    }
}

impl Stream {
    fn events(&self) -> Vec<Event> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(resource, payload)| {
                let event = Event::decode(payload).unwrap();
                assert_eq!(&event.resource, resource, "keyed by the resource");
                event
            })
            .collect()
    }
}

const VM: &str = "vm-qemu.vm.a";

fn reporter() -> Reporter<Stream> {
    Reporter {
        host: "h1".to_owned(),
        events: Stream::default(),
    }
}

#[test]
fn names_follow_the_host_claim() {
    assert_eq!(events("h1", "vm-qemu"), "obs.h1.vm-qemu");
    assert_eq!(events_of("rack3.h1.vm-qemu"), "obs.rack3.h1.vm-qemu");
}

#[test]
fn entries_and_events_read_back_and_another_format_is_refused() {
    let observed = Observed {
        status: json!({"state": "running"}),
        acted_on: 4,
        epoch: 2,
        host: "h1".to_owned(),
    };
    assert_eq!(Observed::decode(&observed.encode()).unwrap(), observed);
    let event = Event {
        resource: VM.to_owned(),
        observed,
    };
    assert_eq!(Event::decode(&event.encode()).unwrap(), event);
    let later = br#"{"format":2,"value":{}}"#;
    assert!(Observed::decode(later).is_err());
    assert!(Observed::decode(b"not json").is_err());
}

#[tokio::test]
async fn a_report_writes_its_event_then_the_entry() {
    let reporter = reporter();
    let cell = Cell::new(VM);
    let claim = held_for_tests(VM, 3, true);
    assert_eq!(Reporter::<Stream>::floor(&cell).await.unwrap(), 0);
    let wrote = reporter
        .report(&cell, &claim, 5, json!({"state": "running"}))
        .await
        .unwrap();
    assert_eq!(
        wrote,
        Observed {
            status: json!({"state": "running"}),
            acted_on: 5,
            epoch: 3,
            host: "h1".to_owned(),
        }
    );
    assert_eq!(cell.observed(), Some(wrote.clone()));
    assert_eq!(
        reporter.events.events(),
        [Event {
            resource: VM.to_owned(),
            observed: wrote
        }]
    );
    assert_eq!(Reporter::<Stream>::floor(&cell).await.unwrap(), 5);
}

/// Publishes nothing: a driver lost before it wrote the entry.
struct Lost;

impl Events for Lost {
    async fn publish(&self, _: &str, _: Vec<u8>) -> Result<u64> {
        anyhow::bail!("the driver was lost")
    }
}

#[tokio::test]
async fn an_event_is_never_missing_for_an_entry() {
    let cell = Cell::new(VM);
    let claim = held_for_tests(VM, 3, true);
    let lost = Reporter {
        host: "h1".to_owned(),
        events: Lost,
    };
    assert!(
        lost.report(&cell, &claim, 5, json!("running"))
            .await
            .is_err()
    );
    assert!(cell.observed().is_none(), "no entry without its event");
    let reporter = reporter();
    reporter
        .report(&cell, &claim, 5, json!("running"))
        .await
        .unwrap();
    assert_eq!(reporter.events.events().len(), 1);
    assert!(cell.observed().is_some());
}

#[tokio::test]
async fn the_same_report_again_writes_nothing() {
    let reporter = reporter();
    let cell = Cell::new(VM);
    let claim = held_for_tests(VM, 3, true);
    for _ in 0..3 {
        reporter
            .report(&cell, &claim, 5, json!("running"))
            .await
            .unwrap();
    }
    assert_eq!(*cell.puts.lock().unwrap(), 1);
    assert_eq!(reporter.events.events().len(), 1);
}

#[tokio::test]
async fn an_entry_never_moves_back_to_an_older_desired_version() {
    let reporter = reporter();
    let cell = Cell::new(VM);
    let claim = held_for_tests(VM, 3, true);
    reporter
        .report(&cell, &claim, 5, json!("running"))
        .await
        .unwrap();
    let error = reporter
        .report(&cell, &claim, 4, json!("stopped"))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<Behind>(),
        Some(&Behind {
            resource: VM.to_owned(),
            floor: 5
        })
    );
    assert_eq!(cell.observed().unwrap().acted_on, 5);
    assert_eq!(reporter.events.events().len(), 1);
}

#[tokio::test]
async fn an_entry_a_later_claim_wrote_is_left_alone() {
    let reporter = reporter();
    let cell = Cell::new(VM);
    reporter
        .report(&cell, &held_for_tests(VM, 4, true), 5, json!("running"))
        .await
        .unwrap();
    let error = reporter
        .report(&cell, &held_for_tests(VM, 3, true), 6, json!("stopped"))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<Superseded>(),
        Some(&Superseded {
            resource: VM.to_owned(),
            epoch: 4
        })
    );
    assert_eq!(cell.observed().unwrap().epoch, 4);
    // A later claim takes the entry over at its own version.
    reporter
        .report(&cell, &held_for_tests(VM, 5, true), 5, json!("moved"))
        .await
        .unwrap();
    assert_eq!(cell.observed().unwrap().epoch, 5);
}

/// Another driver writes the entry while this one's event is on its way.
struct Overtaken<'a> {
    cell: &'a Cell,
    by: Observed,
}

impl Events for Overtaken<'_> {
    async fn publish(&self, _: &str, _: Vec<u8>) -> Result<u64> {
        *self.cell.puts.lock().unwrap() += 1;
        *self.cell.value.lock().unwrap() = Some(self.by.encode());
        Ok(0)
    }
}

#[tokio::test]
async fn a_slow_driver_does_not_write_over_the_next_holders_entry() {
    for before in [false, true] {
        let cell = Cell::new(VM);
        let claim = held_for_tests(VM, 3, true);
        if before {
            reporter()
                .report(&cell, &claim, 5, json!("starting"))
                .await
                .unwrap();
        }
        let by = Observed {
            status: json!("running"),
            acted_on: 6,
            epoch: 4,
            host: "h2".to_owned(),
        };
        let slow = Reporter {
            host: "h1".to_owned(),
            events: Overtaken {
                cell: &cell,
                by: by.clone(),
            },
        };
        let error = slow
            .report(&cell, &claim, 6, json!("stopped"))
            .await
            .unwrap_err();
        assert_eq!(error.downcast_ref::<Superseded>().unwrap().epoch, 4);
        assert_eq!(cell.observed(), Some(by));
    }
}

#[tokio::test]
async fn a_claim_reports_only_on_its_own_entry() {
    let reporter = reporter();
    let cell = Cell::new(VM);
    let error = reporter
        .report(
            &cell,
            &held_for_tests("vm-qemu.vm.b", 3, true),
            1,
            json!("x"),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("reports on"), "{error:#}");
    assert!(cell.observed().is_none());
}
