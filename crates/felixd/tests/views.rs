//! `felixd run --view`: the holder keeps the latest output of one name per
//! key in cache `views`, and a new holder carries on where the last left off.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::Duration;

use common::{ID, INPUT, OUTPUT, eventually, test_felix};
use felixd_core::names;
use felixd_core::views::{self, Cursor, Entry, Value};

use crate::common::TestFelix;

async fn value(t: &TestFelix, key: &str) -> Option<Value> {
    t.felix
        .cache_get(names::VIEWS, &views::entry_key(ID, "entry", key))
        .await
        .unwrap()
        .map(|bytes| Entry::decode(&bytes).unwrap().value)
}

async fn caught_up(t: &TestFelix, key: &str, expected: Value) {
    eventually(
        &format!("{key} in the view"),
        Duration::from_secs(60),
        || {
            let expected = expected.clone();
            async move { (value(t, key).await == Some(expected)).then_some(()) }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_keeps_the_latest_output_of_each_key_across_a_change_of_holder() {
    let Some(t) = test_felix().await else { return };
    t.submit("keyed", &["--view", "entry"]).await;
    assert_eq!(t.spec().await.view.as_deref(), Some("entry"));
    for input in [
        "/svc/orders=a",
        "/svc/prices=b",
        "no key here",
        "/svc/orders=c",
        "/svc/prices=",
    ] {
        t.publish_all(INPUT, [input.as_bytes().to_vec()]).await;
    }
    let mut first = t.start_agent();
    caught_up(&t, "/svc/orders", Value::Payload(b"c".to_vec())).await;
    caught_up(&t, "/svc/prices", Value::Deleted).await;
    assert_eq!(value(&t, "no key here").await, None);
    // Every entry names the output it came from.
    let orders = t
        .felix
        .cache_get(names::VIEWS, &views::entry_key(ID, "entry", "/svc/orders"))
        .await
        .unwrap()
        .unwrap();
    let at = Entry::decode(&orders).unwrap().at;
    let outputs = t.read_all(OUTPUT).await;
    let (_, record) = outputs.iter().find(|(offset, _)| *offset == at).unwrap();
    let (_, addressed) = felixd_core::output::decode(record)
        .unwrap()
        .output()
        .unwrap();
    assert_eq!(
        (addressed.key, addressed.payload),
        (Some(&b"/svc/orders"[..]), &b"c"[..])
    );

    first.kill();
    t.publish_all(INPUT, [b"/svc/orders=d".to_vec()]).await;
    let _second = t.start_agent();
    caught_up(&t, "/svc/orders", Value::Payload(b"d".to_vec())).await;
    assert_eq!(value(&t, "/svc/prices").await, Some(Value::Deleted));
    let tail = t.felix.tail(OUTPUT).await.unwrap();
    eventually(
        "the cursor at the tail",
        Duration::from_secs(30),
        || async {
            let cursor = t
                .felix
                .cache_get(names::VIEWS, &views::cursor_key(ID, "entry"))
                .await
                .unwrap()?;
            (Cursor::decode(&cursor).unwrap().next >= tail).then_some(())
        },
    )
    .await;
}
