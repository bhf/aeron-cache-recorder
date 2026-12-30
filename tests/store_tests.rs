//! The schema, recording metadata and batch writer, against a real Postgres.

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use aeron_cache_recorder::model::{BatchSpec, Origin, RecordingSpec, StoredState};
use aeron_cache_recorder::queue::{Event, Queue};
use aeron_cache_recorder::store::{Store, StoreError};
use aeron_cache_recorder::writer::{self, RecordingGone, WriterStats};
use common::test_db;
use uuid::Uuid;

fn spec(name: &str) -> RecordingSpec {
    let json = format!(r#"{{"name":"{name}","cacheIds":["a"],"wsUrl":"ws://h","labels":{{"k":"v"}}}}"#);
    serde_json::from_str(&json).unwrap()
}

fn update(key: &str, value: Option<&str>) -> Event {
    let mut e = Event::marker("a".into(), "ADD_ITEM", value.map(str::to_string));
    e.item_key = Some(key.to_string());
    e.request_id = Some("req".to_string());
    e
}

#[tokio::test]
async fn recording_lifecycle() {
    let Some(db) = test_db().await else { return };
    let store = Store::connect(&db.url, 5).await.unwrap();
    // The schema is only created once.
    Store::connect(&db.url, 5).await.unwrap();

    let api = store.create(&spec("api"), Origin::Api).await.unwrap();
    let cli = store.create(&spec("cli"), Origin::Cli).await.unwrap();
    assert!(matches!(
        store.create(&spec("api"), Origin::Api).await,
        Err(StoreError::NameTaken)
    ));

    let ids = |rs: Vec<_>| {
        rs.into_iter()
            .map(|r: aeron_cache_recorder::store::Recording| r.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(store.list().await.unwrap()), [cli.id, api.id]);
    assert_eq!(ids(store.resumable().await.unwrap()), [api.id]);
    let found = store.find_by_name("api").await.unwrap().unwrap();
    assert_eq!((found.id, &*found.spec), (api.id, &spec("api")));

    store.write(api.id, 1, &[update("k", Some("v"))]).await.unwrap();
    assert!(matches!(
        store.delete(api.id).await,
        Err(StoreError::StillRecording)
    ));
    store.mark_stopped(api.id).await.unwrap();
    let stopped = store.get(api.id).await.unwrap().unwrap();
    assert_eq!(stopped.state, StoredState::Stopped);
    store.mark_stopped(api.id).await.unwrap();
    assert_eq!(
        store.get(api.id).await.unwrap().unwrap().stopped_at,
        stopped.stopped_at
    );
    assert!(store.resumable().await.unwrap().is_empty());

    store.delete(api.id).await.unwrap();
    assert!(matches!(store.delete(api.id).await, Err(StoreError::NotFound)));
    assert!(db.events(api.id).await.is_empty());
    db.drop().await;
}

#[tokio::test]
async fn repeating_a_write_does_not_duplicate_events() {
    let Some(db) = test_db().await else { return };
    let store = Store::connect(&db.url, 5).await.unwrap();
    let id = store.create(&spec("r"), Origin::Api).await.unwrap().id;
    assert_eq!(store.last_seq(id).await.unwrap(), 0);

    let batch = [update("k1", Some("v1")), update("k2", None)];
    store.write(id, 1, &batch).await.unwrap();
    store.write(id, 1, &batch).await.unwrap();
    assert_eq!(db.events(id).await, ["1 a ADD_ITEM k1=v1", "2 a ADD_ITEM k2="]);
    assert_eq!(store.last_seq(id).await.unwrap(), 2);
    db.drop().await;
}

#[tokio::test]
async fn writer_numbers_events_across_batches_and_skips_unstorable_ones() {
    let Some(db) = test_db().await else { return };
    let store = Store::connect(&db.url, 5).await.unwrap();
    let id = store.create(&spec("r"), Origin::Api).await.unwrap().id;
    let queue = Queue::new(Default::default());
    for e in [
        update("k1", Some("é\"\\,{}")),
        update("k2", Some("a\0b")),
        update("k\0", Some("x")),
        update("k4", Some("")),
    ] {
        queue.push(e);
    }
    queue.close();

    let stats = WriterStats::default();
    let batch = BatchSpec {
        max_items: 3,
        max_delay_ms: 0,
    };
    writer::run(&store, id, 5, batch, &queue, &stats).await.unwrap();
    assert_eq!(
        db.events(id).await,
        [
            "5 a ADD_ITEM k1=é\"\\,{}",
            "6 a SKIPPED k2=",
            "7 a SKIPPED =",
            "8 a ADD_ITEM k4="
        ]
    );
    assert_eq!(stats.written.load(Ordering::Relaxed), 4);
    assert_eq!(stats.skipped.load(Ordering::Relaxed), 2);
    db.drop().await;
}

#[tokio::test]
async fn writer_retries_until_the_database_recovers() {
    let Some(db) = test_db().await else { return };
    let store = Store::connect(&db.url, 5).await.unwrap();
    let id = store.create(&spec("r"), Origin::Api).await.unwrap().id;
    let queue = Queue::new(Default::default());
    queue.push(update("k", Some("v")));
    queue.close();

    let rename = |from: &'static str, to: &'static str| {
        let pool = db.pool.clone();
        async move {
            sqlx::query(&format!("ALTER TABLE {from} RENAME TO {to}"))
                .execute(&pool)
                .await
        }
    };
    rename("recording_events", "hidden").await.unwrap();
    let stats = WriterStats::default();
    let repair = async {
        while stats.last_error.lock().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        rename("hidden", "recording_events").await.unwrap();
    };
    let (result, ()) = tokio::join!(
        writer::run(&store, id, 1, BatchSpec::default(), &queue, &stats),
        repair
    );
    result.unwrap();
    assert_eq!(db.events(id).await, ["1 a ADD_ITEM k=v"]);
    db.drop().await;
}

#[tokio::test]
async fn writer_gives_up_if_the_recording_is_gone() {
    let Some(db) = test_db().await else { return };
    let store = Store::connect(&db.url, 5).await.unwrap();
    let queue = Queue::new(Default::default());
    queue.push(update("k", Some("v")));
    let result = writer::run(
        &store,
        Uuid::new_v4(),
        1,
        BatchSpec::default(),
        &queue,
        &WriterStats::default(),
    )
    .await;
    assert!(matches!(result, Err(RecordingGone)));
    db.drop().await;
}

#[tokio::test]
async fn only_one_server_can_hold_the_lock() {
    let Some(db) = test_db().await else { return };
    let store = Store::connect(&db.url, 5).await.unwrap();
    let held = store.lock(Duration::ZERO).await.unwrap();
    let Err(refused) = store.lock(Duration::ZERO).await else {
        panic!("locked twice")
    };
    assert!(refused.to_string().contains("already serving"), "{refused}");
    drop(held);
    // Released with the connection, which the server may take a moment to notice.
    store.lock(Duration::from_secs(5)).await.unwrap();
    db.drop().await;
}
