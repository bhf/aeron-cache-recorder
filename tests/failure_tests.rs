//! What happens to a recording when the database or the recorder itself fails.

mod common;

use std::process::Stdio;
use std::time::Duration;

use aeron_cache_recorder::model::{Origin, RecordingSpec};
use aeron_cache_recorder::queue::Limits;
use aeron_cache_recorder::recorder::{Recorder, RecordingState};
use aeron_cache_recorder::store::Store;
use common::gateway::Gateway;
use common::proxy::Proxy;
use common::{eventually, test_db, TestDb};
use serde_json::json;
use uuid::Uuid;

/// A recorder whose database connection the test controls, and a recording it has connected.
async fn recording_through_proxy(db: &TestDb, gateway: &Gateway, limits: Limits) -> (Recorder, Proxy, Uuid) {
    let mut url = url::Url::parse(&db.url).unwrap();
    let target = format!("{}:{}", url.host_str().unwrap(), url.port().unwrap_or(5432));
    let proxy = Proxy::start(target).await;
    url.set_host(Some("127.0.0.1")).unwrap();
    url.set_port(Some(proxy.port)).unwrap();
    let store = Store::connect(url.as_str(), 5).await.unwrap();
    let recorder = Recorder::new(store).with_queue_limits(limits);
    let spec: RecordingSpec =
        serde_json::from_value(json!({"cacheIds": ["a"], "wsUrl": gateway.url, "batch": {"maxItems": 7}}))
            .unwrap();
    let id = recorder.create(&spec, Origin::Api).await.unwrap().recording.id;
    gateway.wait_for_connections(1).await;
    db.wait_for_events(id, 1).await;
    (recorder, proxy, id)
}

fn queued(recorder: &Recorder) -> u64 {
    recorder.statuses()[0].2.queued
}

#[tokio::test]
async fn a_database_outage_loses_and_duplicates_nothing() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let (recorder, proxy, id) = recording_through_proxy(&db, &gateway, Limits::default()).await;

    // Cut the connection while writes are in progress, so that some have an unknown outcome.
    for i in 0..200 {
        gateway.put("a", &i.to_string(), "v");
        if i == 100 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            proxy.cut();
        }
    }
    eventually(|| async { queued(&recorder) > 0 && recorder.statuses()[0].2.last_error.is_some() }).await;
    assert!(
        recorder.statuses()[0].2.caches[0].connected,
        "the cache connection is unaffected"
    );
    proxy.restore();

    let mut expected = vec!["1 a CONNECTED =".to_string()];
    expected.extend((0..200).map(|i| format!("{} a ADD_ITEM {i}=v", i + 2)));
    assert_eq!(db.wait_for_events(id, 201).await, expected);
    recorder.stop(id).await.unwrap();
    db.drop().await;
}

#[tokio::test]
async fn an_outage_longer_than_the_queue_is_recorded_as_dropped() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let limits = Limits {
        events: 10,
        ..Limits::default()
    };
    let (recorder, proxy, id) = recording_through_proxy(&db, &gateway, limits).await;
    proxy.cut();
    // Once this write is being retried, the queue is empty and nothing leaves it.
    gateway.put("a", "first", "v");
    eventually(|| async { recorder.statuses()[0].2.last_error.is_some() }).await;
    for i in 0..50 {
        gateway.put("a", &i.to_string(), "v");
    }
    eventually(|| async { recorder.statuses()[0].2.dropped == 40 }).await;
    assert_eq!(queued(&recorder), 10);
    proxy.restore();
    eventually(|| async { queued(&recorder) == 0 }).await;
    gateway.put("a", "last", "v");

    // Everything up to where the queue filled, how much was lost, and then what followed.
    let events = db.wait_for_events(id, 14).await;
    assert_eq!(
        events[10..],
        [
            "11 a ADD_ITEM 8=v",
            "12 a ADD_ITEM 9=v",
            "13 a DROPPED =40",
            "14 a ADD_ITEM last=v"
        ]
    );
    recorder.stop(id).await.unwrap();
    db.drop().await;
}

#[tokio::test]
async fn a_stop_during_an_outage_completes_afterwards() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let (recorder, proxy, id) = recording_through_proxy(&db, &gateway, Limits::default()).await;
    proxy.cut();
    gateway.put("a", "k", "v");
    eventually(|| async { recorder.statuses()[0].2.last_error.is_some() }).await;

    let stop = tokio::spawn({
        let recorder = recorder.clone();
        async move { recorder.stop(id).await }
    });
    // Updates stop at once, even though the stop itself has to wait.
    gateway.wait_for_connections(0).await;
    proxy.restore();
    assert_eq!(stop.await.unwrap().unwrap().state, RecordingState::Stopped);
    assert_eq!(db.events(id).await, ["1 a CONNECTED =", "2 a ADD_ITEM k=v"]);
    db.drop().await;
}

#[tokio::test]
async fn the_serve_lock_survives_losing_its_connection() {
    let Some(db) = test_db().await else { return };
    let store = Store::connect(&db.url, 5).await.unwrap();
    let mut hold = tokio::spawn(store.lock(Duration::ZERO).await.unwrap().hold());
    let holder = || async {
        let sql = "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND database = \
                   (SELECT oid FROM pg_database WHERE datname = current_database())";
        sqlx::query_scalar::<_, i32>(sql)
            .fetch_optional(&db.pool)
            .await
            .unwrap()
    };
    let first = holder().await.expect("locked");
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(first)
        .execute(&db.pool)
        .await
        .unwrap();
    eventually(|| async { holder().await.is_some_and(|pid| pid != first) }).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut hold)
            .await
            .is_err(),
        "still held"
    );
    hold.abort();
    let _ = hold.await;
    db.drop().await;
}

#[tokio::test]
async fn a_killed_server_resumes_when_restarted() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let config = std::env::temp_dir().join(format!("recorder-{}.yaml", Uuid::new_v4()));
    let yaml = json!({
        "server": {"restAddr": "127.0.0.1:0"},
        "recordings": [{"name": "r", "cacheIds": ["a"], "wsUrl": gateway.url}],
    });
    std::fs::write(&config, yaml.to_string()).unwrap();
    let serve = || {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_aeron-cache-recorder"))
            .args(["serve", "--config"])
            .arg(&config)
            .env("DATABASE_URL", &db.url)
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };

    let mut first = serve();
    gateway.wait_for_connections(1).await;
    gateway.put("a", "k", "1");
    let store = Store::connect(&db.url, 1).await.unwrap();
    let id = store.find_by_name("r").await.unwrap().unwrap().id;
    db.wait_for_events(id, 2).await;
    first.kill().await.unwrap();
    gateway.wait_for_connections(0).await;

    let mut second = serve();
    gateway.wait_for_connections(1).await;
    gateway.put("a", "k", "2");
    db.wait_for_events(id, 4).await;

    // A normal termination also leaves it to be resumed.
    let pid = second.id().unwrap().to_string();
    assert!(std::process::Command::new("kill")
        .arg(pid)
        .status()
        .unwrap()
        .success());
    assert!(second.wait().await.unwrap().success());
    assert_eq!(store.resumable().await.unwrap().len(), 1);
    assert_eq!(
        db.events(id).await,
        [
            "1 a CONNECTED =",
            "2 a ADD_ITEM k=1",
            "3 a CONNECTED =",
            "4 a ADD_ITEM k=2"
        ]
    );
    std::fs::remove_file(config).unwrap();
    db.drop().await;
}
