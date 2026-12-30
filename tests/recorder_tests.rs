//! Recording from a scripted gateway into a real Postgres.

mod common;

use aeron_cache_recorder::api;
use aeron_cache_recorder::model::{Origin, RecordingSpec};
use aeron_cache_recorder::recorder::{Recorder, RecordingState};
use aeron_cache_recorder::store::Store;
use common::gateway::Gateway;
use common::{eventually, test_db, TestDb};
use reqwest::StatusCode;
use serde_json::{json, Value};

async fn recorder(db: &TestDb) -> Recorder {
    Recorder::new(Store::connect(&db.url, 5).await.unwrap())
}

fn spec(value: Value) -> RecordingSpec {
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn records_updates_from_several_caches() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let recorder = recorder(&db).await;
    let caches = spec(json!({"cacheIds": ["a", "b"], "wsUrl": gateway.url}));
    let id = recorder.create(&caches, Origin::Api).await.unwrap().recording.id;
    gateway.wait_for_connections(2).await;
    assert_eq!(gateway.paths(), ["/api/ws/v1/cache/a", "/api/ws/v1/cache/b"]);
    db.wait_for_events(id, 2).await;

    gateway.put("a", "k", "v1");
    gateway.send("a", "REMOVE_ITEM", Some("k"), Value::Null);
    gateway.send("a", "CLEAR_CACHE", None, Value::Null);
    db.wait_for_events(id, 5).await;
    gateway.put("b", "k", "");
    let events = db.wait_for_events(id, 6).await;
    assert_eq!(
        events[2..],
        [
            "3 a ADD_ITEM k=v1",
            "4 a REMOVE_ITEM k=",
            "5 a CLEAR_CACHE =",
            "6 b ADD_ITEM k="
        ]
    );

    let status = recorder.get(id).await.unwrap().status.unwrap();
    assert!(status.caches.iter().all(|c| c.connected && c.reconnects == 0));
    recorder.stop(id).await.unwrap();
    db.drop().await;
}

#[tokio::test]
async fn records_counters() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let recorder = recorder(&db).await;
    let counters = spec(json!({"kind": "counter", "cacheIds": ["c"], "wsUrl": gateway.url}));
    let id = recorder
        .create(&counters, Origin::Api)
        .await
        .unwrap()
        .recording
        .id;
    gateway.wait_for_connections(1).await;
    assert_eq!(gateway.paths(), ["/api/ws/v1/counter/c"]);
    gateway.send("c", "ADD_ITEM", Some("hits"), json!(-7));
    assert_eq!(
        db.wait_for_events(id, 2).await,
        ["1 c CONNECTED =", "2 c ADD_ITEM hits=-7"]
    );
    recorder.stop(id).await.unwrap();
    db.drop().await;
}

#[tokio::test]
async fn an_outage_is_recorded_as_a_gap() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let recorder = recorder(&db).await;
    let one = spec(json!({"cacheIds": ["a"], "wsUrl": gateway.url}));
    let id = recorder.create(&one, Origin::Api).await.unwrap().recording.id;
    gateway.wait_for_connections(1).await;
    gateway.put("a", "k", "before");
    db.wait_for_events(id, 2).await;

    gateway.go_down().await;
    db.wait_for_events(id, 3).await;
    assert!(!recorder.get(id).await.unwrap().status.unwrap().caches[0].connected);
    gateway.accept();
    gateway.wait_for_connections(1).await;
    gateway.put("a", "k", "after");

    assert_eq!(
        db.wait_for_events(id, 5).await,
        [
            "1 a CONNECTED =",
            "2 a ADD_ITEM k=before",
            "3 a DISCONNECTED =",
            "4 a CONNECTED =",
            "5 a ADD_ITEM k=after"
        ]
    );
    assert_eq!(
        recorder.get(id).await.unwrap().status.unwrap().caches[0].reconnects,
        1
    );
    recorder.stop(id).await.unwrap();
    db.drop().await;
}

#[tokio::test]
async fn starts_once_the_gateway_is_available() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    gateway.go_down().await;
    let recorder = recorder(&db).await;
    let one = spec(json!({"cacheIds": ["a"], "wsUrl": gateway.url}));
    let id = recorder.create(&one, Origin::Api).await.unwrap().recording.id;
    eventually(|| async {
        recorder
            .get(id)
            .await
            .unwrap()
            .status
            .unwrap()
            .last_error
            .is_some()
    })
    .await;
    gateway.accept();
    assert_eq!(db.wait_for_events(id, 1).await, ["1 a CONNECTED ="]);
    recorder.stop(id).await.unwrap();
    db.drop().await;
}

#[tokio::test]
async fn stopping_stores_what_was_received_and_disconnects() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let recorder = recorder(&db).await;
    // A delay long enough that only the stop can cause the write.
    let slow = json!({"cacheIds": ["a"], "wsUrl": gateway.url, "batch": {"maxDelayMs": 60000}});
    let id = recorder
        .create(&spec(slow), Origin::Api)
        .await
        .unwrap()
        .recording
        .id;
    gateway.wait_for_connections(1).await;
    gateway.put("a", "k", "v");
    eventually(|| async { recorder.get(id).await.unwrap().status.unwrap().queued == 2 }).await;
    assert!(db.events(id).await.is_empty());

    let stopped = recorder.stop(id).await.unwrap();
    assert_eq!(stopped.state, RecordingState::Stopped);
    assert!(stopped.status.is_none() && stopped.recording.stopped_at.is_some());
    assert_eq!(db.events(id).await, ["1 a CONNECTED =", "2 a ADD_ITEM k=v"]);
    gateway.wait_for_connections(0).await;
    db.drop().await;
}

#[tokio::test]
async fn a_new_server_resumes_only_what_was_still_recording() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let first = recorder(&db).await;
    let named = |name: &str| spec(json!({"name": name, "cacheIds": [name], "wsUrl": gateway.url}));
    first
        .create_configured(&[named("kept"), named("ended")])
        .await
        .unwrap();
    let cli = first
        .create(&named("cli"), Origin::Cli)
        .await
        .unwrap()
        .recording
        .id;
    let id = |name: &'static str| {
        let store = first.store().clone();
        async move { store.find_by_name(name).await.unwrap().unwrap().id }
    };
    let (kept, ended) = (id("kept").await, id("ended").await);
    for id in [kept, ended, cli] {
        db.wait_for_events(id, 1).await;
    }
    first.stop(ended).await.unwrap();
    first.shutdown().await;
    gateway.wait_for_connections(0).await;

    // The config file still lists both, and has since changed one of them.
    let second = recorder(&db).await;
    let mut changed = named("kept");
    changed.cache_ids.push("extra".into());
    second.resume().await.unwrap();
    second
        .create_configured(&[changed, named("ended")])
        .await
        .unwrap();
    assert_eq!(
        db.wait_for_events(kept, 2).await,
        ["1 kept CONNECTED =", "2 kept CONNECTED ="]
    );
    assert_eq!(gateway.paths(), ["/api/ws/v1/cache/kept"]);
    assert_eq!(second.get(ended).await.unwrap().state, RecordingState::Stopped);

    // One left behind by a `run` that was killed can still be stopped, and so deleted.
    assert_eq!(second.get(cli).await.unwrap().state, RecordingState::Recording);
    assert_eq!(second.stop(cli).await.unwrap().state, RecordingState::Stopped);
    second.stop(kept).await.unwrap();
    db.drop().await;
}

#[tokio::test]
async fn ends_if_deleted_from_the_database() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let recorder = recorder(&db).await;
    let one = spec(json!({"cacheIds": ["a"], "wsUrl": gateway.url}));
    let id = recorder.create(&one, Origin::Cli).await.unwrap().recording.id;
    db.wait_for_events(id, 1).await;
    sqlx::query("DELETE FROM recordings")
        .execute(&db.pool)
        .await
        .unwrap();
    gateway.put("a", "k", "v");
    recorder.ended(id).await;
    gateway.wait_for_connections(0).await;
    db.drop().await;
}

#[tokio::test]
async fn rest_api() {
    let Some(db) = test_db().await else { return };
    let gateway = Gateway::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = api::router(recorder(&db).await);
    tokio::spawn(async move { axum::serve(listener, app).await });
    let http = reqwest::Client::new();
    let recordings = format!("{base}/api/v1/recordings");
    let call = |request: reqwest::RequestBuilder| async move {
        let response = request.send().await.unwrap();
        let status = response.status();
        (status, response.json::<Value>().await.unwrap_or_default())
    };

    let body = json!({"name": "r", "labels": {"team": "x"}, "cacheIds": ["a"], "wsUrl": gateway.url});
    let (status, created) = call(http.post(&recordings).json(&body)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(
        (&created["state"], &created["origin"]),
        (&json!("recording"), &json!("api"))
    );
    assert_eq!(created["spec"]["labels"], body["labels"]);
    let one = format!("{recordings}/{}", created["id"].as_str().unwrap());
    db.wait_for_events(created["id"].as_str().unwrap().parse().unwrap(), 1)
        .await;

    // Mistakes are explained.
    for (body, expected, message) in [
        (body.clone(), StatusCode::CONFLICT, "already has this name"),
        (
            json!({"cacheIds": [], "wsUrl": "ws://h"}),
            StatusCode::BAD_REQUEST,
            "at least one cache",
        ),
        (json!({"cacheIds": ["a"]}), StatusCode::BAD_REQUEST, "wsUrl"),
    ] {
        let (status, response) = call(http.post(&recordings).json(&body)).await;
        assert_eq!(status, expected);
        assert!(
            response["error"].as_str().unwrap().contains(message),
            "{response}"
        );
    }
    assert_eq!(
        call(http.get(format!("{recordings}/nonsense"))).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(call(http.delete(&one)).await.0, StatusCode::CONFLICT);

    let (_, list) = call(http.get(&recordings)).await;
    assert_eq!(list.as_array().unwrap().len(), 1);
    let metrics = http
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains(r#"name="r",cache="a"} 1"#), "{metrics}");
    for path in ["healthz", "readyz", "openapi.json", "openapi.yaml"] {
        assert_eq!(
            http.get(format!("{base}/{path}")).send().await.unwrap().status(),
            StatusCode::OK,
            "{path}"
        );
    }

    let (status, stopped) = call(http.post(format!("{one}/stop"))).await;
    assert_eq!((status, &stopped["state"]), (StatusCode::OK, &json!("stopped")));
    assert_eq!(call(http.post(format!("{one}/stop"))).await.0, StatusCode::OK);
    assert_eq!(call(http.get(&one)).await.1["status"], Value::Null);
    assert_eq!(call(http.delete(&one)).await.0, StatusCode::NO_CONTENT);
    assert_eq!(call(http.get(&one)).await.0, StatusCode::NOT_FOUND);
    db.drop().await;
}
