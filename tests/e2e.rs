//! The compiled binary recording from a real Aeron Cache.
//!
//! Skipped unless `RECORDER_E2E_WS_URL` is set. `scripts/e2e.sh` provides a gateway and runs this.

mod common;

use std::path::PathBuf;
use std::process::Stdio;

use aeron_cache_embedded_client::AeronBidiClient;
use common::{test_db, TestDb};
use serde_json::{json, Value};
use uuid::Uuid;

/// Record one cache with `run` while `changes` is made to it, then interrupt it. Returns the events.
async fn record(
    db: &TestDb,
    kind: &str,
    cache_id: &str,
    ws_url: &str,
    changes: fn(&AeronBidiClient, &str),
) -> Vec<String> {
    let spec: PathBuf = std::env::temp_dir().join(format!("{cache_id}.yaml"));
    let yaml = json!({"kind": kind, "cacheIds": [cache_id], "wsUrl": ws_url});
    std::fs::write(&spec, yaml.to_string()).unwrap();
    let recorder = tokio::process::Command::new(env!("CARGO_BIN_EXE_aeron-cache-recorder"))
        .args(["run", "--spec"])
        .arg(&spec)
        .env("DATABASE_URL", &db.url)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let sql = "SELECT recording_id FROM recording_events WHERE cache_id = $1 AND event_type = 'CONNECTED'";
    let id: Uuid = loop {
        // The table does not exist until the recorder creates it.
        if let Ok(Some(id)) = sqlx::query_scalar(sql)
            .bind(cache_id)
            .fetch_optional(&db.pool)
            .await
        {
            break id;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    // `CONNECTED` slightly precedes the server registering the subscription.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let (url, cache) = (ws_url.to_string(), cache_id.to_string());
    tokio::task::spawn_blocking(move || changes(&AeronBidiClient::connect(&url).unwrap(), &cache))
        .await
        .unwrap();
    db.wait_for_events(id, 5).await;

    let pid = recorder.id().unwrap().to_string();
    assert!(std::process::Command::new("kill")
        .args(["-INT", &pid])
        .status()
        .unwrap()
        .success());
    let output = recorder.wait_with_output().await.unwrap();
    assert!(output.status.success());
    let info: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!((&info["state"], &info["id"]), (&json!("stopped"), &json!(id)));
    std::fs::remove_file(spec).unwrap();
    db.events(id).await
}

#[tokio::test]
async fn records_caches_and_counters_from_a_real_gateway() {
    let Ok(ws_url) = std::env::var("RECORDER_E2E_WS_URL") else {
        eprintln!("skipping: set RECORDER_E2E_WS_URL to run the end-to-end test");
        return;
    };
    let db = test_db().await.expect("TEST_DATABASE_URL is required");
    let unique = Uuid::new_v4().simple().to_string();
    let (cache, counters) = (format!("e2e-{unique}"), format!("e2e-counters-{unique}"));
    let setup = (ws_url.clone(), cache.clone(), counters.clone());
    tokio::task::spawn_blocking(move || {
        let client = AeronBidiClient::connect(&setup.0).unwrap();
        client.create_cache(&setup.1).unwrap();
        client.put_item(&setup.1, "before", "not recorded").unwrap();
        client.create_counter_cache(&setup.2).unwrap();
    })
    .await
    .unwrap();

    let events = record(&db, "cache", &cache, &ws_url, |client, id| {
        client.put_item(id, "k", "v").unwrap();
        client.put_item(id, "json", r#"{"a":"é"}"#).unwrap();
        client.delete_item(id, "k").unwrap();
        client.clear_cache(id).unwrap();
    });
    let expected = [
        "CONNECTED =",
        "ADD_ITEM k=v",
        r#"ADD_ITEM json={"a":"é"}"#,
        "REMOVE_ITEM k=",
        "CLEAR_CACHE =",
    ];
    let number = |cache: &str, events: &[&str]| -> Vec<String> {
        events
            .iter()
            .enumerate()
            .map(|(i, e)| format!("{} {cache} {e}", i + 1))
            .collect()
    };
    assert_eq!(events.await, number(&cache, &expected));

    let events = record(&db, "counter", &counters, &ws_url, |client, id| {
        client.put_counter(id, "hits", 5).unwrap();
        client.increment_counter(id, "hits", 2).unwrap();
        client.decrement_counter(id, "hits", 10).unwrap();
        client.delete_counter(id, "hits").unwrap();
    });
    let expected = [
        "CONNECTED =",
        "ADD_ITEM hits=5",
        "ADD_ITEM hits=7",
        "ADD_ITEM hits=-3",
        "REMOVE_ITEM hits=",
    ];
    assert_eq!(events.await, number(&counters, &expected));
    db.drop().await;
}
