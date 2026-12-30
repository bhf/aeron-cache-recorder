//! Shared by the integration tests. They need Postgres at `TEST_DATABASE_URL`, as a user that may create
//! databases, and are skipped without it, except on CI.
#![allow(dead_code)]

pub mod gateway;
pub mod proxy;

use std::future::Future;
use std::time::{Duration, Instant};

use sqlx::{Connection, Executor, PgConnection, PgPool};
use uuid::Uuid;

/// A database of its own for one test.
pub struct TestDb {
    pub url: String,
    pub pool: PgPool,
    admin_url: String,
    name: String,
}

pub async fn test_db() -> Option<TestDb> {
    let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
        assert!(
            std::env::var("CI").is_err(),
            "TEST_DATABASE_URL must be set on CI"
        );
        eprintln!("skipping: set TEST_DATABASE_URL to run the database tests");
        return None;
    };
    let name = format!("recorder_test_{}", Uuid::new_v4().simple());
    let mut admin = PgConnection::connect(&admin_url)
        .await
        .expect("connect to TEST_DATABASE_URL");
    admin
        .execute(format!("CREATE DATABASE {name}").as_str())
        .await
        .expect("create test database");
    let mut url = url::Url::parse(&admin_url).expect("TEST_DATABASE_URL");
    url.set_path(&name);
    let url = url.to_string();
    let pool = PgPool::connect(&url).await.expect("connect to test database");
    Some(TestDb {
        url,
        pool,
        admin_url,
        name,
    })
}

impl TestDb {
    /// Remove the database. Not called when a test fails, which leaves it for inspection.
    pub async fn drop(self) {
        self.pool.close().await;
        let mut admin = PgConnection::connect(&self.admin_url).await.unwrap();
        let sql = format!("DROP DATABASE {} WITH (FORCE)", self.name);
        admin.execute(sql.as_str()).await.unwrap();
    }

    /// Wait until a recording has `count` events, and return them.
    pub async fn wait_for_events(&self, id: Uuid, count: usize) -> Vec<String> {
        eventually(|| async { self.events(id).await.len() >= count }).await;
        self.events(id).await
    }

    /// A recording's events in order, as `seq cache TYPE key=value`.
    pub async fn events(&self, id: Uuid) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT concat(seq, ' ', cache_id, ' ', event_type, ' ', item_key, '=', item_value) \
             FROM recording_events WHERE recording_id = $1 ORDER BY seq",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }
}

/// Wait for `condition` to hold.
pub async fn eventually<F: Future<Output = bool>>(mut condition: impl FnMut() -> F) {
    let start = Instant::now();
    while !condition().await {
        assert!(start.elapsed() < Duration::from_secs(20), "timed out waiting");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
