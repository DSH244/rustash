//! Metrics endpoint and retention behavior against a real router, engine, and SQLite DB.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::params;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use rustash::{
    bootstrap, build_router, config::Config, engine::Engine, http::AppState, open_db, retention, Db,
};

const TOKEN: &str = "test-token-1234567890";
static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn test_config() -> Config {
    Config {
        default_max_retries: 3,
        max_retries: 100,
        max_http_timeout_ms: 1_000,
        lease_ms: 1_500,
        lease_renew_interval_ms: -1,
        dispatch_batch_limit: 8,
        dispatch_tick_ms: 40,
        scheduler_tick_ms: 15_000,
        retention_tick_ms: 600_000,
        tenant_parallelism_max: 1024,
        delivery_slots: 32,
        delivery_pool_max_idle: 8,
        delivery_pool_idle_ms: 4_000,
        max_response_body_bytes: 1024 * 1024,
        event_body_max_bytes: 32 * 1024,
        max_body_bytes: 1024 * 1024,
        log_retention_days: 14,
        dlq_retention_days: 7,
        dedupe_window_secs: 600,
        allow_private_destinations: true,
        destination_allow_cidrs: String::new(),
        destination_block_cidrs: String::new(),
        region: "test-region".into(),
        database_url: ":memory:".into(),
        port: 0,
        qstash_token: Some(TOKEN.into()),
        qstash_current_signing_key: Some("cur-test-key".into()),
        qstash_next_signing_key: Some("next-test-key".into()),
        run_migrations_on_start: true,
        admin_token: None,
        log_level: "off".into(),
        seed_preset: None,
        seed_base_url: None,
        seed_schedules_json: None,
        workflow_run_stuck_hours: 24,
        workflow_run_retention_days: 7,
    }
}

type Script = VecDeque<(u16, String)>;

struct Sink {
    addr: SocketAddr,
    seen: Arc<Mutex<usize>>,
    script: Arc<Mutex<Script>>,
}

impl Sink {
    async fn start() -> Sink {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(0usize));
        let script = Arc::new(Mutex::new(VecDeque::new()));
        let (seen_task, script_task) = (seen.clone(), script.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let (seen, script) = (seen_task.clone(), script_task.clone());
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let head_end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]);
                    let content_length = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            if name.eq_ignore_ascii_case("content-length") {
                                value.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    let mut body_len = buf.len().saturating_sub(head_end);
                    while body_len < content_length {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => body_len += n,
                        }
                    }
                    let (status, response_body) = script
                        .lock()
                        .unwrap()
                        .pop_front()
                        .unwrap_or((200, "ok".to_string()));
                    *seen.lock().unwrap() += 1;
                    let response = format!(
                        "HTTP/1.1 {status} MOCKED\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        response_body.len()
                    );
                    let _ = sock.write_all(response.as_bytes()).await;
                    let _ = sock.write_all(response_body.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Sink { addr, seen, script }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn push_response(&self, status: u16, body: &str) {
        self.script
            .lock()
            .unwrap()
            .push_back((status, body.to_string()));
    }

    fn seen_len(&self) -> usize {
        *self.seen.lock().unwrap()
    }
}

struct TestApp {
    base: String,
    db: Db,
    config: Arc<Config>,
    client: reqwest::Client,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl TestApp {
    async fn start() -> TestApp {
        let config = Arc::new(test_config());
        let db = open_db(&config.sqlite_path());
        bootstrap(&db, &config).expect("bootstrap");
        let engine = Engine::new(db.clone(), config.clone());
        let handles = engine.spawn();
        let state = AppState {
            db: db.clone(),
            config: config.clone(),
            engine,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });
        TestApp {
            base: format!("http://{}", addr),
            db,
            config,
            client: reqwest::Client::new(),
            handles,
        }
    }

    fn req(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{}", self.base, path))
            .bearer_auth(TOKEN)
    }

    async fn publish(&self, destination: &str, body: &str, headers: &[(&str, &str)]) -> Value {
        let mut req = self
            .req(
                reqwest::Method::POST,
                &format!("/v2/publish/{}", destination),
            )
            .body(body.to_string());
        for (name, value) in headers {
            req = req.header(*name, *value);
        }
        let response = req.send().await.unwrap();
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        assert_eq!(status, 201, "publish {destination}: body={text}");
        serde_json::from_str(&text).expect("publish json")
    }

    async fn metrics(&self) -> String {
        let response = self
            .client
            .get(format!("{}/metrics", self.base))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        response.text().await.unwrap()
    }

    fn stop_engine(&mut self) {
        for handle in self.handles.drain(..) {
            handle.abort();
        }
    }

    fn message_id(value: &Value) -> String {
        value["messageId"].as_str().expect("messageId").to_string()
    }
}

async fn wait_until(what: &str, timeout_ms: u64, mut check: impl FnMut() -> bool) {
    let deadline = epoch_ms() + timeout_ms as i64;
    loop {
        if check() {
            return;
        }
        if epoch_ms() > deadline {
            panic!("timeout waiting for: {what}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn count(db: &Db, sql: &str, id: &str) -> i64 {
    db.conn
        .lock()
        .unwrap()
        .query_row(sql, [id], |row| row.get(0))
        .unwrap_or(0)
}

fn metric_value(text: &str, series: &str) -> f64 {
    text.lines()
        .find_map(|line| {
            let mut parts = line.split_whitespace();
            if parts.next() != Some(series) {
                return None;
            }
            parts.next()?.parse::<f64>().ok()
        })
        .unwrap_or_else(|| panic!("missing metric {series} in:\n{text}"))
}

#[tokio::test]
async fn metrics_endpoint_is_public_and_exports_prometheus_text() {
    let _guard = TEST_LOCK.lock().await;
    let app = TestApp::start().await;
    let response = app
        .client
        .get(format!("{}/metrics", app.base))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let text = response.text().await.unwrap();
    for name in [
        "rustash_messages_due",
        "rustash_messages_delayed",
        "rustash_messages_leased",
        "rustash_oldest_due_message_age_seconds",
        "rustash_dlq_messages",
        "rustash_dlq_messages_by_kind",
        "rustash_deliveries_succeeded_total",
        "rustash_deliveries_retried_total",
        "rustash_deliveries_failed_total",
        "rustash_delivery_duration_ms_sum",
        "rustash_delivery_duration_ms_count",
        "rustash_delivery_latency_ms_sum",
        "rustash_delivery_latency_ms_count",
        "rustash_db_size_bytes",
        "rustash_db_freelist_count",
        "rustash_retention_deleted_rows_total",
        "rustash_retention_updated_rows_total",
        "rustash_retention_last_run_timestamp_seconds",
    ] {
        assert!(text.contains(name), "missing {name} in:\n{text}");
    }
    for (name, kind) in [
        ("rustash_messages_due", "gauge"),
        ("rustash_messages_delayed", "gauge"),
        ("rustash_messages_leased", "gauge"),
        ("rustash_oldest_due_message_age_seconds", "gauge"),
        ("rustash_dlq_messages", "gauge"),
        ("rustash_dlq_messages_by_kind", "gauge"),
        ("rustash_deliveries_succeeded_total", "counter"),
        ("rustash_deliveries_retried_total", "counter"),
        ("rustash_deliveries_failed_total", "counter"),
        ("rustash_delivery_duration_ms", "summary"),
        ("rustash_delivery_latency_ms", "summary"),
        ("rustash_db_size_bytes", "gauge"),
        ("rustash_db_freelist_count", "gauge"),
        ("rustash_retention_deleted_rows_total", "counter"),
        ("rustash_retention_updated_rows_total", "counter"),
        ("rustash_retention_last_run_timestamp_seconds", "gauge"),
    ] {
        assert!(
            text.contains(&format!("# TYPE {name} {kind}\n")),
            "missing TYPE {kind} for {name} in:\n{text}"
        );
    }
    for name in [
        "rustash_messages_due",
        "rustash_messages_delayed",
        "rustash_messages_leased",
        "rustash_oldest_due_message_age_seconds",
        "rustash_dlq_messages",
        "rustash_db_size_bytes",
        "rustash_db_freelist_count",
    ] {
        assert_eq!(metric_value(&text, name), 0.0, "{name} should start at 0");
    }
}

#[tokio::test]
async fn delivery_counters_and_dlq_gauges_match_sqlite() {
    let _guard = TEST_LOCK.lock().await;
    let mut app = TestApp::start().await;
    let before = app.metrics().await;
    let before_succeeded = metric_value(&before, "rustash_deliveries_succeeded_total");
    let before_retried = metric_value(&before, "rustash_deliveries_retried_total");
    let before_failed = metric_value(&before, "rustash_deliveries_failed_total");
    let before_duration_count = metric_value(&before, "rustash_delivery_duration_ms_count");
    let before_latency_count = metric_value(&before, "rustash_delivery_latency_ms_count");

    let retry_sink = Sink::start().await;
    retry_sink.push_response(500, "retry");
    retry_sink.push_response(200, "ok");
    let exhaust_sink = Sink::start().await;
    exhaust_sink.push_response(500, "exhaust 1");
    exhaust_sink.push_response(500, "exhaust 2");
    let callback_sink = Sink::start().await;
    callback_sink.push_response(500, "source failed");
    callback_sink.push_response(500, "callback failed");

    let retry_message = app
        .publish(
            &retry_sink.url("/retry"),
            "retry-body",
            &[("Upstash-Retries", "1"), ("Upstash-Retry-Delay", "10")],
        )
        .await;
    let retry_id = TestApp::message_id(&retry_message);
    let exhaust_message = app
        .publish(
            &exhaust_sink.url("/exhaust"),
            "exhaust-body",
            &[("Upstash-Retries", "1"), ("Upstash-Retry-Delay", "10")],
        )
        .await;
    let exhaust_id = TestApp::message_id(&exhaust_message);
    let callback_url = callback_sink.url("/failure-callback");
    let source_message = app
        .publish(
            &callback_sink.url("/source"),
            "source-body",
            &[
                ("Upstash-Retries", "0"),
                ("Upstash-Failure-Callback", &callback_url),
            ],
        )
        .await;
    let source_id = TestApp::message_id(&source_message);

    wait_until("retry then success", 6_000, || {
        retry_sink.seen_len() >= 2
            && count(
                &app.db,
                "SELECT COUNT(*) FROM messages WHERE id = ?1",
                &retry_id,
            ) == 0
    })
    .await;
    wait_until("exhausted message in DLQ", 6_000, || {
        exhaust_sink.seen_len() >= 2
            && count(
                &app.db,
                "SELECT COUNT(*) FROM dlq_messages WHERE message_id = ?1",
                &exhaust_id,
            ) == 1
    })
    .await;
    wait_until("source and failure callback in DLQ", 6_000, || {
        callback_sink.seen_len() >= 2
            && count(
                &app.db,
                "SELECT COUNT(*) FROM dlq_messages WHERE message_id = ?1",
                &source_id,
            ) == 1
            && count(
                &app.db,
                "SELECT COUNT(*) FROM dlq_messages WHERE kind = ?1",
                "failure_callback",
            ) == 1
    })
    .await;

    app.stop_engine();
    let now = epoch_ms();
    {
        let conn = app.db.conn.lock().unwrap();
        for (id, state, not_before) in [
            ("due-old", "pending", now - 12_000),
            ("due-new", "pending", now - 5_000),
            ("delayed", "pending", now + 60_000),
            ("leased", "leased", now),
        ] {
            conn.execute(
                "INSERT INTO messages (id, tenant_id, state, url, method, max_retries, not_before, created_at) VALUES (?1, 't1', ?2, 'http://example.invalid/', 'POST', 0, ?3, ?4)",
                params![id, state, not_before, now],
            )
            .unwrap();
        }
    }

    let text = app.metrics().await;
    let (due, delayed, leased, oldest_ms, dlq_total, dlq_message, dlq_failure_callback) = {
        let conn = app.db.conn.lock().unwrap();
        let now = epoch_ms();
        let backlog = conn
            .query_row(
                "SELECT
                     COALESCE(SUM(state = 'pending' AND not_before <= ?1), 0),
                     COALESCE(SUM(state = 'pending' AND not_before > ?1), 0),
                     COALESCE(SUM(state = 'leased'), 0),
                     COALESCE(MAX(CASE
                         WHEN state = 'pending' AND not_before <= ?1 THEN ?1 - not_before
                         ELSE 0
                     END), 0)
                 FROM messages",
                [now],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )
            .unwrap();
        let dlq_total: i64 = conn
            .query_row("SELECT COUNT(*) FROM dlq_messages", [], |row| row.get(0))
            .unwrap();
        let dlq_message: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM dlq_messages WHERE kind = 'message'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let dlq_failure_callback: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM dlq_messages WHERE kind = 'failure_callback'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        (
            backlog.0,
            backlog.1,
            backlog.2,
            backlog.3,
            dlq_total,
            dlq_message,
            dlq_failure_callback,
        )
    };

    assert_eq!(metric_value(&text, "rustash_messages_due") as i64, due);
    assert_eq!(
        metric_value(&text, "rustash_messages_delayed") as i64,
        delayed
    );
    assert_eq!(
        metric_value(&text, "rustash_messages_leased") as i64,
        leased
    );
    let oldest_metric = metric_value(&text, "rustash_oldest_due_message_age_seconds");
    let oldest_sql = oldest_ms as f64 / 1000.0;
    assert!(
        (oldest_metric - oldest_sql).abs() <= 2.0,
        "oldest due age metric={oldest_metric}, sql={oldest_sql}"
    );
    assert_eq!(
        metric_value(&text, "rustash_dlq_messages") as i64,
        dlq_total
    );
    assert_eq!(
        metric_value(&text, r#"rustash_dlq_messages_by_kind{kind="message"}"#) as i64,
        dlq_message
    );
    assert_eq!(
        metric_value(
            &text,
            r#"rustash_dlq_messages_by_kind{kind="failure_callback"}"#
        ) as i64,
        dlq_failure_callback
    );
    assert_eq!(dlq_message, 2);
    assert_eq!(dlq_failure_callback, 1);

    assert_eq!(
        metric_value(&text, "rustash_deliveries_succeeded_total") - before_succeeded,
        1.0
    );
    assert_eq!(
        metric_value(&text, "rustash_deliveries_retried_total") - before_retried,
        2.0,
        "one retry each for the retry-then-success and exhausted messages"
    );
    assert_eq!(
        metric_value(&text, "rustash_deliveries_failed_total") - before_failed,
        3.0,
        "the exhausted message, the failed source, and its failed callback"
    );
    assert_eq!(
        metric_value(&text, "rustash_delivery_duration_ms_count") - before_duration_count,
        6.0
    );
    assert_eq!(
        metric_value(&text, "rustash_delivery_latency_ms_count") - before_latency_count,
        6.0
    );
}

#[tokio::test]
async fn oversized_response_body_is_not_copied_into_message_events() {
    let _guard = TEST_LOCK.lock().await;
    let app = TestApp::start().await;
    let sink = Sink::start().await;
    let large_body = "x".repeat(64 * 1024);
    sink.push_response(500, &large_body);

    let published = app
        .publish(
            &sink.url("/large-response"),
            "request-body",
            &[("Upstash-Retries", "0")],
        )
        .await;
    let message_id = TestApp::message_id(&published);
    wait_until("large response in DLQ", 6_000, || {
        count(
            &app.db,
            "SELECT COUNT(*) FROM dlq_messages WHERE message_id = ?1",
            &message_id,
        ) == 1
    })
    .await;

    let conn = app.db.conn.lock().unwrap();
    let event_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM message_events WHERE message_id = ?1 AND state = 'FAILED'",
            [&message_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(event_count, 1, "the failed lifecycle event is retained");
    let event_body: Option<String> = conn
        .query_row(
            "SELECT response_body_base64 FROM message_events WHERE message_id = ?1 AND state = 'FAILED'",
            [&message_id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        event_body.is_none(),
        "an over-32KiB response body must not be copied into message_events"
    );
    let dlq_body: Option<Vec<u8>> = conn
        .query_row(
            "SELECT response_body FROM dlq_messages WHERE message_id = ?1",
            [&message_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        dlq_body.as_deref(),
        Some(large_body.as_bytes()),
        "the DLQ snapshot keeps the complete response within MAX_RESPONSE_BODY_BYTES"
    );
}

#[tokio::test]
async fn retention_clears_old_event_response_bodies_and_exposes_counts() {
    let _guard = TEST_LOCK.lock().await;
    let app = TestApp::start().await;
    let now = epoch_ms();
    let old_one = now - 25 * 3_600_000;
    let old_two = now - 30 * 3_600_000;
    let fresh = now - 3_600_000;
    {
        let conn = app.db.conn.lock().unwrap();
        for (time, message_id, body) in [
            (old_one, "old-1", "b2xk"),
            (old_two, "old-2", "b2xk"),
            (fresh, "fresh", "bmV3"),
        ] {
            conn.execute(
                "INSERT INTO message_events (tenant_id, time, message_id, state, url, method, max_retries, response_body_base64) VALUES ('t1', ?1, ?2, 'DELIVERED', 'http://example.invalid/', 'POST', 0, ?3)",
                params![time, message_id, body],
            )
            .unwrap();
        }
    }

    let before = app.metrics().await;
    let before_updated = metric_value(
        &before,
        r#"rustash_retention_updated_rows_total{target="event_response_bodies"}"#,
    );
    let counts = {
        let conn = app.db.conn.lock().unwrap();
        retention::sweep(&conn, &app.config, now)
    };
    assert_eq!(counts.event_response_bodies, 2);
    assert_eq!(counts.events, 0);

    {
        let conn = app.db.conn.lock().unwrap();
        let old_bodies: Vec<(String, Option<String>)> = conn
            .prepare(
                "SELECT message_id, response_body_base64 FROM message_events WHERE message_id IN ('old-1', 'old-2') ORDER BY message_id",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert_eq!(
            old_bodies,
            vec![("old-1".to_string(), None), ("old-2".to_string(), None),]
        );
        let fresh_body: Option<String> = conn
            .query_row(
                "SELECT response_body_base64 FROM message_events WHERE message_id = 'fresh'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(fresh_body.as_deref(), Some("bmV3"));
        let metadata_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM message_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(metadata_rows, 3, "event metadata rows are retained");
    }

    let after = app.metrics().await;
    let after_updated = metric_value(
        &after,
        r#"rustash_retention_updated_rows_total{target="event_response_bodies"}"#,
    );
    assert_eq!(after_updated - before_updated, 2.0);
    let last_run = metric_value(&after, "rustash_retention_last_run_timestamp_seconds");
    assert!(
        last_run >= now as f64 / 1000.0 - 1.0,
        "last retention timestamp={last_run}"
    );
}
