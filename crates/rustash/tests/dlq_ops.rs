//! DLQ visibility, filtering, and safe/rate-limited bulk replay tests.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use rustash::{
    bootstrap, build_router, config::Config, engine::Engine, http::AppState, open_db, Db,
};

const TOKEN: &str = "test-token-1234567890";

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

#[derive(Clone)]
struct Sink {
    addr: SocketAddr,
    status: Arc<AtomicU16>,
    delay_ms: Arc<AtomicU64>,
}

impl Sink {
    async fn start() -> Sink {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let status = Arc::new(AtomicU16::new(200));
        let delay_ms = Arc::new(AtomicU64::new(0));
        let (st, de) = (status.clone(), delay_ms.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let (st, de) = (st.clone(), de.clone());
                tokio::spawn(async move {
                    let mut buf: Vec<u8> = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                buf.extend_from_slice(&chunk[..n]);
                                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                    break;
                                }
                            }
                        }
                    }
                    let d = de.load(Ordering::SeqCst);
                    if d > 0 {
                        tokio::time::sleep(Duration::from_millis(d)).await;
                    }
                    let code = st.load(Ordering::SeqCst);
                    let body = if code >= 400 { "fail" } else { "ok" };
                    let out = format!(
                        "HTTP/1.1 {} MOCKED\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        code,
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(out.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Sink {
            addr,
            status,
            delay_ms,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn set_status(&self, code: u16) {
        self.status.store(code, Ordering::SeqCst);
    }

    fn set_delay(&self, ms: u64) {
        self.delay_ms.store(ms, Ordering::SeqCst);
    }
}

struct TestApp {
    base: String,
    db: Db,
    client: reqwest::Client,
}

impl TestApp {
    async fn start() -> TestApp {
        let config = Arc::new(test_config());
        let db = open_db(":memory:");
        bootstrap(&db, &config).expect("bootstrap");
        let engine = Engine::new(db.clone(), config.clone());
        engine.spawn();
        let state = AppState {
            db: db.clone(),
            config,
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
            client: reqwest::Client::new(),
        }
    }

    fn req(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{}", self.base, path))
            .bearer_auth(TOKEN)
    }

    async fn get_json(&self, path: &str) -> Value {
        let r = self.req(reqwest::Method::GET, path).send().await.unwrap();
        assert_eq!(r.status(), 200, "GET {path}");
        r.json().await.unwrap()
    }

    async fn publish(&self, destination: &str, body: &str, headers: &[(&str, &str)]) -> Value {
        let mut req = self
            .req(
                reqwest::Method::POST,
                &format!("/v2/publish/{}", destination),
            )
            .body(body.to_string());
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let resp = req.send().await.unwrap();
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        assert_eq!(status, 201, "publish {}: body={}", destination, text);
        serde_json::from_str(&text).expect("json")
    }

    fn message_id(v: &Value) -> String {
        v["messageId"].as_str().expect("messageId").to_string()
    }
}

async fn wait_until(what: &str, timeout_ms: u64, mut f: impl FnMut() -> bool) {
    let deadline = epoch_ms() + timeout_ms as i64;
    loop {
        if f() {
            return;
        }
        if epoch_ms() > deadline {
            panic!("timeout waiting for: {}", what);
        }
        tokio::time::sleep(Duration::from_millis(25u64)).await;
    }
}

async fn wait_dlq_counts(app: &TestApp, want_message: i64, want_callback: i64) {
    wait_until("expected DLQ rows", 10_000, || {
        let conn = app.db.conn.lock().unwrap();
        let message: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM dlq_messages WHERE kind='message'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let callback: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM dlq_messages WHERE kind='failure_callback'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        message >= want_message && callback >= want_callback
    })
    .await;
}

async fn dlq_entries(app: &TestApp) -> Vec<Value> {
    app.get_json("/v2/dlq?count=100").await["messages"]
        .as_array()
        .unwrap()
        .clone()
}

struct Seeded {
    app: TestApp,
    sink_fail: Sink,
    sink_slow: Sink,
    sink_cb: Sink,
    m_500: String,
    m_timeout: String,
    m_wf_a: String,
    m_wf_b: String,
}

/// Two original message DLQs (HTTP 500 and timeout with no response snapshot) and
/// two failure-callback DLQs whose source steps carry workflow run ids.
async fn seed_four_dlqs() -> Seeded {
    let app = TestApp::start().await;
    let sink_fail = Sink::start().await;
    let sink_slow = Sink::start().await;
    let sink_cb = Sink::start().await;
    sink_fail.set_status(500);
    sink_cb.set_status(500);
    sink_slow.set_delay(1_400);

    let r = app
        .publish(
            &sink_fail.url("/source-500"),
            "s500",
            &[("Upstash-Retries", "0")],
        )
        .await;
    let m_500 = TestApp::message_id(&r);

    let r = app
        .publish(
            &sink_slow.url("/source-timeout"),
            "slow",
            &[("Upstash-Retries", "0"), ("Upstash-Timeout", "1s")],
        )
        .await;
    let m_timeout = TestApp::message_id(&r);

    let cb_a = sink_cb.url("/cb-a");
    let r = app
        .publish(
            &sink_fail.url("/wf-a"),
            "wf-a",
            &[
                ("Upstash-Retries", "0"),
                ("Upstash-Workflow-RunId", "run_a"),
                ("Upstash-Failure-Callback", cb_a.as_str()),
                ("Upstash-Failure-Callback-Retries", "0"),
            ],
        )
        .await;
    let m_wf_a = TestApp::message_id(&r);

    let cb_b = sink_cb.url("/cb-b");
    let r = app
        .publish(
            &sink_fail.url("/wf-b"),
            "wf-b",
            &[
                ("Upstash-Retries", "0"),
                ("Upstash-Workflow-RunId", "run_b"),
                ("Upstash-Failure-Callback", cb_b.as_str()),
                ("Upstash-Failure-Callback-Retries", "0"),
            ],
        )
        .await;
    let m_wf_b = TestApp::message_id(&r);

    wait_dlq_counts(&app, 4, 2).await;
    Seeded {
        app,
        sink_fail,
        sink_slow,
        sink_cb,
        m_500,
        m_timeout,
        m_wf_a,
        m_wf_b,
    }
}

#[tokio::test]
async fn dlq_json_exposes_visibility_and_correlation_fields() {
    let s = seed_four_dlqs().await;
    let entries = dlq_entries(&s.app).await;
    assert_eq!(entries.len(), 6);

    let by_message_id = |id: &str| {
        entries
            .iter()
            .find(|e| e["messageId"].as_str() == Some(id))
            .unwrap_or_else(|| panic!("missing DLQ entry for {id}"))
    };

    let e500 = by_message_id(&s.m_500);
    assert_eq!(e500["kind"], json!("message"));
    assert_eq!(e500["retried"], json!(0));
    assert_eq!(e500["lastError"], json!("endpoint returned 500"));
    assert_eq!(e500["responseStatus"], json!(500));
    assert_eq!(e500["responseBody"], json!("fail"));
    assert_eq!(e500["sourceMessageId"], json!(s.m_500));
    assert!(e500["dlqCreatedAt"].is_i64());
    assert!(e500.get("workflowRunId").is_none());

    let etimeout = by_message_id(&s.m_timeout);
    assert_eq!(etimeout["kind"], json!("message"));
    assert_eq!(etimeout["retried"], json!(0));
    assert!(
        etimeout["lastError"]
            .as_str()
            .unwrap_or_default()
            .contains("timed out"),
        "timeout reason visible: {}",
        etimeout["lastError"]
    );
    assert!(etimeout.get("responseStatus").is_none());
    assert!(etimeout.get("responseBody").is_none());
    assert_eq!(etimeout["sourceMessageId"], json!(s.m_timeout));
    assert!(etimeout["dlqCreatedAt"].is_i64());

    let e_wf_a = by_message_id(&s.m_wf_a);
    assert_eq!(e_wf_a["kind"], json!("message"));
    assert_eq!(e_wf_a["workflowRunId"], json!("run_a"));
    let e_wf_b = by_message_id(&s.m_wf_b);
    assert_eq!(e_wf_b["workflowRunId"], json!("run_b"));

    let callbacks: Vec<&Value> = entries
        .iter()
        .filter(|e| e["kind"].as_str() == Some("failure_callback"))
        .collect();
    assert_eq!(callbacks.len(), 2);
    let cb_a = callbacks
        .iter()
        .find(|e| e["sourceMessageId"].as_str() == Some(s.m_wf_a.as_str()))
        .expect("callback correlated to source A");
    assert_ne!(cb_a["messageId"].as_str(), Some(s.m_wf_a.as_str()));
    assert_eq!(cb_a["retried"], json!(0));
    assert_eq!(cb_a["lastError"], json!("endpoint returned 500"));
    assert_eq!(cb_a["responseStatus"], json!(500));
    assert_eq!(cb_a["workflowRunId"], json!("run_a"));
    assert!(cb_a["dlqCreatedAt"].is_i64());

    let cb_b = callbacks
        .iter()
        .find(|e| e["sourceMessageId"].as_str() == Some(s.m_wf_b.as_str()))
        .expect("callback correlated to source B");
    assert_eq!(cb_b["workflowRunId"], json!("run_b"));
    assert_eq!(cb_b["kind"], json!("failure_callback"));
}

#[tokio::test]
async fn dlq_list_filters_by_kind_and_response_status() {
    let s = seed_four_dlqs().await;

    let messages = s.app.get_json("/v2/dlq?count=100&kind=message").await;
    let rows = messages["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|e| e["kind"] == json!("message")));

    let callbacks = s
        .app
        .get_json("/v2/dlq?count=100&kind=failure_callback")
        .await;
    let rows = callbacks["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|e| e["kind"] == json!("failure_callback")));

    let status500 = s.app.get_json("/v2/dlq?count=100&responseStatus=500").await;
    let rows = status500["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    assert!(rows.iter().all(|e| e["responseStatus"] == json!(500)));
    assert!(!rows
        .iter()
        .any(|e| e["sourceMessageId"].as_str() == Some(s.m_timeout.as_str())));

    let callback_500 = s
        .app
        .get_json("/v2/dlq?count=100&kind=failure_callback&responseStatus=500")
        .await;
    assert_eq!(callback_500["messages"].as_array().unwrap().len(), 2);

    let by_source = s
        .app
        .get_json(&format!("/v2/dlq?count=100&sourceMessageId={}", s.m_wf_a))
        .await;
    let rows = by_source["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "source step + its failure callback");
    assert!(rows.iter().all(|e| e["sourceMessageId"] == json!(s.m_wf_a)));
}

#[tokio::test]
async fn bulk_retry_defaults_to_message_kind_and_respects_explicit_ids() {
    let s = seed_four_dlqs().await;
    let before = dlq_entries(&s.app).await;
    let mut message_dlq_ids = Vec::new();
    let mut callback_dlq_ids = Vec::new();
    for e in &before {
        let id = e["dlqId"].as_str().unwrap().to_string();
        if e["kind"] == json!("message") {
            message_dlq_ids.push(id);
        } else {
            callback_dlq_ids.push(id);
        }
    }
    assert_eq!(message_dlq_ids.len(), 4);
    assert_eq!(callback_dlq_ids.len(), 2);

    // Let replayed messages succeed so they do not immediately re-enter the DLQ.
    s.sink_fail.set_status(200);
    s.sink_cb.set_status(200);
    s.sink_slow.set_delay(0);

    let r = s
        .app
        .req(reqwest::Method::POST, "/v2/dlq/retry")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    let new_ids: Vec<&str> = v["messageIds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap())
        .collect();
    assert_eq!(new_ids.len(), 4);
    for id in &new_ids {
        assert!(id.starts_with("msg_"));
        assert!(!before.iter().any(|e| e["messageId"] == json!(id)));
    }

    // Every message DLQ row is gone; both failure-callback rows are untouched.
    for id in &message_dlq_ids {
        let r = s
            .app
            .req(reqwest::Method::GET, &format!("/v2/dlq/{id}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 404, "message DLQ {id} removed");
    }
    let after = dlq_entries(&s.app).await;
    assert_eq!(after.len(), 2);
    for e in &after {
        assert_eq!(e["kind"], json!("failure_callback"));
        let id = e["dlqId"].as_str().unwrap();
        assert!(callback_dlq_ids.iter().any(|c| c == id));
    }

    // Explicit dlqIds can target one failure-callback DLQ precisely.
    let target = callback_dlq_ids[0].clone();
    let other = callback_dlq_ids[1].clone();
    let r = s
        .app
        .req(reqwest::Method::POST, "/v2/dlq/retry")
        .json(&json!({ "dlqIds": [target] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    let ids = v["messageIds"].as_array().unwrap();
    assert_eq!(ids.len(), 1);
    assert!(ids[0].as_str().unwrap().starts_with("msg_"));
    let r = s
        .app
        .req(reqwest::Method::GET, &format!("/v2/dlq/{target}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404, "targeted callback DLQ removed");
    let remaining = dlq_entries(&s.app).await;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["dlqId"], json!(other));
    assert_eq!(remaining[0]["kind"], json!("failure_callback"));
}

#[tokio::test]
async fn bulk_retry_applies_filter_and_max_count() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;
    sink.set_status(500);

    let same = sink.url("/same");
    let other = sink.url("/other");
    for i in 0..3 {
        app.publish(&same, &format!("same-{i}"), &[("Upstash-Retries", "0")])
            .await;
    }
    app.publish(&other, "other", &[("Upstash-Retries", "0")])
        .await;
    wait_dlq_counts(&app, 4, 0).await;

    let before = dlq_entries(&app).await;
    let same_ids: Vec<String> = before
        .iter()
        .filter(|e| e["url"].as_str() == Some(same.as_str()))
        .map(|e| e["dlqId"].as_str().unwrap().to_string())
        .collect();
    let other_id = before
        .iter()
        .find(|e| e["url"].as_str() == Some(other.as_str()))
        .unwrap()["dlqId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(same_ids.len(), 3);

    sink.set_status(200);
    let r = app
        .req(reqwest::Method::POST, "/v2/dlq/retry")
        .json(&json!({
            "filter": { "url": same },
            "maxCount": 2,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["messageIds"].as_array().unwrap().len(), 2);

    let after = dlq_entries(&app).await;
    assert_eq!(after.len(), 2, "only maxCount rows replayed");
    assert!(after.iter().any(|e| e["dlqId"] == json!(other_id)));
    let remaining_same = after
        .iter()
        .filter(|e| e["url"].as_str() == Some(same.as_str()))
        .count();
    assert_eq!(remaining_same, 1);
}

#[tokio::test]
async fn bulk_retry_rate_limits_first_due_time_without_blocking() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;
    sink.set_status(500);

    let dest = sink.url("/rate");
    for i in 0..4 {
        app.publish(&dest, &format!("rate-{i}"), &[("Upstash-Retries", "0")])
            .await;
    }
    wait_dlq_counts(&app, 4, 0).await;

    // Keep replayed rows in the messages table long enough to inspect not_before.
    sink.set_delay(2_000);

    let t0 = epoch_ms();
    let r = app
        .req(reqwest::Method::POST, "/v2/dlq/retry")
        .json(&json!({ "ratePerSecond": 5, "maxCount": 4 }))
        .send()
        .await
        .unwrap();
    let elapsed = epoch_ms() - t0;
    assert_eq!(r.status(), 200);
    assert!(
        elapsed < 500,
        "HTTP retry must not sleep for the rate schedule: {elapsed}ms"
    );
    let v: Value = r.json().await.unwrap();
    let ids: Vec<String> = v["messageIds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids.len(), 4);

    let nbs: Vec<i64> = {
        let conn = app.db.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT not_before FROM messages WHERE id = ?1")
            .unwrap();
        ids.iter()
            .map(|id| stmt.query_row([id], |r| r.get::<_, i64>(0)).unwrap())
            .collect()
    };
    assert!(
        nbs[0] >= t0 && nbs[0] <= t0 + 1_000,
        "first not_before starts at now: t0={t0} first={}",
        nbs[0]
    );
    for pair in nbs.windows(2) {
        let gap = pair[1] - pair[0];
        assert!(
            (150..=250).contains(&gap),
            "expected ~200ms stagger at 5/s, got {gap}ms ({nbs:?})"
        );
    }
    assert!(
        nbs[3] > epoch_ms() || nbs[3] - nbs[0] >= 600,
        "not all rows are immediately due: {nbs:?}"
    );
}
