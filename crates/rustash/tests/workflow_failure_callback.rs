//! Workflow failure-callback delivery: context, framing hygiene, retry semantics and
//! LazyFetch exemptions, exercised end-to-end through the real router and dispatch engine.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use rustash::{
    bootstrap, build_router, config::Config, engine::Engine, http::AppState, open_db, Db,
};

const TOKEN: &str = "test-token-1234567890";
const SIGNING_KEY: &str = "cur-test-key";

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
        qstash_current_signing_key: Some(SIGNING_KEY.into()),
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

// ---------------------------------------------------------------------------
// Raw TCP sink: keeps every header line so duplicate Content-Length is visible.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Seen {
    fn values_ci(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .collect()
    }

    fn header_ci(&self, name: &str) -> Option<&str> {
        self.values_ci(name).into_iter().next()
    }
}

type ScriptResponse = (u16, Vec<(String, String)>, String);
type Scripts = Arc<Mutex<HashMap<String, VecDeque<ScriptResponse>>>>;

struct Sink {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
    scripts: Scripts,
}

impl Sink {
    async fn start() -> Sink {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
        let scripts: Scripts = Arc::new(Mutex::new(HashMap::new()));
        let (seen_bg, scripts_bg) = (seen.clone(), scripts.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let (seen, scripts) = (seen_bg.clone(), scripts_bg.clone());
                tokio::spawn(async move {
                    let Some(request) = read_request(&mut sock).await else {
                        return;
                    };
                    let response = scripts
                        .lock()
                        .unwrap()
                        .get_mut(&request.path)
                        .and_then(|queue| queue.pop_front())
                        .unwrap_or((200, Vec::new(), "ok".to_string()));
                    let (status, extra, resp_body) = response;
                    let mut out = format!(
                        "HTTP/1.1 {} MOCKED\r\ncontent-length: {}\r\nconnection: close\r\n",
                        status,
                        resp_body.len()
                    );
                    for (k, v) in &extra {
                        out.push_str(&format!("{}: {}\r\n", k, v));
                    }
                    out.push_str("\r\n");
                    let _ = sock.write_all(out.as_bytes()).await;
                    let _ = sock.write_all(resp_body.as_bytes()).await;
                    let _ = sock.shutdown().await;
                    seen.lock().unwrap().push(request);
                });
            }
        });
        Sink {
            addr,
            seen,
            scripts,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn respond(&self, path: &str, status: u16, headers: &[(&str, &str)], body: &str) {
        self.scripts
            .lock()
            .unwrap()
            .entry(path.to_string())
            .or_default()
            .push_back((
                status,
                headers
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                body.to_string(),
            ));
    }
}

async fn read_request(sock: &mut tokio::net::TcpStream) -> Option<Seen> {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split(' ');
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default()
        .to_string();
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    // Read the body using the LAST content-length line: before the fix a forwarded
    // `content-length: 0` is followed by the real length, and we still need the full body
    // so the test can assert on the duplicate line count.
    let content_length = headers
        .iter()
        .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .filter_map(|(_, v)| v.parse::<usize>().ok())
        .next_back()
        .unwrap_or(0);
    let mut body = buf[head_end..].to_vec();
    while body.len() < content_length {
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
        }
    }
    body.truncate(content_length);
    Some(Seen {
        method,
        path,
        headers,
        body,
    })
}

// ---------------------------------------------------------------------------
// Server harness
// ---------------------------------------------------------------------------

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

    async fn publish(&self, destination: &str, body: &str, headers: &[(&str, &str)]) -> Value {
        let mut req = self
            .client
            .post(format!("{}/v2/publish/{}", self.base, destination))
            .bearer_auth(TOKEN)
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

    fn dlq_count(&self, kind: &str, url: &str) -> i64 {
        let conn = self.db.conn.lock().unwrap();
        conn.query_row(
            "SELECT COUNT(*) FROM dlq_messages WHERE kind = ?1 AND url = ?2",
            rusqlite::params![kind, url],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn message_count(&self, kind: &str, url: &str) -> i64 {
        let conn = self.db.conn.lock().unwrap();
        conn.query_row(
            "SELECT COUNT(*) FROM messages WHERE kind = ?1 AND url = ?2",
            rusqlite::params![kind, url],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn dlq_id(&self, kind: &str, url: &str) -> String {
        let conn = self.db.conn.lock().unwrap();
        conn.query_row(
            "SELECT dlq_id FROM dlq_messages WHERE kind = ?1 AND url = ?2",
            rusqlite::params![kind, url],
            |r| r.get(0),
        )
        .unwrap()
    }

    async fn get_json(&self, path: &str) -> Value {
        let resp = self
            .client
            .get(format!("{}{}", self.base, path))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "GET {}", path);
        resp.json().await.unwrap()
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
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn hits(sink: &Sink, path: &str) -> usize {
    sink.seen().iter().filter(|s| s.path == path).count()
}

fn verify_signature(jwt: &str, url: &str, body: &[u8], key: &str) {
    let parts: Vec<&str> = jwt.split('.').collect();
    assert_eq!(parts.len(), 3, "JWT must have three parts");
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let header: Value = serde_json::from_slice(&b64.decode(parts[0]).unwrap()).unwrap();
    assert_eq!(header["alg"], "HS256");
    let payload: Value = serde_json::from_slice(&b64.decode(parts[1]).unwrap()).unwrap();
    assert_eq!(payload["iss"], "Upstash");
    assert_eq!(payload["sub"], url);
    let mut hasher = Sha256::new();
    hasher.update(body);
    assert_eq!(
        payload["body"],
        base64::engine::general_purpose::URL_SAFE.encode(hasher.finalize()),
        "JWT body claim must match the received callback body"
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(format!("{}.{}", parts[0], parts[1]).as_bytes());
    assert_eq!(
        parts[2],
        b64.encode(mac.finalize().into_bytes()),
        "JWT HMAC must verify"
    );
}

fn decode_source_body(payload: &Value) -> Vec<u8> {
    let encoded = payload["sourceBody"].as_str().expect("sourceBody string");
    base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .expect("standard base64")
}

const SDK_FORWARD_HEADERS: [(&str, &str); 2] = [
    (
        "Upstash-Failure-Callback-Forward-Upstash-Workflow-Is-Failure",
        "true",
    ),
    (
        "Upstash-Failure-Callback-Forward-Upstash-Workflow-Failure-Callback",
        "true",
    ),
];

// ---------------------------------------------------------------------------
// 1. Real trigger chain: INIT body, run id, callback headers, valid signature.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn workflow_failure_callback_uses_initial_payload_and_valid_signature() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;
    let init_url = sink.url("/init");
    let step_url = sink.url("/step");
    let cb_url = sink.url("/cb");
    sink.respond("/step", 500, &[], r#"{"message":"step failed"}"#);
    sink.respond("/cb", 200, &[], r#"{"ok":true}"#);

    let initial = r#"{"userId":"u1","asyncTaskId":"t1","baseUrl":"http://x"}"#;
    app.publish(
        &init_url,
        initial,
        &[
            ("Upstash-Workflow-RunId", "wfr_test_init1"),
            ("Upstash-Workflow-Init", "true"),
            ("Upstash-Retries", "0"),
        ],
    )
    .await;
    wait_until("init delivered", 5_000, || hits(&sink, "/init") == 1).await;

    let step_body = r#"{"stepId":1,"stepName":"step1","stepType":"Run","out":"{\"ok\":true}"}"#;
    app.publish(
        &step_url,
        step_body,
        &[
            ("Upstash-Workflow-RunId", "wfr_test_init1"),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "0"),
            ("Upstash-Failure-Callback", cb_url.as_str()),
            ("Upstash-Failure-Callback-Workflow-Runid", "wfr_test_init1"),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;
    wait_until("failure callback delivered", 8_000, || {
        hits(&sink, "/cb") == 1
    })
    .await;

    let seen = sink.seen();
    let cb = seen.iter().find(|s| s.path == "/cb").unwrap();
    assert_eq!(cb.method, "POST");
    assert!(!cb.body.is_empty(), "callback body must not be emptied");
    let payload: Value = serde_json::from_slice(&cb.body).unwrap();
    assert_eq!(payload["workflowRunId"], json!("wfr_test_init1"));
    assert_eq!(payload["status"], json!(500));
    assert_eq!(decode_source_body(&payload), initial.as_bytes());

    assert_eq!(
        cb.values_ci("Upstash-Workflow-RunId"),
        vec!["wfr_test_init1"]
    );
    assert_eq!(cb.values_ci("Upstash-Workflow-Is-Failure"), vec!["true"]);
    let sig = cb
        .header_ci("Upstash-Signature")
        .expect("Upstash-Signature header");
    verify_signature(sig, &cb_url, &cb.body, SIGNING_KEY);
}

// ---------------------------------------------------------------------------
// 2. Non-retryable 489 stops immediately; retryable 500 burns the retry budget.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn non_retryable_skips_retries_while_retryable_exhausts() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;
    sink.respond(
        "/step489",
        489,
        &[("Upstash-NonRetryable-Error", "true")],
        r#"{"message":"non retryable"}"#,
    );
    sink.respond("/cb489", 200, &[], r#"{"ok":true}"#);
    sink.respond("/step500", 500, &[], r#"{"message":"retry me"}"#);
    sink.respond("/step500", 500, &[], r#"{"message":"retry me"}"#);
    sink.respond("/cb500", 200, &[], r#"{"ok":true}"#);

    let init489 = sink.url("/init489");
    let step489 = sink.url("/step489");
    let cb489 = sink.url("/cb489");
    app.publish(
        &init489,
        r#"{"run":"489"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_489"),
            ("Upstash-Workflow-Init", "true"),
        ],
    )
    .await;
    wait_until("init489 delivered", 5_000, || hits(&sink, "/init489") == 1).await;
    app.publish(
        &step489,
        r#"{"stepId":1,"stepName":"s","stepType":"Run"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_489"),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "3"),
            ("Upstash-Retry-Delay", "50"),
            ("Upstash-Failure-Callback", cb489.as_str()),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;
    wait_until("489 callback", 8_000, || hits(&sink, "/cb489") == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hits(&sink, "/step489"), 1, "489 must not retry");
    assert_eq!(hits(&sink, "/cb489"), 1);

    let init500 = sink.url("/init500");
    let step500 = sink.url("/step500");
    let cb500 = sink.url("/cb500");
    app.publish(
        &init500,
        r#"{"run":"500"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_500"),
            ("Upstash-Workflow-Init", "true"),
        ],
    )
    .await;
    wait_until("init500 delivered", 5_000, || hits(&sink, "/init500") == 1).await;
    app.publish(
        &step500,
        r#"{"stepId":1,"stepName":"s","stepType":"Run"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_500"),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "1"),
            ("Upstash-Retry-Delay", "50"),
            ("Upstash-Failure-Callback", cb500.as_str()),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;
    wait_until("500 callback", 8_000, || hits(&sink, "/cb500") == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hits(&sink, "/step500"), 2, "one retry means two deliveries");
    assert_eq!(hits(&sink, "/cb500"), 1);
}

// ---------------------------------------------------------------------------
// 3. Callback retries, identical body, and no recursive failure callbacks.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn failure_callback_retries_and_does_not_recurse() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;

    // Callback fails once, then succeeds on its single retry.
    sink.respond(
        "/step3a",
        489,
        &[("Upstash-NonRetryable-Error", "true")],
        r#"{"message":"non retryable"}"#,
    );
    sink.respond("/cb3a", 500, &[], r#"{"message":"callback failed"}"#);
    sink.respond("/cb3a", 200, &[], r#"{"ok":true}"#);
    let init3a = sink.url("/init3a");
    let step3a = sink.url("/step3a");
    let cb3a = sink.url("/cb3a");
    app.publish(
        &init3a,
        r#"{"run":"3a"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_cb_retry"),
            ("Upstash-Workflow-Init", "true"),
        ],
    )
    .await;
    wait_until("init3a delivered", 5_000, || hits(&sink, "/init3a") == 1).await;
    app.publish(
        &step3a,
        r#"{"stepId":1,"stepName":"s","stepType":"Run"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_cb_retry"),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "0"),
            ("Upstash-Failure-Callback", cb3a.as_str()),
            ("Upstash-Failure-Callback-Retries", "1"),
            ("Upstash-Failure-Callback-Retry-Delay", "50"),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;
    wait_until("callback retried and delivered", 8_000, || {
        hits(&sink, "/cb3a") == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let seen = sink.seen();
    let callbacks: Vec<&Seen> = seen.iter().filter(|s| s.path == "/cb3a").collect();
    assert_eq!(callbacks.len(), 2);
    assert_eq!(
        callbacks[0].body, callbacks[1].body,
        "retry keeps the same body"
    );
    let payload: Value = serde_json::from_slice(&callbacks[0].body).unwrap();
    assert_eq!(payload["workflowRunId"], json!("wfr_cb_retry"));
    assert_eq!(payload["status"], json!(489));

    // Callback keeps failing: it exhausts into the DLQ and spawns no further callback.
    for _ in 0..3 {
        sink.respond("/cb3b", 500, &[], r#"{"message":"callback still failing"}"#);
    }
    sink.respond(
        "/step3b",
        489,
        &[("Upstash-NonRetryable-Error", "true")],
        r#"{"message":"non retryable"}"#,
    );
    let init3b = sink.url("/init3b");
    let step3b = sink.url("/step3b");
    let cb3b = sink.url("/cb3b");
    app.publish(
        &init3b,
        r#"{"run":"3b"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_cb_dead"),
            ("Upstash-Workflow-Init", "true"),
        ],
    )
    .await;
    wait_until("init3b delivered", 5_000, || hits(&sink, "/init3b") == 1).await;
    app.publish(
        &step3b,
        r#"{"stepId":1,"stepName":"s","stepType":"Run"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_cb_dead"),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "0"),
            ("Upstash-Failure-Callback", cb3b.as_str()),
            ("Upstash-Failure-Callback-Retries", "1"),
            ("Upstash-Failure-Callback-Retry-Delay", "50"),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;
    wait_until("dead callback in DLQ", 8_000, || {
        app.dlq_count("failure_callback", &cb3b) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hits(&sink, "/cb3b"), 2, "one retry then exhaustion");
    assert_eq!(app.dlq_count("failure_callback", &cb3b), 1);
    assert_eq!(app.message_count("failure_callback", &cb3b), 0);
    let conn = app.db.conn.lock().unwrap();
    let retried: i64 = conn
        .query_row(
            "SELECT retried FROM dlq_messages WHERE kind = 'failure_callback' AND url = ?1",
            rusqlite::params![cb3b],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(retried, 1);
}

// ---------------------------------------------------------------------------
// 4. Dirty forwarded framing headers never produce duplicate Content-Length.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dirty_forward_headers_do_not_duplicate_framing() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;
    sink.respond(
        "/step4",
        489,
        &[("Upstash-NonRetryable-Error", "true")],
        r#"{"message":"non retryable"}"#,
    );
    sink.respond("/cb4", 200, &[], r#"{"ok":true}"#);
    let init4 = sink.url("/init4");
    let step4 = sink.url("/step4");
    let cb4 = sink.url("/cb4");

    app.publish(
        &init4,
        r#"{"run":"4"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_dirty"),
            ("Upstash-Workflow-Init", "true"),
        ],
    )
    .await;
    wait_until("init4 delivered", 5_000, || hits(&sink, "/init4") == 1).await;
    app.publish(
        &step4,
        r#"{"stepId":1,"stepName":"s","stepType":"Run"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_dirty"),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "0"),
            ("Upstash-Failure-Callback", cb4.as_str()),
            ("Upstash-Failure-Callback-Forward-Content-Length", "0"),
            (
                "Upstash-Failure-Callback-Forward-Transfer-Encoding",
                "chunked",
            ),
            ("Upstash-Failure-Callback-Forward-Host", "evil.example"),
            ("Upstash-Failure-Callback-Forward-Connection", "close"),
            ("Upstash-Failure-Callback-Forward-Keep-Alive", "timeout=5"),
            ("Upstash-Failure-Callback-Forward-TE", "trailers"),
            ("Upstash-Failure-Callback-Forward-Upgrade", "websocket"),
            ("Upstash-Failure-Callback-Forward-Expect", "100-continue"),
            ("Upstash-Failure-Callback-Forward-X-Custom", "keep-me"),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;
    wait_until("dirty callback delivered", 8_000, || {
        hits(&sink, "/cb4") == 1
    })
    .await;

    let seen = sink.seen();
    let cb = seen.iter().find(|s| s.path == "/cb4").unwrap();
    let cl = cb.values_ci("content-length");
    assert_eq!(cl.len(), 1, "exactly one content-length line: {cl:?}");
    assert_eq!(cl[0].parse::<usize>().unwrap(), cb.body.len());
    assert!(cb.values_ci("transfer-encoding").is_empty());
    let host = cb.values_ci("host");
    assert_eq!(host.len(), 1);
    assert_ne!(host[0], "evil.example");
    let conn = cb.values_ci("connection");
    assert_eq!(conn.len(), 1);
    assert_eq!(conn[0], "keep-alive");
    for name in ["keep-alive", "te", "upgrade", "expect"] {
        assert!(cb.values_ci(name).is_empty(), "{name} must be stripped");
    }
    assert_eq!(cb.values_ci("x-custom"), vec!["keep-me"]);
    assert_eq!(cb.values_ci("content-type"), vec!["application/json"]);
    let payload: Value = serde_json::from_slice(&cb.body).unwrap();
    assert_eq!(payload["workflowRunId"], json!("wfr_dirty"));
}

// ---------------------------------------------------------------------------
// 5. LazyFetch exemptions: is-failure keeps body, plain step stays empty, redaction.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn lazy_fetch_exemption_and_redaction() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;

    // runid + is-failure (no failure-callback header) must keep its body.
    let is_failure_url = sink.url("/lazy-is-failure");
    app.publish(
        &is_failure_url,
        "lazy-failure-body",
        &[
            ("Upstash-Workflow-RunId", "wfr_lazy_is_failure"),
            ("Upstash-Workflow-Is-Failure", "true"),
        ],
    )
    .await;
    wait_until("is-failure delivered", 5_000, || {
        hits(&sink, "/lazy-is-failure") == 1
    })
    .await;

    // A plain workflow step still follows LazyFetch and delivers an empty body.
    let step_url = sink.url("/lazy-step");
    app.publish(
        &step_url,
        "plain-step-body",
        &[("Upstash-Workflow-RunId", "wfr_lazy_step")],
    )
    .await;
    wait_until("lazy step delivered", 5_000, || {
        hits(&sink, "/lazy-step") == 1
    })
    .await;

    let seen = sink.seen();
    let is_failure = seen.iter().find(|s| s.path == "/lazy-is-failure").unwrap();
    assert_eq!(is_failure.body, b"lazy-failure-body");
    let expected_len = is_failure.body.len().to_string();
    assert_eq!(
        is_failure.values_ci("content-length"),
        vec![expected_len.as_str()]
    );
    let lazy_step = seen.iter().find(|s| s.path == "/lazy-step").unwrap();
    assert!(lazy_step.body.is_empty(), "plain workflow step stays empty");
    assert_eq!(lazy_step.values_ci("content-length"), vec!["0"]);

    // Workflow failure callback with redact_fields=body hashes the INITIAL body.
    sink.respond(
        "/step5",
        489,
        &[("Upstash-NonRetryable-Error", "true")],
        r#"{"message":"non retryable"}"#,
    );
    sink.respond("/cb5", 200, &[], r#"{"ok":true}"#);
    let init5 = sink.url("/init5");
    let step5 = sink.url("/step5");
    let cb5 = sink.url("/cb5");
    let initial = b"secret-initial";
    app.publish(
        &init5,
        std::str::from_utf8(initial).unwrap(),
        &[
            ("Upstash-Workflow-RunId", "wfr_redact"),
            ("Upstash-Workflow-Init", "true"),
        ],
    )
    .await;
    wait_until("init5 delivered", 5_000, || hits(&sink, "/init5") == 1).await;
    app.publish(
        &step5,
        r#"{"stepId":1,"stepName":"s","stepType":"Run"}"#,
        &[
            ("Upstash-Workflow-RunId", "wfr_redact"),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "0"),
            ("Upstash-Redact-Fields", "body"),
            ("Upstash-Failure-Callback", cb5.as_str()),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;
    wait_until("redacted callback delivered", 8_000, || {
        hits(&sink, "/cb5") == 1
    })
    .await;
    let seen = sink.seen();
    let cb = seen.iter().find(|s| s.path == "/cb5").unwrap();
    let payload: Value = serde_json::from_slice(&cb.body).unwrap();
    assert_eq!(payload["workflowRunId"], json!("wfr_redact"));
    let want = format!("REDACTED:{}", rustash::ids::sha256_hex(initial));
    assert_eq!(decode_source_body(&payload), want.as_bytes());
}

// ---------------------------------------------------------------------------
// 6. A failure callback that exhausts must not overwrite the run's source dlq_id.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn failure_callback_exhaust_does_not_overwrite_run_dlq_id() {
    let app = TestApp::start().await;
    let sink = Sink::start().await;
    let init_url = sink.url("/init-dlq");
    let step_url = sink.url("/step-dlq");
    let cb_url = sink.url("/cb-dlq");
    sink.respond("/step-dlq", 500, &[], r#"{"message":"step failed"}"#);
    for _ in 0..3 {
        sink.respond("/cb-dlq", 500, &[], r#"{"message":"callback failed"}"#);
    }

    let run_id = "wfr_dlqid_keep";
    app.publish(
        &init_url,
        r#"{"run":"dlqid"}"#,
        &[
            ("Upstash-Workflow-RunId", run_id),
            ("Upstash-Workflow-Init", "true"),
        ],
    )
    .await;
    wait_until("init delivered", 5_000, || hits(&sink, "/init-dlq") == 1).await;

    app.publish(
        &step_url,
        r#"{"stepId":1,"stepName":"s","stepType":"Run"}"#,
        &[
            ("Upstash-Workflow-RunId", run_id),
            ("Upstash-Workflow-Init", "false"),
            ("Upstash-Retries", "0"),
            ("Upstash-Failure-Callback", cb_url.as_str()),
            ("Upstash-Failure-Callback-Retries", "0"),
            SDK_FORWARD_HEADERS[0],
            SDK_FORWARD_HEADERS[1],
        ],
    )
    .await;

    // The step exhausts into the DLQ and enqueues the failure callback; the callback
    // itself keeps failing and exhausts into a second DLQ row.
    wait_until("source step in DLQ", 8_000, || {
        app.dlq_count("message", &step_url) == 1
    })
    .await;
    wait_until("failure callback in DLQ", 8_000, || {
        app.dlq_count("failure_callback", &cb_url) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(app.dlq_count("message", &step_url), 1);
    assert_eq!(app.dlq_count("failure_callback", &cb_url), 1);
    let step_dlq_id = app.dlq_id("message", &step_url);
    let callback_dlq_id = app.dlq_id("failure_callback", &cb_url);
    assert_ne!(step_dlq_id, callback_dlq_id);

    let logs = app
        .get_json(&format!("/v2/workflows/logs?workflowRunId={}", run_id))
        .await;
    let runs = logs["runs"].as_array().expect("runs array");
    assert_eq!(runs.len(), 1, "one workflow run row");
    let run = &runs[0];
    assert_eq!(run["workflowState"], json!("RUN_FAILED"));
    assert_eq!(
        run["dlqId"],
        json!(step_dlq_id),
        "run dlqId must stay on the source step's DLQ row"
    );
    assert_ne!(run["dlqId"], json!(callback_dlq_id));
}
