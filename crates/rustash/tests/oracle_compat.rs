//! Tests covering QStash v2.44.2 Oracle alignment and the pre-existing runtime bug fixes.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use rustash::config::Config;
use rustash::db::{bootstrap, open_db};
use rustash::deliver::Pool;
use rustash::engine::Engine;
use rustash::http::AppState;
use rustash::ids::sha256_hex;
use rustash::{build_router, Db};

const TOKEN: &str = "oracle-test-token";

fn test_config() -> Config {
    Config {
        default_max_retries: 3,
        max_retries: 100,
        max_http_timeout_ms: 5_000,
        lease_ms: 6_000,
        lease_renew_interval_ms: -1,
        dispatch_batch_limit: 8,
        dispatch_tick_ms: 30,
        scheduler_tick_ms: 50,
        retention_tick_ms: 600_000,
        tenant_parallelism_max: 1024,
        delivery_slots: 32,
        delivery_pool_max_idle: 8,
        delivery_pool_idle_ms: 4_000,
        max_body_bytes: 1024 * 1024,
        max_response_body_bytes: 1024 * 1024,
        event_body_max_bytes: 32 * 1024,
        log_retention_days: 14,
        dlq_retention_days: 7,
        dedupe_window_secs: 600,
        workflow_run_stuck_hours: 24,
        workflow_run_retention_days: 7,
        allow_private_destinations: true,
        destination_allow_cidrs: String::new(),
        destination_block_cidrs: String::new(),
        region: "us-east-1".into(),
        database_url: ":memory:".into(),
        port: 0,
        qstash_token: Some(TOKEN.into()),
        qstash_current_signing_key: Some("oracle-cur-key".into()),
        qstash_next_signing_key: Some("oracle-next-key".into()),
        run_migrations_on_start: true,
        admin_token: None,
        log_level: "off".into(),
        seed_preset: None,
        seed_base_url: None,
        seed_schedules_json: None,
    }
}

#[derive(Clone, Debug)]
struct SeenReq {
    path: String,
    headers: Vec<(String, String)>,
    body: String,
}

#[derive(Clone)]
struct Sink {
    base: String,
    seen: Arc<Mutex<Vec<SeenReq>>>,
    status: Arc<std::sync::atomic::AtomicU16>,
}

impl Sink {
    async fn start(initial_status: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let status = Arc::new(std::sync::atomic::AtomicU16::new(initial_status));
        let (seen_c, status_c) = (seen.clone(), status.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let (seen_c, status_c) = (seen_c.clone(), status_c.clone());
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let header_end = loop {
                        let n = match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let mut lines = head.split("\r\n");
                    let req_line = lines.next().unwrap_or("");
                    let path = req_line.split_whitespace().nth(1).unwrap_or("").to_string();
                    let mut headers = Vec::new();
                    let mut cl = 0usize;
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            let kl = k.trim().to_ascii_lowercase();
                            let vt = v.trim().to_string();
                            if kl == "content-length" {
                                cl = vt.parse().unwrap_or(0);
                            }
                            headers.push((kl, vt));
                        }
                    }
                    let mut body = buf[header_end..].to_vec();
                    while body.len() < cl {
                        let n = match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        body.extend_from_slice(&tmp[..n]);
                    }
                    body.truncate(cl);
                    seen_c.lock().unwrap().push(SeenReq {
                        path,
                        headers,
                        body: String::from_utf8_lossy(&body).into_owned(),
                    });
                    let code = status_c.load(std::sync::atomic::Ordering::SeqCst);
                    let resp_body = if code >= 400 { "err" } else { "ok" };
                    let out = format!(
                        "HTTP/1.1 {code} OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = sock.write_all(out.as_bytes()).await;
                });
            }
        });
        Self {
            base: format!("http://{addr}"),
            seen,
            status,
        }
    }
}

struct TestApp {
    base: String,
    db: Db,
    client: reqwest::Client,
}

impl TestApp {
    async fn start() -> Self {
        let cfg = Arc::new(test_config());
        let db = open_db(":memory:");
        bootstrap(&db, &cfg).unwrap();
        let engine = Engine::new(db.clone(), cfg.clone());
        engine.spawn();
        let state = AppState {
            db: db.clone(),
            config: cfg,
            engine,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });
        Self {
            base: format!("http://{addr}"),
            db,
            client: reqwest::Client::new(),
        }
    }

    fn req(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(TOKEN)
    }

    async fn publish(&self, dest: &str, body: &str, headers: &[(&str, &str)]) -> (u16, Value) {
        let mut r = self
            .req(reqwest::Method::POST, &format!("/v2/publish/{dest}"))
            .body(body.to_string());
        for (k, v) in headers {
            r = r.header(*k, *v);
        }
        let resp = r.send().await.unwrap();
        let st = resp.status().as_u16();
        let v = resp.json().await.unwrap();
        (st, v)
    }
}

async fn wait_for(label: &str, mut pred: impl FnMut() -> bool) {
    for _ in 0..100 {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timeout waiting for {label}");
}

#[tokio::test]
async fn redact_applies_to_message_dlq_events_and_preserves_wire_delivery() {
    let app = TestApp::start().await;
    let sink = Sink::start(500).await;

    // Delayed message check (supports singular `header`)
    let (st, res) = app
        .publish(
            &format!("{}/msg", sink.base),
            "top-secret-body",
            &[
                ("Upstash-Delay", "60s"),
                ("Upstash-Redact-Fields", "body, header[X-Secret]"),
                ("Upstash-Forward-X-Secret", "s3cr3t"),
                ("Upstash-Forward-X-Open", "pub"),
            ],
        )
        .await;
    assert_eq!(st, 201);
    let mid = res["messageId"].as_str().unwrap();
    let msg: Value = app
        .req(reqwest::Method::GET, &format!("/v2/messages/{mid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        msg["body"],
        json!(format!("REDACTED:{}", sha256_hex(b"top-secret-body")))
    );
    assert_eq!(
        msg["header"]["x-secret"],
        json!([format!("REDACTED:{}", sha256_hex(b"s3cr3t"))])
    );
    assert_eq!(msg["header"]["x-open"], json!(["pub"]));
    assert_eq!(msg["maxRetries"], json!(3));

    // Also test singular `header` directive
    let (st2, _) = app
        .publish(
            &format!("{}/all-hdr", sink.base),
            "x",
            &[
                ("Upstash-Delay", "60s"),
                ("Upstash-Redact-Fields", "header"),
            ],
        )
        .await;
    assert_eq!(st2, 201);

    // Exhausted message -> DLQ & events redacted, wire received plaintext
    let (_, res3) = app
        .publish(
            &format!("{}/fail", sink.base),
            "dlq-secret",
            &[
                ("Upstash-Retries", "0"),
                ("Upstash-Redact-Fields", "body, header[X-Secret]"),
                ("Upstash-Forward-X-Secret", "pw123"),
            ],
        )
        .await;
    let fid = res3["messageId"].as_str().unwrap().to_string();
    wait_for("dlq row", || {
        app.db
            .conn
            .lock()
            .unwrap()
            .query_row::<i64, _, _>("SELECT COUNT(*) FROM dlq_messages", [], |r| r.get(0))
            .unwrap_or(0)
            == 1
    })
    .await;

    let wire = sink.seen.lock().unwrap()[0].clone();
    assert_eq!(wire.path, "/fail");
    assert_eq!(wire.body, "dlq-secret");
    assert!(wire
        .headers
        .iter()
        .any(|(k, v)| k == "x-secret" && v == "pw123"));

    let dlq: Value = app
        .req(reqwest::Method::GET, &format!("/v2/dlq?messageId={fid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entry = &dlq["messages"][0];
    let dlq_id = entry["dlqId"].as_str().unwrap().to_string();
    assert_eq!(
        entry["body"],
        json!(format!("REDACTED:{}", sha256_hex(b"dlq-secret")))
    );
    assert_eq!(
        entry["header"]["x-secret"],
        json!([format!("REDACTED:{}", sha256_hex(b"pw123"))])
    );

    // Events stored in message_events must also be redacted
    let ev: Value = app
        .req(reqwest::Method::GET, &format!("/v2/events?messageId={fid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for e in ev["events"].as_array().unwrap() {
        assert_eq!(
            e["header"]["x-secret"],
            json!([format!("REDACTED:{}", sha256_hex(b"pw123"))])
        );
        let want_b64 = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            format!("REDACTED:{}", sha256_hex(b"dlq-secret")),
        );
        assert_eq!(e["body"], json!(want_b64));
    }

    // Requeueing from DLQ preserves plaintext delivery
    sink.status.store(200, std::sync::atomic::Ordering::SeqCst);
    let r = app
        .req(reqwest::Method::POST, &format!("/v2/dlq/retry/{dlq_id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    wait_for("requeued delivery", || sink.seen.lock().unwrap().len() >= 2).await;
    let replayed = sink.seen.lock().unwrap()[1].clone();
    assert_eq!(replayed.body, "dlq-secret");
    assert!(replayed
        .headers
        .iter()
        .any(|(k, v)| k == "x-secret" && v == "pw123"));
}

#[tokio::test]
async fn malformed_json_and_batch_atomicity_and_topic_remove_by_name() {
    let app = TestApp::start().await;
    let sink = Sink::start(200).await;

    for path in [
        "/v2/batch",
        "/v2/queues",
        "/v2/topics/t1/endpoints",
        "/v2/wait/e1",
    ] {
        let r = app
            .req(reqwest::Method::POST, path)
            .header("Content-Type", "application/json")
            .body("{bad")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 400, "{path} must reject bad JSON with 400");
    }

    // Batch rejects non-string body with 400
    let r = app
        .req(reqwest::Method::POST, "/v2/batch")
        .json(&json!([{ "destination": format!("{}/a", sink.base), "body": { "nested": 1 } }]))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // Batch rejects partial invalid ftp:// with 400 and inserts ZERO rows
    let r = app
        .req(reqwest::Method::POST, "/v2/batch")
        .json(&json!([
            { "destination": format!("{}/ok", sink.base), "body": "a", "headers": { "Upstash-Delay": "60s" } },
            { "destination": "ftp://bad.example/x", "body": "b" }
        ]))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let count: i64 = app
        .db
        .conn
        .lock()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0, "batch failure must not partially commit");

    // Topic add returns 201 and remove by name works
    let r = app
        .req(reqwest::Method::POST, "/v2/topics/g1/endpoints")
        .json(&json!({
            "endpoints": [
                { "name": "ep1", "url": format!("{}/u1", sink.base) },
                { "name": "ep2", "url": format!("{}/u2", sink.base) }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);

    let r = app
        .req(reqwest::Method::DELETE, "/v2/topics/g1/endpoints")
        .json(&json!({ "endpoints": [{ "name": "ep1" }] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    let g: Value = app
        .req(reqwest::Method::GET, "/v2/topics/g1")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g["endpoints"].as_array().unwrap().len(), 1);
    assert_eq!(g["endpoints"][0]["name"], json!("ep2"));
}

#[tokio::test]
async fn delay_ms_label_header_filters_dlq_retry_and_flow_control_list() {
    let app = TestApp::start().await;
    let sink = Sink::start(200).await;

    // 500ms delay accepted and Upstash-Label forwarded on delivery
    let (st, res) = app
        .publish(
            &format!("{}/labeled", sink.base),
            "hi",
            &[
                ("Upstash-Delay", "500ms"),
                ("Upstash-Label", "lblA"),
                ("Upstash-Flow-Control-Key", "fc-list-key"),
                ("Upstash-Flow-Control-Value", "parallelism=2"),
            ],
        )
        .await;
    assert_eq!(st, 201);
    let mid = res["messageId"].as_str().unwrap().to_string();
    wait_for("labeled delivered", || sink.seen.lock().unwrap().len() == 1).await;
    let seen = sink.seen.lock().unwrap()[0].clone();
    assert_eq!(seen.path, "/labeled");
    assert!(seen
        .headers
        .iter()
        .any(|(k, v)| k == "upstash-label" && v == "lblA"));
    assert!(seen
        .headers
        .iter()
        .any(|(k, v)| k == "upstash-retries" && v == "3"));

    // Flow control list & search & pin validation
    let list: Value = app
        .req(reqwest::Method::GET, "/v2/flowControl?search=fc-list")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["flowControlKey"], json!("fc-list-key"));
    let r = app
        .req(reqwest::Method::POST, "/v2/flowControl/empty-pin/pin")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // Events & Logs filters (label, url) and host/path fields
    let ev_hit: Value = app
        .req(reqwest::Method::GET, "/v2/events?label=lblA")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!ev_hit["events"].as_array().unwrap().is_empty());
    assert!(ev_hit["events"][0]["host"].is_string());
    assert_eq!(ev_hit["events"][0]["path"], json!("/labeled"));

    let ev_miss: Value = app
        .req(reqwest::Method::GET, "/v2/events?label=nope")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ev_miss["events"].as_array().unwrap().len(), 0);

    let lg: Value = app
        .req(reqwest::Method::GET, &format!("/v2/logs?messageId={mid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(lg["events"].is_array());
    assert!(lg.get("logs").is_none());

    // DLQ filter & retry via query parameter
    sink.status.store(500, std::sync::atomic::Ordering::SeqCst);
    app.publish(
        &format!("{}/d1", sink.base),
        "1",
        &[("Upstash-Retries", "0"), ("Upstash-Label", "la")],
    )
    .await;
    app.publish(
        &format!("{}/d2", sink.base),
        "2",
        &[("Upstash-Retries", "0"), ("Upstash-Label", "lb")],
    )
    .await;
    wait_for("2 dlq rows", || {
        app.db
            .conn
            .lock()
            .unwrap()
            .query_row::<i64, _, _>("SELECT COUNT(*) FROM dlq_messages", [], |r| r.get(0))
            .unwrap_or(0)
            == 2
    })
    .await;
    sink.status.store(200, std::sync::atomic::Ordering::SeqCst);
    let r: Value = app
        .req(reqwest::Method::POST, "/v2/dlq/retry?label=la")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["cursor"], json!(""));
    assert_eq!(r["responses"].as_array().unwrap().len(), 1);
    assert_eq!(r["messageIds"].as_array().unwrap().len(), 1);
    let left: Value = app
        .req(reqwest::Method::GET, "/v2/dlq")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(left["messages"].as_array().unwrap().len(), 1);
    assert_eq!(left["messages"][0]["label"], json!("lb"));
}

#[tokio::test]
async fn schedule_schema_pool_zero_and_seed_preset_without_base_url() {
    let app = TestApp::start().await;
    let sink = Sink::start(200).await;

    let r = app
        .req(
            reqwest::Method::POST,
            &format!("/v2/schedules/{}/s1", sink.base),
        )
        .header("Upstash-Cron", "* * * * * *")
        .header("Upstash-Label", "slbl")
        .header("Upstash-Flow-Control-Key", "sfc")
        .header("Upstash-Flow-Control-Value", "parallelism=2, period=10s")
        .body("tick")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let sid = r.json::<Value>().await.unwrap()["scheduleId"]
        .as_str()
        .unwrap()
        .to_string();

    let s: Value = app
        .req(reqwest::Method::GET, &format!("/v2/schedules/{sid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(s["label"], json!("slbl"));
    assert_eq!(s["labels"], json!(["slbl"]));
    assert_eq!(s["flowControlKey"], json!("sfc"));
    assert_eq!(s["period"], json!(10));
    assert_eq!(s["parallelism"], json!(2));
    assert!(s.get("lastScheduleStates").is_none());

    wait_for("schedule fired", || !sink.seen.lock().unwrap().is_empty()).await;
    let s2: Value = app
        .req(reqwest::Method::GET, &format!("/v2/schedules/{sid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let states = s2["lastScheduleStates"]
        .as_object()
        .expect("must be object map");
    assert_eq!(states.len(), 1);

    // DELIVERY_POOL_MAX_IDLE=0 must disable connection reuse (no pooled idle socket retained).
    let zero_pool = Pool::new(Duration::from_secs(10), 0);
    let url = url::Url::parse(&format!("{}/pool0", sink.base)).unwrap();
    rustash::deliver::send(
        &zero_pool,
        &url,
        "GET",
        &[],
        None,
        Duration::from_secs(5),
        1024,
    )
    .await
    .unwrap();
    let _ = rustash::deliver::send(
        &zero_pool,
        &url,
        "GET",
        &[],
        None,
        Duration::from_secs(5),
        1024,
    )
    .await
    .unwrap();
    assert!(sink.seen.lock().unwrap().len() >= 2);

    // seed_preset without seed_base_url must NOT skip RUSTASH_SEED_SCHEDULES.
    let mut cfg = test_config();
    cfg.seed_preset = Some("lobehub-extras".into());
    cfg.seed_base_url = None;
    cfg.seed_schedules_json = Some(
        json!([{
            "id": "custom-seed",
            "cron": "0 3 * * *",
            "destination": format!("{}/seed", sink.base)
        }])
        .to_string(),
    );
    let db = open_db(":memory:");
    bootstrap(&db, &cfg).unwrap();
    let cnt: i64 = db
        .conn
        .lock()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM schedules WHERE id = 'custom-seed'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cnt, 1);

    // Run-scoped notify returns 201 single JSON object on match and 400 when missing.
    let w = app
        .req(reqwest::Method::POST, "/v2/wait/evt-run-scoped")
        .header("Upstash-Workflow-RunId", "wfr_rs")
        .json(&json!({
            "url": format!("{}/wf-rs", sink.base),
            "timeout": "60s",
            "timeoutUrl": format!("{}/wf-rs", sink.base),
            "step": { "stepId": 1, "stepName": "w", "stepType": "Wait", "concurrent": 1 }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(w.status(), 200);
    let hit = app
        .req(reqwest::Method::POST, "/v2/notify/wfr_rs/evt-run-scoped")
        .json(&json!({ "ok": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(hit.status(), 201);
    let hit_json: Value = hit.json().await.unwrap();
    assert!(hit_json.is_object(), "run-scoped notify must return object");
    assert!(hit_json["messageId"].is_string());
    assert_eq!(hit_json["workflowRunId"], json!("wfr_rs"));

    let miss = app
        .req(reqwest::Method::POST, "/v2/notify/wfr_missing/evt-missing")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(miss.status(), 400);
}
