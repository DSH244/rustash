//! Admin tenant registry and request/SSRF limit behavior: real axum server, real
//! dispatch engine and real SQLite, exercised end-to-end.

use std::net::SocketAddr;
use std::sync::Arc;

use serde_json::{json, Value};

use rustash::{bootstrap, build_router, config::Config, engine::Engine, http::AppState, open_db};

const TOKEN: &str = "test-token-1234567890";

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

struct Sink {
    addr: SocketAddr,
}

impl Sink {
    async fn start() -> Sink {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    continue;
                };
                drop(sock);
            }
        });
        Sink { addr }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }
}

struct TestApp {
    base: String,
    client: reqwest::Client,
}

impl TestApp {
    async fn start() -> TestApp {
        TestApp::start_with_config(test_config()).await
    }

    async fn start_with_config(config: Config) -> TestApp {
        let config = Arc::new(config);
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
            client: reqwest::Client::new(),
        }
    }

    fn req(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{}", self.base, path))
            .bearer_auth(TOKEN)
    }
}

#[tokio::test]
async fn body_limit_412() {
    let mut config = test_config();
    config.max_body_bytes = 8;
    let app = TestApp::start_with_config(config).await;
    let sink = Sink::start().await;

    let r = app
        .req(
            reqwest::Method::POST,
            &format!("/v2/publish/{}", sink.url("/x")),
        )
        .body("way too long for the limit")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 412);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"],
        json!("request body exceeds MAX_BODY_BYTES (8 bytes)")
    );

    // batch items get the item-shaped message
    let r = app
        .req(reqwest::Method::POST, "/v2/batch")
        .json(&json!([{"destination": sink.url("/x"), "body": "far too long body"}]))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 412);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"],
        json!("body exceeds MAX_BODY_BYTES (8 bytes)")
    );
}

/// The router sets a physical body ceiling 1 MiB above the business limit. A body past
/// it is rejected by axum with 413 before buffering — this is memory safety for
/// chunked/unbounded requests, not a QStash contract (the docs cap the size, not the
/// error shape). Just inside the ceiling, the business 412 still answers as documented.
#[tokio::test]
async fn body_past_physical_ceiling_is_rejected_413() {
    let mut config = test_config();
    config.max_body_bytes = 8;
    let app = TestApp::start_with_config(config).await;
    let sink = Sink::start().await;

    // Just under the physical ceiling (8 + 1 MiB): the business 412 path.
    let just_under = vec![b'x'; 1024 * 1024];
    let r = app
        .req(
            reqwest::Method::POST,
            &format!("/v2/publish/{}", sink.url("/x")),
        )
        .body(just_under)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 412);

    // Far past it: axum's hard 413 without ever buffering the whole body.
    let way_over = vec![b'x'; 2 * 1024 * 1024];
    let r = app
        .req(
            reqwest::Method::POST,
            &format!("/v2/publish/{}", sink.url("/x")),
        )
        .body(way_over)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 413);
}

#[tokio::test]
async fn ssrf_blocks_private_and_metadata_by_default() {
    let mut config = test_config();
    config.allow_private_destinations = false;
    let app = TestApp::start_with_config(config).await;

    let r = app
        .req(reqwest::Method::POST, "/v2/publish/http://127.0.0.1:9/boom")
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"],
        json!("destination address is not allowed")
    );

    let r = app
        .req(
            reqwest::Method::POST,
            "/v2/publish/http://169.254.169.254/latest/meta-data",
        )
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // JS isUrl only matches ^https?:// — anything else is a URL-group name, so ftp://
    // never reaches the structural validator on publish; it 404s as an unknown group.
    let r = app
        .req(reqwest::Method::POST, "/v2/publish/ftp://example.com/")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"],
        json!(r#"URL group "ftp://example.com/" not found"#)
    );

    // the http(s)-scheme structural errors DO fire for well-formed-but-bad URLs
    let r = app
        .req(
            reqwest::Method::POST,
            "/v2/publish/http://user:pass@example.com/",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"],
        json!("destination URL must not contain credentials")
    );
}

#[tokio::test]
async fn admin_registry_lifecycle() {
    let mut config = test_config();
    config.admin_token = Some("admin-secret".into());
    let app = TestApp::start_with_config(config).await;

    // No token / wrong token → 401 (and the tenant token can never reach /admin).
    let r = app
        .client
        .get(format!("{}/admin/tenants", app.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"],
        json!("invalid admin token")
    );
    let r = app
        .client
        .get(format!("{}/admin/tenants", app.base))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    let r = app
        .client
        .post(format!("{}/admin/tenants", app.base))
        .bearer_auth("admin-secret")
        .json(&json!({"name": "acme", "externalId": "ext-1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let created: Value = r.json().await.unwrap();
    let tenant_id = created["tenantId"].as_str().unwrap().to_string();
    assert_eq!(created["name"], json!("acme"));
    assert_eq!(created["externalId"], json!("ext-1"));
    assert_eq!(created["existed"], json!(false));
    assert!(created["token"].as_str().unwrap().starts_with("hs_"));
    assert!(created["currentSigningKey"]
        .as_str()
        .unwrap()
        .starts_with("sig_"));
    let created_next = created["nextSigningKey"].as_str().unwrap().to_string();

    // Idempotent on externalId: no plaintext token the second time.
    let r = app
        .client
        .post(format!("{}/admin/tenants", app.base))
        .bearer_auth("admin-secret")
        .json(&json!({"name": "other", "externalId": "ext-1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let again: Value = r.json().await.unwrap();
    assert_eq!(again["tenantId"], json!(tenant_id));
    assert_eq!(again["name"], json!("acme"));
    assert_eq!(again["existed"], json!(true));
    assert!(again.get("token").is_none());

    let list = app
        .client
        .get(format!("{}/admin/tenants", app.base))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(list.as_array().unwrap().len(), 2); // bootstrap + acme
    assert!(list
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["tenantId"] == json!(tenant_id)));

    let detail = app
        .client
        .get(format!("{}/admin/tenants/{}", app.base, tenant_id))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        detail["usage"],
        json!({"messages": 0, "schedules": 0, "dlq": 0})
    );

    // Rotate token: the new token resolves to the tenant.
    let rotated = app
        .client
        .post(format!(
            "{}/admin/tenants/{}/rotate-token",
            app.base, tenant_id
        ))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let new_token = rotated["token"].as_str().unwrap().to_string();
    assert!(new_token.starts_with("hs_"));
    let r = app
        .client
        .get(format!("{}/v2/keys", app.base))
        .bearer_auth(&new_token)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    // Rotate keys: current := previous next; next := fresh.
    let keys = app
        .client
        .post(format!(
            "{}/admin/tenants/{}/rotate-keys",
            app.base, tenant_id
        ))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(keys["current"], json!(created_next));
    assert_ne!(keys["next"], json!(created_next));

    let r = app
        .client
        .delete(format!("{}/admin/tenants/{}", app.base, tenant_id))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = app
        .client
        .get(format!("{}/admin/tenants/{}", app.base, tenant_id))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    // The deleted tenant's token no longer resolves.
    let r = app
        .client
        .get(format!("{}/v2/keys", app.base))
        .bearer_auth(&new_token)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
}

#[tokio::test]
async fn admin_router_is_absent_without_admin_token() {
    let app = TestApp::start().await;
    let r = app
        .client
        .get(format!("{}/admin/tenants", app.base))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
}
