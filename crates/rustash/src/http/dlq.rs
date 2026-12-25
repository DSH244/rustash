//! `dlq`: list (cursor-paged), read, delete, retry, and the two bulk variants.

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::Json;
use serde_json::{json, Map, Value};

use crate::model::DlqRow;
use crate::store::{dlq_cols, requeue_dlq_row, row_to_dlq};
use crate::time::now_ms;

use super::auth::Authed;
use super::error::{ApiResult, AppError};
use super::paging::{decode_cursor, encode_cursor};
use super::wire::empty_chunked;
use super::AppState;

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct DlqQuery {
    count: Option<String>,
    cursor: Option<String>,
    message_id: Option<String>,
    url: Option<String>,
    topic_name: Option<String>,
    schedule_id: Option<String>,
    queue_name: Option<String>,
    label: Option<String>,
    kind: Option<String>,
    source_message_id: Option<String>,
    response_status: Option<String>,
    caller_ip: Option<String>,
    from_date: Option<String>,
    to_date: Option<String>,
    from_dlq_created_at: Option<String>,
    to_dlq_created_at: Option<String>,
}

fn add_cond(
    sql: &mut String,
    args: &mut Vec<Box<dyn rusqlite::types::ToSql>>,
    cond: &str,
    val: Box<dyn rusqlite::types::ToSql>,
) {
    let idx = args.len() + 1;
    sql.push_str(&format!(" AND {cond} ?{idx}"));
    args.push(val);
}

#[derive(Default)]
struct DlqFilter {
    message_id: Option<String>,
    url: Option<String>,
    topic_name: Option<String>,
    schedule_id: Option<String>,
    queue_name: Option<String>,
    label: Option<String>,
    kind: Option<String>,
    source_message_id: Option<String>,
    response_status: Option<i64>,
    caller_ip: Option<String>,
    from_date: Option<i64>,
    to_date: Option<i64>,
    from_dlq_created_at: Option<i64>,
    to_dlq_created_at: Option<i64>,
}

impl DlqFilter {
    fn from_query(q: &DlqQuery) -> Self {
        let parse = |s: &Option<String>| s.as_deref().and_then(|v| v.parse::<i64>().ok());
        Self {
            message_id: q.message_id.clone(),
            url: q.url.clone(),
            topic_name: q.topic_name.clone(),
            schedule_id: q.schedule_id.clone(),
            queue_name: q.queue_name.clone(),
            label: q.label.clone(),
            kind: q.kind.clone(),
            source_message_id: q.source_message_id.clone(),
            response_status: parse(&q.response_status),
            caller_ip: q.caller_ip.clone(),
            from_date: parse(&q.from_date),
            to_date: parse(&q.to_date),
            from_dlq_created_at: parse(&q.from_dlq_created_at),
            to_dlq_created_at: parse(&q.to_dlq_created_at),
        }
    }
}

fn append_dlq_filters(
    sql: &mut String,
    args: &mut Vec<Box<dyn rusqlite::types::ToSql>>,
    f: &DlqFilter,
) {
    for (col, val) in [
        ("message_id", &f.message_id),
        ("url", &f.url),
        ("topic_name", &f.topic_name),
        ("schedule_id", &f.schedule_id),
        ("queue_name", &f.queue_name),
        ("kind", &f.kind),
        ("caller_ip", &f.caller_ip),
    ] {
        if let Some(v) = val.as_ref().filter(|s| !s.is_empty()) {
            add_cond(sql, args, &format!("{col} ="), Box::new(v.clone()));
        }
    }
    if let Some(label) = f.label.as_ref().filter(|s| !s.is_empty()) {
        let idx = args.len() + 1;
        sql.push_str(&format!(
            " AND EXISTS (SELECT 1 FROM json_each(dlq_messages.labels) WHERE value = ?{idx})"
        ));
        args.push(Box::new(label.clone()));
    }
    for (cond, val) in [
        ("response_status =", f.response_status),
        ("created_at >=", f.from_date),
        ("created_at <=", f.to_date),
        ("dlq_created_at >=", f.from_dlq_created_at),
        ("dlq_created_at <=", f.to_dlq_created_at),
    ] {
        if let Some(v) = val {
            add_cond(sql, args, cond, Box::new(v));
        }
    }
    if let Some(source_id) = f.source_message_id.as_ref().filter(|s| !s.is_empty()) {
        let idx = args.len() + 1;
        sql.push_str(&format!(
            " AND (CASE WHEN kind = 'failure_callback' THEN COALESCE(CASE WHEN json_valid(CAST(body AS TEXT)) THEN json_extract(CAST(body AS TEXT), '$.sourceMessageId') END, message_id) ELSE message_id END) = ?{idx}"
        ));
        args.push(Box::new(source_id.clone()));
    }
}

fn load_dlq(conn: &rusqlite::Connection, tenant_id: &str, dlq_id: &str) -> ApiResult<DlqRow> {
    conn.prepare(&format!(
        "SELECT {} FROM dlq_messages WHERE dlq_id = ?1 AND tenant_id = ?2",
        dlq_cols()
    ))
    .and_then(|mut s| s.query_row(rusqlite::params![dlq_id, tenant_id], row_to_dlq))
    .map_err(|_| AppError::new(404, "DLQ message not found"))
}

pub(super) async fn list_dlq(
    State(state): State<AppState>,
    Authed(tenant): Authed,
    Query(q): Query<DlqQuery>,
) -> ApiResult<Json<Value>> {
    let limit = q
        .count
        .as_deref()
        .and_then(|c| c.parse::<i64>().ok())
        .unwrap_or(100)
        .min(100);
    let mut sql = format!(
        "SELECT {} FROM dlq_messages WHERE tenant_id = ?1",
        dlq_cols()
    );
    let mut args: Vec<Box<dyn rusqlite::types::ToSql>> = vec![Box::new(tenant.id.clone())];
    append_dlq_filters(&mut sql, &mut args, &DlqFilter::from_query(&q));
    if let Some(cursor) = &q.cursor {
        if let Some((ms, id)) = decode_cursor(cursor) {
            let idx = args.len() + 1;
            sql.push_str(&format!(
                " AND (dlq_created_at < ?{i} OR (dlq_created_at = ?{j} AND dlq_id < ?{k}))",
                i = idx,
                j = idx + 1,
                k = idx + 2
            ));
            args.push(Box::new(ms));
            args.push(Box::new(ms));
            args.push(Box::new(id));
        }
    }
    let lim_idx = args.len() + 1;
    sql.push_str(&format!(
        " ORDER BY dlq_created_at DESC, dlq_id DESC LIMIT ?{lim_idx}"
    ));
    args.push(Box::new(limit + 1));
    let conn = state.db.conn.lock().unwrap();
    let mut stmt = conn.prepare(&sql).map_err(|_| AppError::internal())?;
    let refs: Vec<&dyn rusqlite::types::ToSql> = args.iter().map(|a| a.as_ref()).collect();
    let rows: Vec<DlqRow> = stmt
        .query_map(refs.as_slice(), row_to_dlq)
        .map_err(|_| AppError::internal())?
        .filter_map(|x| x.ok())
        .collect();
    let page: Vec<&DlqRow> = rows.iter().take(limit as usize).collect();
    let next_cursor = if rows.len() as i64 > limit {
        page.last()
            .map(|d| encode_cursor(d.dlq_created_at, &d.dlq_id))
    } else {
        None
    };
    let mut out = Map::new();
    out.insert(
        "messages".into(),
        Value::Array(page.iter().map(|d| d.to_dlq_json()).collect()),
    );
    if let Some(c) = next_cursor {
        out.insert("cursor".into(), json!(c));
    }
    Ok(Json(Value::Object(out)))
}

pub(super) async fn get_dlq(
    State(state): State<AppState>,
    Authed(tenant): Authed,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let conn = state.db.conn.lock().unwrap();
    Ok(Json(load_dlq(&conn, &tenant.id, &id)?.to_dlq_json()))
}

pub(super) async fn delete_dlq(
    State(state): State<AppState>,
    Authed(tenant): Authed,
    Path(id): Path<String>,
) -> ApiResult<Response> {
    {
        let conn = state.db.conn.lock().unwrap();
        load_dlq(&conn, &tenant.id, &id)?;
        conn.execute("DELETE FROM dlq_messages WHERE dlq_id = ?1", [&id])?;
    }
    Ok(empty_chunked(StatusCode::OK))
}

#[derive(serde::Deserialize, Default)]
struct DlqIdsFilter {
    #[serde(rename = "dlqIds")]
    dlq_ids: Option<Vec<String>>,
}

pub(super) async fn bulk_delete_dlq(
    State(state): State<AppState>,
    Authed(tenant): Authed,
    body: Bytes,
) -> ApiResult<Json<Value>> {
    let filter: DlqIdsFilter = serde_json::from_slice(&body).unwrap_or_default();
    let conn = state.db.conn.lock().unwrap();
    let deleted = match filter.dlq_ids.filter(|v| !v.is_empty()) {
        Some(ids) => {
            let marks = (0..ids.len())
                .map(|i| format!("?{}", i + 2))
                .collect::<Vec<_>>()
                .join(",");
            let sql =
                format!("DELETE FROM dlq_messages WHERE tenant_id = ?1 AND dlq_id IN ({marks})");
            let mut args: Vec<Box<dyn rusqlite::types::ToSql>> = vec![Box::new(tenant.id.clone())];
            for id in ids {
                args.push(Box::new(id));
            }
            let refs: Vec<&dyn rusqlite::types::ToSql> = args.iter().map(|a| a.as_ref()).collect();
            conn.execute(sql.as_str(), refs.as_slice())?
        }
        None => conn.execute(
            "DELETE FROM dlq_messages WHERE tenant_id = ?1",
            [&tenant.id],
        )?,
    };
    Ok(Json(json!({ "deleted": deleted })))
}

pub(super) async fn retry_dlq(
    State(state): State<AppState>,
    Authed(tenant): Authed,
    Path(id): Path<String>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let message_id = {
        let mut conn = state.db.conn.lock().unwrap();
        let row = load_dlq(&conn, &tenant.id, &id)?;
        requeue_dlq_row(&mut conn, &row, None)?
    };
    state.engine.notify_dirty();
    Ok((
        StatusCode::CREATED,
        Json(json!({ "messageId": message_id })),
    ))
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct BulkRetryRequest {
    dlq_ids: Option<Vec<String>>,
    filter: Option<Map<String, Value>>,
    max_count: Option<i64>,
    rate_per_second: Option<i64>,
}

fn filter_str(m: &Map<String, Value>, key: &str) -> Option<String> {
    m.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn filter_i64(m: &Map<String, Value>, key: &str) -> Option<i64> {
    m.get(key)
        .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse::<i64>().ok()))
}

pub(super) async fn bulk_retry_dlq(
    State(state): State<AppState>,
    Authed(tenant): Authed,
    Query(q): Query<DlqQuery>,
    body: Bytes,
) -> ApiResult<Json<Value>> {
    let req: BulkRetryRequest = serde_json::from_slice(&body).unwrap_or_default();
    let ids: Vec<String> = req.dlq_ids.unwrap_or_default();
    let explicit_ids = !ids.is_empty();
    let mut filter = DlqFilter::from_query(&q);
    if let Some(bf) = req.filter {
        filter.message_id = filter_str(&bf, "messageId").or(filter.message_id);
        filter.kind = filter_str(&bf, "kind").or(filter.kind);
        filter.url = filter_str(&bf, "url").or(filter.url);
        filter.topic_name = filter_str(&bf, "topicName").or(filter.topic_name);
        filter.schedule_id = filter_str(&bf, "scheduleId").or(filter.schedule_id);
        filter.queue_name = filter_str(&bf, "queueName").or(filter.queue_name);
        filter.label = filter_str(&bf, "label").or(filter.label);
        filter.caller_ip = filter_str(&bf, "callerIp").or(filter.caller_ip);
        filter.response_status = filter_i64(&bf, "responseStatus").or(filter.response_status);
        filter.from_date = filter_i64(&bf, "fromDate").or(filter.from_date);
        filter.to_date = filter_i64(&bf, "toDate").or(filter.to_date);
        filter.from_dlq_created_at =
            filter_i64(&bf, "fromDlqCreatedAt").or(filter.from_dlq_created_at);
        filter.to_dlq_created_at = filter_i64(&bf, "toDlqCreatedAt").or(filter.to_dlq_created_at);
    }
    if filter.kind.is_none() && !explicit_ids {
        filter.kind = Some("message".to_string());
    }
    let mut sql = format!(
        "SELECT {} FROM dlq_messages WHERE tenant_id = ?1",
        dlq_cols()
    );
    let mut args: Vec<Box<dyn rusqlite::types::ToSql>> = vec![Box::new(tenant.id.clone())];
    if explicit_ids {
        let first = args.len() + 1;
        let marks = (0..ids.len())
            .map(|i| format!("?{}", first + i))
            .collect::<Vec<_>>()
            .join(",");
        sql.push_str(&format!(" AND dlq_id IN ({marks})"));
        for id in ids {
            args.push(Box::new(id));
        }
    }
    append_dlq_filters(&mut sql, &mut args, &filter);
    let limit = req
        .max_count
        .filter(|n| *n > 0)
        .or_else(|| {
            q.count
                .as_deref()
                .and_then(|c| c.parse::<i64>().ok())
                .filter(|n| *n > 0)
        })
        .unwrap_or(1000);
    let limit_idx = args.len() + 1;
    sql.push_str(&format!(" ORDER BY rowid LIMIT ?{limit_idx}"));
    args.push(Box::new(limit));
    let mut conn = state.db.conn.lock().unwrap();
    let selected: Vec<DlqRow> = {
        let mut stmt = conn.prepare(&sql).map_err(|_| AppError::internal())?;
        let refs: Vec<&dyn rusqlite::types::ToSql> = args.iter().map(|a| a.as_ref()).collect();
        let rows = stmt
            .query_map(refs.as_slice(), row_to_dlq)
            .map_err(|_| AppError::internal())?
            .filter_map(|x| x.ok())
            .collect();
        rows
    };
    let rate = req.rate_per_second.filter(|n| *n > 0);
    let base = now_ms();
    let mut ids_out = Vec::new();
    for (i, row) in selected.into_iter().enumerate() {
        let not_before = rate.map(|r| base + (i as i64 * 1000) / r);
        ids_out.push(requeue_dlq_row(&mut conn, &row, not_before)?);
    }
    drop(conn);
    state.engine.notify_dirty();
    let responses: Vec<Value> = ids_out
        .iter()
        .map(|id| json!({ "messageId": id }))
        .collect();
    Ok(Json(json!({
        "cursor": "",
        "responses": responses,
        "messageIds": ids_out,
    })))
}
