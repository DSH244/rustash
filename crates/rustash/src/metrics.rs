//! Runtime metrics and Prometheus text exposition.
//!
//! The process-local counters are updated by the delivery and retention paths. Queue,
//! DLQ, and SQLite gauges are queried on scrape so the endpoint reflects the database
//! rather than a second in-memory approximation.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::Connection;

use crate::config::Config;
use crate::retention::SweepCounts;
use crate::time::now_ms;

const RETENTION_DELETED_TARGETS: [&str; 5] = [
    "dedupe",
    "message_events",
    "dlq_messages",
    "terminal_workflow_runs",
    "orphaned_workflow_steps",
];
const RETENTION_UPDATED_TARGETS: [&str; 2] = ["stuck_workflow_runs", "event_response_bodies"];

static DELIVERIES_SUCCEEDED: AtomicU64 = AtomicU64::new(0);
static DELIVERIES_RETRIED: AtomicU64 = AtomicU64::new(0);
static DELIVERIES_FAILED: AtomicU64 = AtomicU64::new(0);
static DELIVERY_DURATION_MS_SUM: AtomicU64 = AtomicU64::new(0);
static DELIVERY_DURATION_MS_COUNT: AtomicU64 = AtomicU64::new(0);
static DELIVERY_LATENCY_MS_SUM: AtomicU64 = AtomicU64::new(0);
static DELIVERY_LATENCY_MS_COUNT: AtomicU64 = AtomicU64::new(0);
static RETENTION_DELETED: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];
static RETENTION_UPDATED: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
static RETENTION_LAST_RUN_SECONDS: AtomicU64 = AtomicU64::new(0);

pub fn record_delivery_succeeded() {
    DELIVERIES_SUCCEEDED.fetch_add(1, Ordering::Relaxed);
}

// Attempt-level counters: retried/failed increment once per delivery attempt even when
// the lease fence is lost; succeeded is gated by `complete_delivery` ownership.
pub fn record_delivery_retried() {
    DELIVERIES_RETRIED.fetch_add(1, Ordering::Relaxed);
}

pub fn record_delivery_failed() {
    DELIVERIES_FAILED.fetch_add(1, Ordering::Relaxed);
}

pub fn record_delivery_duration(duration_ms: u64, latency_ms: u64) {
    DELIVERY_DURATION_MS_SUM.fetch_add(duration_ms, Ordering::Relaxed);
    DELIVERY_DURATION_MS_COUNT.fetch_add(1, Ordering::Relaxed);
    DELIVERY_LATENCY_MS_SUM.fetch_add(latency_ms, Ordering::Relaxed);
    DELIVERY_LATENCY_MS_COUNT.fetch_add(1, Ordering::Relaxed);
}

pub fn record_retention(counts: &SweepCounts, now: i64) {
    let deleted = [
        counts.dedupe,
        counts.events,
        counts.dlq,
        counts.terminal_runs,
        counts.orphan_steps,
    ];
    for (counter, value) in RETENTION_DELETED.iter().zip(deleted) {
        counter.fetch_add(value as u64, Ordering::Relaxed);
    }
    let updated = [counts.stuck_runs, counts.event_response_bodies];
    for (counter, value) in RETENTION_UPDATED.iter().zip(updated) {
        counter.fetch_add(value as u64, Ordering::Relaxed);
    }
    RETENTION_LAST_RUN_SECONDS.store(now.max(0) as u64 / 1000, Ordering::Relaxed);
}

#[derive(Debug)]
pub struct MetricsSnapshot {
    messages_due: i64,
    messages_delayed: i64,
    messages_leased: i64,
    oldest_due_ms: i64,
    dlq_messages: i64,
    dlq_by_kind: Vec<(String, i64)>,
    deliveries_succeeded: u64,
    deliveries_retried: u64,
    deliveries_failed: u64,
    delivery_duration_ms_sum: u64,
    delivery_duration_ms_count: u64,
    delivery_latency_ms_sum: u64,
    delivery_latency_ms_count: u64,
    db_size_bytes: i64,
    db_freelist_count: i64,
    retention_deleted: Vec<(&'static str, u64)>,
    retention_updated: Vec<(&'static str, u64)>,
    retention_last_run_seconds: u64,
}

pub fn collect(conn: &Connection, config: &Config) -> rusqlite::Result<MetricsSnapshot> {
    let now = now_ms();
    let (messages_due, messages_delayed, messages_leased, oldest_due_ms) = conn.query_row(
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
    )?;

    let dlq_messages = conn.query_row("SELECT COUNT(*) FROM dlq_messages", [], |row| row.get(0))?;
    let mut kinds = BTreeMap::from([
        ("message".to_string(), 0i64),
        ("failure_callback".to_string(), 0i64),
    ]);
    {
        let mut stmt = conn.prepare("SELECT kind, COUNT(*) FROM dlq_messages GROUP BY kind")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        for row in rows {
            let (kind, count) = row?;
            kinds.insert(kind, count);
        }
    }

    let db_freelist_count: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    let db_size_bytes = if is_memory_database(&config.sqlite_path()) {
        0
    } else {
        let page_count: i64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
        let page_size: i64 = conn.query_row("PRAGMA page_size", [], |row| row.get(0))?;
        page_count.saturating_mul(page_size)
    };

    Ok(MetricsSnapshot {
        messages_due,
        messages_delayed,
        messages_leased,
        oldest_due_ms: oldest_due_ms.max(0),
        dlq_messages,
        dlq_by_kind: kinds.into_iter().collect(),
        deliveries_succeeded: DELIVERIES_SUCCEEDED.load(Ordering::Relaxed),
        deliveries_retried: DELIVERIES_RETRIED.load(Ordering::Relaxed),
        deliveries_failed: DELIVERIES_FAILED.load(Ordering::Relaxed),
        delivery_duration_ms_sum: DELIVERY_DURATION_MS_SUM.load(Ordering::Relaxed),
        delivery_duration_ms_count: DELIVERY_DURATION_MS_COUNT.load(Ordering::Relaxed),
        delivery_latency_ms_sum: DELIVERY_LATENCY_MS_SUM.load(Ordering::Relaxed),
        delivery_latency_ms_count: DELIVERY_LATENCY_MS_COUNT.load(Ordering::Relaxed),
        db_size_bytes,
        db_freelist_count,
        retention_deleted: RETENTION_DELETED_TARGETS
            .iter()
            .zip(RETENTION_DELETED.iter())
            .map(|(target, counter)| (*target, counter.load(Ordering::Relaxed)))
            .collect(),
        retention_updated: RETENTION_UPDATED_TARGETS
            .iter()
            .zip(RETENTION_UPDATED.iter())
            .map(|(target, counter)| (*target, counter.load(Ordering::Relaxed)))
            .collect(),
        retention_last_run_seconds: RETENTION_LAST_RUN_SECONDS.load(Ordering::Relaxed),
    })
}

impl MetricsSnapshot {
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(4096);
        write_gauge(
            &mut out,
            "rustash_messages_due",
            "Pending messages whose scheduled delivery time has arrived.",
            self.messages_due,
        );
        write_gauge(
            &mut out,
            "rustash_messages_delayed",
            "Pending messages scheduled for a future delivery time.",
            self.messages_delayed,
        );
        write_gauge(
            &mut out,
            "rustash_messages_leased",
            "Messages currently leased to a delivery worker.",
            self.messages_leased,
        );
        write_gauge_float(
            &mut out,
            "rustash_oldest_due_message_age_seconds",
            "Age of the oldest due message in seconds.",
            self.oldest_due_ms as f64 / 1000.0,
        );
        write_gauge(
            &mut out,
            "rustash_dlq_messages",
            "Current number of messages in the DLQ.",
            self.dlq_messages,
        );
        out.push_str("# HELP rustash_dlq_messages_by_kind Current DLQ messages grouped by kind.\n");
        out.push_str("# TYPE rustash_dlq_messages_by_kind gauge\n");
        for (kind, count) in &self.dlq_by_kind {
            let _ = writeln!(
                out,
                "rustash_dlq_messages_by_kind{{kind=\"{}\"}} {}",
                escape_label_value(kind),
                count
            );
        }
        write_counter(
            &mut out,
            "rustash_deliveries_succeeded_total",
            "Delivery attempts that settled the message successfully.",
            self.deliveries_succeeded,
        );
        write_counter(
            &mut out,
            "rustash_deliveries_retried_total",
            "Delivery attempts classified for retry.",
            self.deliveries_retried,
        );
        write_counter(
            &mut out,
            "rustash_deliveries_failed_total",
            "Delivery attempts that exhausted retries into the DLQ.",
            self.deliveries_failed,
        );
        write_summary(
            &mut out,
            "rustash_delivery_duration_ms",
            "Delivery HTTP request duration in milliseconds.",
            self.delivery_duration_ms_sum,
            self.delivery_duration_ms_count,
        );
        write_summary(
            &mut out,
            "rustash_delivery_latency_ms",
            "Delivery latency from scheduled time to result in milliseconds.",
            self.delivery_latency_ms_sum,
            self.delivery_latency_ms_count,
        );
        write_gauge(
            &mut out,
            "rustash_db_size_bytes",
            "SQLite database size in bytes.",
            self.db_size_bytes,
        );
        write_gauge(
            &mut out,
            "rustash_db_freelist_count",
            "SQLite freelist page count.",
            self.db_freelist_count,
        );
        out.push_str(
            "# HELP rustash_retention_deleted_rows_total Rows deleted by retention sweeps.\n",
        );
        out.push_str("# TYPE rustash_retention_deleted_rows_total counter\n");
        for (target, value) in &self.retention_deleted {
            let _ = writeln!(
                out,
                "rustash_retention_deleted_rows_total{{target=\"{}\"}} {}",
                target, value
            );
        }
        out.push_str(
            "# HELP rustash_retention_updated_rows_total Rows updated by retention sweeps.\n",
        );
        out.push_str("# TYPE rustash_retention_updated_rows_total counter\n");
        for (target, value) in &self.retention_updated {
            let _ = writeln!(
                out,
                "rustash_retention_updated_rows_total{{target=\"{}\"}} {}",
                target, value
            );
        }
        write_gauge(
            &mut out,
            "rustash_retention_last_run_timestamp_seconds",
            "Unix timestamp of the last completed retention sweep.",
            self.retention_last_run_seconds,
        );
        out
    }
}

fn is_memory_database(path: &str) -> bool {
    let path = path.trim();
    path.is_empty()
        || path == ":memory:"
        || path.starts_with(":memory:")
        || path.contains("mode=memory")
}

fn escape_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

fn write_gauge<T: std::fmt::Display>(out: &mut String, name: &str, help: &str, value: T) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    let _ = writeln!(out, "{name} {value}");
}

fn write_gauge_float(out: &mut String, name: &str, help: &str, value: f64) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    let _ = writeln!(out, "{name} {value:.3}");
}

fn write_counter<T: std::fmt::Display>(out: &mut String, name: &str, help: &str, value: T) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} counter");
    let _ = writeln!(out, "{name} {value}");
}

fn write_summary(out: &mut String, name: &str, help: &str, sum: u64, count: u64) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} summary");
    let _ = writeln!(out, "{name}_sum {sum}");
    let _ = writeln!(out, "{name}_count {count}");
}
