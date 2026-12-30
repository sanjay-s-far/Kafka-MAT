//! History, alert rules and dashboards.
//! Realtime mode keeps 24 hours in memory. Flexi mode keeps 30 days in PostgreSQL.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgSslMode};
use sqlx::types::Json;

use crate::config::Database;
use crate::model::{AlertEvent, AlertRule};
use crate::now;

pub enum Store {
    Memory(Mutex<HashMap<(String, String), VecDeque<(i64, f64)>>>),
    Postgres(PgPool),
}

pub const REALTIME_HOURS: i64 = 24;
pub const FLEXI_HOURS: i64 = 24 * 30;
/// How many alert events are kept.
pub const EVENTS_KEPT: usize = 500;

const SCHEMA: &str = include_str!("../../deploy/postgres/schema.sql");
const TABLES: [&str; 3] = ["kmat_metrics", "kmat_alerts", "kmat_dashboards"];

impl Store {
    pub fn memory() -> Self {
        Store::Memory(Mutex::default())
    }

    /// Connects, and creates the tables if any of them is missing.
    pub async fn postgres(cfg: &Database) -> Result<Self> {
        let mut options = PgConnectOptions::new_without_pgpass()
            .host(&cfg.host)
            .port(cfg.port)
            .database(&cfg.name)
            .username(&cfg.username)
            .password(cfg.password.as_deref().unwrap_or_default())
            .ssl_mode(cfg.ssl_mode.parse::<PgSslMode>()?);
        if let Some(path) = &cfg.ssl_root_certificate {
            options = options.ssl_root_cert(path);
        }
        let db = PgPoolOptions::new()
            .max_connections(5)
            .acquire_timeout(Duration::from_secs(10))
            .connect_with(options)
            .await
            .with_context(|| format!("cannot connect to PostgreSQL at {}:{}, check the database section of config.yaml", cfg.host, cfg.port))?;
        let mut missing = Vec::new();
        for table in TABLES {
            // Looked up first, so a user without CREATE rights can use tables a DBA made.
            let found: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL").bind(table).fetch_one(&db).await?;
            if !found {
                missing.push(table);
            }
        }
        if !missing.is_empty() {
            sqlx::raw_sql(SCHEMA)
                .execute(&db)
                .await
                .with_context(|| format!("cannot create {}; run deploy/postgres/schema.sql by hand", missing.join(", ")))?;
            println!("Created PostgreSQL tables: {}", missing.join(", "));
        }
        Ok(Store::Postgres(db))
    }

    pub fn retention_hours(&self) -> i64 {
        match self {
            Store::Memory(_) => REALTIME_HOURS,
            Store::Postgres(_) => FLEXI_HOURS,
        }
    }

    pub async fn record(&self, cluster: &str, ts: i64, samples: &[(String, f64)]) -> Result<()> {
        let cutoff = ts - self.retention_hours() * 3600;
        match self {
            Store::Memory(m) => {
                let mut m = m.lock().expect("store");
                for (metric, value) in samples {
                    m.entry((cluster.into(), metric.clone())).or_default().push_back((ts, *value));
                }
                m.retain(|_, q| {
                    while q.front().is_some_and(|x| x.0 < cutoff) {
                        q.pop_front();
                    }
                    !q.is_empty()
                });
            }
            Store::Postgres(db) => {
                let (metrics, values): (Vec<&str>, Vec<f64>) = samples.iter().map(|(m, v)| (m.as_str(), *v)).unzip();
                let mut tx = db.begin().await?;
                sqlx::query(
                    "INSERT INTO kmat_metrics (cluster, metric, ts, value)
                     SELECT $1, s.metric, $2, s.value FROM UNNEST($3::text[], $4::float8[]) AS s(metric, value)",
                )
                .bind(cluster)
                .bind(ts)
                .bind(metrics)
                .bind(values)
                .execute(&mut *tx)
                .await?;
                sqlx::query("DELETE FROM kmat_metrics WHERE ts < $1").bind(cutoff).execute(&mut *tx).await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }

    /// The newest value of every metric of a cluster whose name starts with `prefix`, by the rest of the name.
    pub async fn newest(&self, cluster: &str, prefix: &str) -> Result<HashMap<String, f64>> {
        let rows: Vec<(String, f64)> = match self {
            Store::Memory(m) => {
                let m = m.lock().expect("store");
                m.iter().filter(|((c, name), _)| c == cluster && name.starts_with(prefix)).filter_map(|((_, name), q)| Some((name.clone(), q.back()?.1))).collect()
            }
            Store::Postgres(db) => {
                sqlx::query_as("SELECT DISTINCT ON (metric) metric, value FROM kmat_metrics WHERE cluster = $1 AND starts_with(metric, $2) ORDER BY metric, ts DESC")
                    .bind(cluster)
                    .bind(prefix)
                    .fetch_all(db)
                    .await?
            }
        };
        Ok(rows.into_iter().map(|(name, v)| (name[prefix.len()..].to_string(), v)).collect())
    }

    /// At most about 240 points covering the last `secs` seconds: averages, or for running totals the last of each stretch
    /// with the time it was measured.
    pub async fn series(&self, cluster: &str, metric: &str, secs: i64) -> Result<Vec<(i64, f64)>> {
        let secs = secs.clamp(60, self.retention_hours() * 3600);
        let from = now() - secs;
        let bucket = (secs / 240).max(10);
        let total = metric.contains(".count:");
        Ok(match self {
            Store::Memory(m) => {
                let m = m.lock().expect("store");
                let mut out: Vec<(i64, f64, u32)> = Vec::new();
                for &(ts, v) in m.get(&(cluster.into(), metric.into())).into_iter().flatten() {
                    if ts < from {
                        continue;
                    }
                    let b = ts / bucket * bucket;
                    match out.last_mut() {
                        Some(l) if total && l.0 / bucket * bucket == b => *l = (ts, l.1.max(v), 1),
                        Some(l) if l.0 == b => {
                            l.1 += v;
                            l.2 += 1;
                        }
                        _ => out.push((if total { ts } else { b }, v, 1)),
                    }
                }
                out.into_iter().map(|(t, s, n)| (t, s / n as f64)).collect()
            }
            Store::Postgres(db) => {
                sqlx::query_as(
                    "SELECT CASE WHEN $5 THEN MAX(ts) ELSE ts / $4 * $4 END, CASE WHEN $5 THEN MAX(value) ELSE AVG(value) END FROM kmat_metrics
                     WHERE cluster = $1 AND metric = $2 AND ts >= $3 GROUP BY ts / $4 ORDER BY 1",
                )
                .bind(cluster)
                .bind(metric)
                .bind(from)
                .bind(bucket)
                .bind(total)
                .fetch_all(db)
                .await?
            }
        })
    }

    /// Saved alert rules and events, oldest first. Empty in Realtime mode.
    pub async fn alerts(&self) -> Result<(Vec<AlertRule>, Vec<AlertEvent>)> {
        let Store::Postgres(db) = self else { return Ok(Default::default()) };
        let rules: Vec<Json<AlertRule>> =
            sqlx::query_scalar("SELECT body FROM kmat_alerts WHERE kind = 'rule' ORDER BY id").fetch_all(db).await?;
        let events: Vec<Json<AlertEvent>> =
            sqlx::query_scalar("SELECT body FROM kmat_alerts WHERE kind = 'event' ORDER BY id").fetch_all(db).await?;
        Ok((rules.into_iter().map(|r| r.0).collect(), events.into_iter().map(|e| e.0).collect()))
    }

    /// Replaces all saved rules.
    pub async fn save_rules(&self, rules: &[AlertRule]) -> Result<()> {
        let Store::Postgres(db) = self else { return Ok(()) };
        let mut tx = db.begin().await?;
        sqlx::query("DELETE FROM kmat_alerts WHERE kind = 'rule'").execute(&mut *tx).await?;
        for r in rules {
            sqlx::query("INSERT INTO kmat_alerts (kind, rule_id, cluster, name, ts, body) VALUES ('rule', $1, $2, $3, $4, $5)")
                .bind(&r.id)
                .bind(&r.cluster)
                .bind(&r.name)
                .bind(now())
                .bind(Json(r))
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Appends events and drops the oldest beyond `EVENTS_KEPT`.
    pub async fn add_events(&self, events: &[AlertEvent]) -> Result<()> {
        let Store::Postgres(db) = self else { return Ok(()) };
        if events.is_empty() {
            return Ok(());
        }
        let mut tx = db.begin().await?;
        for e in events {
            sqlx::query("INSERT INTO kmat_alerts (kind, rule_id, cluster, name, ts, body) VALUES ('event', $1, $2, $3, $4, $5)")
                .bind(&e.rule)
                .bind(&e.cluster)
                .bind(&e.name)
                .bind(e.ts)
                .bind(Json(e))
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(
            "DELETE FROM kmat_alerts WHERE kind = 'event' AND id <=
             (SELECT id FROM kmat_alerts WHERE kind = 'event' ORDER BY id DESC OFFSET $1 LIMIT 1)",
        )
        .bind(EVENTS_KEPT as i64)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// The saved dashboards as a JSON list, or `None` when nothing was ever saved.
    pub async fn dashboards(&self) -> Result<Option<Vec<Value>>> {
        let Store::Postgres(db) = self else { return Ok(None) };
        let rows: Vec<Value> = sqlx::query_scalar("SELECT body FROM kmat_dashboards ORDER BY position").fetch_all(db).await?;
        Ok((!rows.is_empty()).then_some(rows))
    }

    /// Replaces all saved dashboards.
    pub async fn save_dashboards(&self, boards: &[Value]) -> Result<()> {
        let Store::Postgres(db) = self else { return Ok(()) };
        let mut tx = db.begin().await?;
        sqlx::query("DELETE FROM kmat_dashboards").execute(&mut *tx).await?;
        for (position, b) in boards.iter().enumerate() {
            let text = |key: &str| b.get(key).and_then(Value::as_str);
            sqlx::query("INSERT INTO kmat_dashboards (id, cluster, name, position, body) VALUES ($1, $2, $3, $4, $5)")
                .bind(text("id").context("a dashboard has no id")?)
                .bind(text("cluster").unwrap_or_default())
                .bind(text("name").unwrap_or_default())
                .bind(position as i32)
                .bind(b)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
