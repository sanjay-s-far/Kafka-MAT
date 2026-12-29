use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode, Uri};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::model::{AlertEvent, AlertRule};
use crate::notify::Delivery;
use crate::source::gcp::is_google_api;
use crate::{auth, now, App, ClusterState, REFRESH_SECS};

#[derive(rust_embed::RustEmbed)]
#[folder = "../ui/dist"]
struct Ui;

pub struct ApiError(StatusCode, String);

impl<E: Into<anyhow::Error>> From<E> for ApiError {
    fn from(e: E) -> Self {
        ApiError(StatusCode::BAD_GATEWAY, format!("{:#}", e.into()))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

type Res<T> = Result<Json<T>, ApiError>;
type S = State<Arc<App>>;

fn cluster(app: &App, id: &str) -> Result<Arc<ClusterState>, ApiError> {
    app.clusters
        .iter()
        .find(|c| c.config.id == id)
        .cloned()
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, format!("unknown cluster {id}")))
}

async fn meta(State(app): S) -> Res<Value> {
    let clusters: Vec<_> = app
        .clusters
        .iter()
        .map(|c| {
            json!({
                "id": c.config.id,
                "name": c.config.name,
                "environment": c.config.environment,
                "kind": c.config.kind,
                "bootstrap": c.config.bootstrap,
                "schemaRegistry": c.config.schema_registry.is_some() || c.config.kind == "demo",
                "error": *c.error.read().expect("error"),
            })
        })
        .collect();
    Ok(Json(json!({
        "mode": if app.alerts_enabled() { "flexi" } else { "realtime" },
        "retentionHours": app.store.retention_hours(),
        "refreshSecs": REFRESH_SECS,
        "version": env!("CARGO_PKG_VERSION"),
        "clusters": clusters,
    })))
}

async fn snapshot(State(app): S, Path(id): Path<String>) -> Result<Response, ApiError> {
    let c = cluster(&app, &id)?;
    let snap = c.latest.read().expect("latest").clone();
    Ok(match snap {
        Some(s) => Json(s).into_response(),
        None => {
            let why = c.error.read().expect("error").clone();
            ApiError(StatusCode::SERVICE_UNAVAILABLE, why.unwrap_or_else(|| "Collecting the first snapshot".into()))
                .into_response()
        }
    })
}

#[derive(Deserialize)]
struct SeriesQuery {
    metric: String,
    secs: Option<i64>,
}

async fn series(State(app): S, Path(id): Path<String>, Query(q): Query<SeriesQuery>) -> Res<Vec<(i64, f64)>> {
    cluster(&app, &id)?;
    Ok(Json(app.store.series(&id, &q.metric, q.secs.unwrap_or(3600)).await?))
}

#[derive(Deserialize)]
struct Limit {
    limit: Option<usize>,
}

async fn messages(State(app): S, Path((id, topic)): Path<(String, String)>, Query(q): Query<Limit>) -> Result<Response, ApiError> {
    let c = cluster(&app, &id)?;
    let limit = q.limit.unwrap_or(30).clamp(1, 200);
    let list = tokio::task::spawn_blocking(move || c.source.messages(&topic, limit)).await??;
    Ok(Json(list).into_response())
}

async fn registry(c: &Arc<ClusterState>, url: &str, path: &[&str]) -> Result<Value, ApiError> {
    let mut full = reqwest::Url::parse(url)?;
    full.path_segments_mut()
        .map_err(|_| ApiError(StatusCode::BAD_GATEWAY, "invalid schema registry URL".into()))?
        .pop_if_empty()
        .extend(path);
    let mut request = reqwest::Client::new().get(full.clone());
    if let Some(google) = c.google.clone().filter(|_| is_google_api(&full)) {
        request = request.bearer_auth(tokio::task::spawn_blocking(move || google.token()).await??.access);
    }
    Ok(request.send().await?.error_for_status()?.json().await?)
}

async fn subjects(State(app): S, Path(id): Path<String>) -> Res<Value> {
    let c = cluster(&app, &id)?;
    Ok(Json(match &c.config.schema_registry {
        Some(url) => registry(&c, url, &["subjects"]).await?,
        None if c.config.kind == "demo" => json!(["orders.created-value", "payments.captured-value"]),
        None => json!([]),
    }))
}

async fn versions(State(app): S, Path((id, subject)): Path<(String, String)>) -> Res<Vec<Value>> {
    let c = cluster(&app, &id)?;
    let Some(url) = &c.config.schema_registry else {
        if c.config.kind != "demo" {
            return Err(ApiError(StatusCode::NOT_FOUND, "no schema registry configured".into()));
        }
        return Ok(Json(demo_schema(&subject)));
    };
    let numbers = registry(&c, url, &["subjects", &subject, "versions"]).await?;
    let mut out = Vec::new();
    for v in numbers.as_array().into_iter().flatten() {
        out.push(registry(&c, url, &["subjects", &subject, "versions", &v.to_string()]).await?);
    }
    Ok(Json(out))
}

fn demo_schema(subject: &str) -> Vec<Value> {
    let field = |name: &str, ty: &str| json!({ "name": name, "type": ty });
    let mut fields = vec![field("id", "long"), field("amount", "double")];
    let make = |version: u32, fields: &[Value]| {
        json!({
            "subject": subject,
            "version": version,
            "id": 100 + version,
            "schemaType": "AVRO",
            "schema": json!({ "type": "record", "name": "Event", "fields": fields }).to_string(),
        })
    };
    let first = make(1, &fields);
    fields.push(json!({ "name": "currency", "type": "string", "default": "INR" }));
    vec![first, make(2, &fields)]
}

async fn rules(State(app): S) -> Res<Value> {
    let state = app.alerts.state.lock().expect("state").clone();
    let rules: Vec<_> = app
        .alerts
        .rules
        .lock()
        .expect("rules")
        .iter()
        .map(|r| json!({ "rule": r, "state": state.get(&r.id).cloned().unwrap_or_default() }))
        .collect();
    let events: Vec<_> = app.alerts.events.lock().expect("events").iter().rev().take(50).cloned().collect();
    Ok(Json(json!({ "rules": rules, "events": events })))
}

fn need_flexi(app: &App) -> Result<(), ApiError> {
    if app.alerts_enabled() {
        Ok(())
    } else {
        Err(ApiError(StatusCode::CONFLICT, "This needs Flexi mode. Set server.mode to flexi in config.yaml and restart.".into()))
    }
}

fn check(app: &App, rule: &AlertRule) -> Result<(), ApiError> {
    cluster(app, &rule.cluster)?;
    let bad = |m: &str| Err(ApiError(StatusCode::BAD_REQUEST, m.into()));
    if rule.name.trim().is_empty() {
        return bad("Give the alert a name");
    }
    if crate::notify::metric_label(&rule.metric) == "Metric" {
        return bad("Unknown metric");
    }
    let cluster_wide = ["under_replicated", "offline_partitions"].contains(&rule.metric.as_str());
    if !cluster_wide && rule.target.is_empty() {
        return bad("Choose a topic or group to watch");
    }
    if rule.op != ">" && rule.op != "<" {
        return bad("Condition must be above or below");
    }
    if !["info", "warning", "critical"].contains(&rule.severity.as_str()) {
        return bad("Unknown severity");
    }
    if let Some(s) = &rule.schedule {
        let time = |t: &str| {
            t.len() == 5 && t.split_once(':').is_some_and(|(h, m)| h.parse::<u8>().is_ok_and(|h| h < 24) && m.parse::<u8>().is_ok_and(|m| m < 60))
        };
        if !time(&s.from) || !time(&s.to) {
            return bad("Set both hours of the schedule");
        }
        if !s.days.contains(&true) {
            return bad("Pick at least one day");
        }
        if s.tz.parse::<chrono_tz::Tz>().is_err() {
            return bad("Unknown time zone");
        }
    }
    if rule.email_to.iter().any(|a| a.parse::<lettre::Address>().is_err()) {
        return bad("One of the email addresses is not valid");
    }
    if rule.webex && (rule.webex_room_id.trim().is_empty() || rule.webex_room_id.trim().contains(char::is_whitespace)) {
        return bad("Enter the Webex Room ID, or turn Webex off");
    }
    Ok(())
}

async fn add_rule(State(app): S, Json(mut rule): Json<AlertRule>) -> Res<AlertRule> {
    need_flexi(&app)?;
    check(&app, &rule)?;
    {
        let mut rules = app.alerts.rules.lock().expect("rules");
        rule.id = format!("r{}-{}", now(), rules.len());
        rules.push(rule.clone());
    }
    app.alerts.save_rules(&app.store).await?;
    Ok(Json(rule))
}

async fn update_rule(State(app): S, Path(id): Path<String>, Json(mut rule): Json<AlertRule>) -> Res<AlertRule> {
    need_flexi(&app)?;
    check(&app, &rule)?;
    rule.id = id;
    {
        let mut rules = app.alerts.rules.lock().expect("rules");
        let Some(slot) = rules.iter_mut().find(|r| r.id == rule.id) else {
            return Err(ApiError(StatusCode::NOT_FOUND, "This alert no longer exists".into()));
        };
        *slot = rule.clone();
    }
    // A changed rule starts again from quiet.
    app.alerts.state.lock().expect("state").remove(&rule.id);
    app.alerts.save_rules(&app.store).await?;
    Ok(Json(rule))
}

/// Sends the rule's message once, with its threshold as the sample value.
async fn test_rule(State(app): S, Json(rule): Json<AlertRule>) -> Res<Vec<Delivery>> {
    need_flexi(&app)?;
    check(&app, &rule)?;
    if rule.email_to.is_empty() && !rule.webex {
        return Err(ApiError(StatusCode::BAD_REQUEST, "Turn on email or Webex first".into()));
    }
    let event = AlertEvent {
        ts: now(),
        rule: "test".into(),
        name: rule.name.clone(),
        cluster: rule.cluster.clone(),
        state: "a test".into(),
        value: rule.threshold,
        to: rule.channels(),
    };
    Ok(Json(app.notifier.send(&rule, &event).await))
}

async fn settings(State(app): S) -> Json<Value> {
    Json(app.settings.clone())
}

async fn delete_rule(State(app): S, Path(id): Path<String>) -> Result<StatusCode, ApiError> {
    need_flexi(&app)?;
    app.alerts.rules.lock().expect("rules").retain(|r| r.id != id);
    app.alerts.state.lock().expect("state").remove(&id);
    app.alerts.save_rules(&app.store).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_dashboards(State(app): S) -> Res<Option<Vec<Value>>> {
    Ok(Json(app.store.dashboards().await?))
}

async fn put_dashboards(State(app): S, Json(boards): Json<Vec<Value>>) -> Result<StatusCode, ApiError> {
    need_flexi(&app)?;
    app.store.save_dashboards(&boards).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn ui(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    let (file, name) = match Ui::get(path) {
        Some(f) => (Some(f), path),
        None => (Ui::get("index.html"), "index.html"),
    };
    match file {
        Some(f) => {
            let mime = mime_guess::from_path(name).first_or_octet_stream();
            // Asset names carry a content hash; index.html does not, so it must be revalidated.
            let cache = if name.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" };
            ([(header::CONTENT_TYPE, mime.as_ref()), (header::CACHE_CONTROL, cache)], f.data).into_response()
        }
        None => (StatusCode::NOT_FOUND, "UI is not built. Run: npm run build (in ui/)").into_response(),
    }
}

pub fn router(app: Arc<App>) -> Router {
    let protected = Router::new()
        .route("/api/meta", get(meta))
        .route("/api/clusters/{id}/snapshot", get(snapshot))
        .route("/api/clusters/{id}/series", get(series))
        .route("/api/clusters/{id}/topics/{topic}/messages", get(messages))
        .route("/api/clusters/{id}/schemas", get(subjects))
        .route("/api/clusters/{id}/schemas/{subject}", get(versions))
        .route("/api/alerts", get(rules).post(add_rule))
        .route("/api/alerts/test", post(test_rule))
        .route("/api/alerts/{id}", put(update_rule).delete(delete_rule))
        .route("/api/settings", get(settings))
        .route("/api/dashboards", get(get_dashboards).put(put_dashboards))
        .route_layer(middleware::from_fn_with_state(app.clone(), auth::require));
    // The UI files hold no data, and the sign-in page is part of them.
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/api/session", get(auth::session))
        .route("/api/login", post(auth::sign_in))
        .route("/api/logout", post(auth::sign_out))
        .merge(protected)
        .fallback(ui)
        .layer(middleware::from_fn(auth::same_origin))
        .with_state(app)
}
