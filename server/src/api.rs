use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode, Uri};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;

use crate::codec::{self, Schema};
use crate::jobs::{FileFormat, Job};
use crate::model::{AlertEvent, AlertRule, Bounds, Format, NewMessage, Outgoing, Published, ReadRequest, ReadResult, Start};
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
                "allowPublish": c.config.allow_publish,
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

/// The most messages the page shows and saves by itself. It keeps them all in memory. More than this goes into a zip file.
const READ_LIMIT: usize = 25_000;
const READ_BOUNDS: Bounds = Bounds { time: Duration::from_secs(30), bytes: 64 << 20 };
const EXPORT_LIMIT: usize = 500_000;
/// One upload with many messages.
const BULK_BYTES: usize = 128 << 20;
const BULK_MESSAGES: usize = 500_000;

fn bad<T>(m: impl Into<String>) -> Result<T, ApiError> {
    Err(ApiError(StatusCode::BAD_REQUEST, m.into()))
}

#[derive(Deserialize)]
struct ReadQuery {
    /// Without a topic, every topic the group reads.
    topic: Option<String>,
    group: Option<String>,
    /// latest | beginning | time | committed
    from: String,
    /// Milliseconds since 1970, for `time`.
    since: Option<i64>,
    limit: Option<usize>,
}

fn read_request(c: &ClusterState, q: ReadQuery, most: usize) -> Result<ReadRequest, ApiError> {
    let from = match (q.from.as_str(), q.since) {
        ("latest", _) => Start::Latest,
        ("beginning", _) => Start::Beginning,
        ("time", Some(ms)) => Start::Time(ms),
        ("time", None) => return bad("Choose a time to start from"),
        ("committed", _) if q.group.is_some() => Start::Committed,
        _ => return bad("Unknown place to start from"),
    };
    let topics = match (&q.topic, &q.group) {
        (Some(t), _) => vec![t.clone()],
        (None, Some(g)) => {
            let latest = c.latest.read().expect("latest");
            let group = latest.as_ref().and_then(|s| s.groups.iter().find(|x| x.name == *g));
            group.map(|g| g.topics.iter().map(|t| t.topic.clone()).collect()).unwrap_or_default()
        }
        (None, None) => return bad("Choose a topic or a consumer group"),
    };
    if topics.is_empty() {
        return bad("This consumer group has not read any topic yet");
    }
    let group = q.group.filter(|_| matches!(from, Start::Committed));
    Ok(ReadRequest { topics, group, from, limit: q.limit.unwrap_or(1000).clamp(1, most) })
}

async fn read(State(app): S, Path(id): Path<String>, Query(q): Query<ReadQuery>) -> Res<ReadResult> {
    let c = cluster(&app, &id)?;
    let req = read_request(&c, q, READ_LIMIT)?;
    let result = tokio::task::spawn_blocking(move || {
        let mut messages = Vec::new();
        let stopped = c.source.read(&req, &READ_BOUNDS, &mut |r| {
            messages.push(r);
            Ok(())
        })?;
        messages.sort_by(|a, b| (a.ts, &a.topic, a.partition, a.offset).cmp(&(b.ts, &b.topic, b.partition, b.offset)));
        anyhow::Ok(ReadResult { messages, stopped })
    });
    Ok(Json(result.await??))
}

/// Both of these change the cluster, so they share one switch.
fn may_write(c: &ClusterState, what: &str) -> Result<(), ApiError> {
    if c.config.allow_publish {
        return Ok(());
    }
    Err(ApiError(StatusCode::FORBIDDEN, format!("{what} is off for this cluster. Set allow_publish to true in config.yaml")))
}

fn may_publish(c: &ClusterState, topic: &str) -> Result<(), ApiError> {
    may_write(c, "Publishing")?;
    if topic.is_empty() {
        return bad("Choose a topic to publish to");
    }
    // By convention these belong to Kafka and tools beside it. A stray message in _schemas can stop the Schema Registry.
    if topic.starts_with('_') {
        return bad("Topics that start with an underscore belong to Kafka or its tools, so nothing can be published to them");
    }
    Ok(())
}

/// The schema to write with, for the format that needs one.
async fn schema(c: &ClusterState, format: Format, subject: Option<String>) -> Result<Option<Arc<Schema>>, ApiError> {
    if format != Format::Schema {
        return Ok(None);
    }
    let Some(registry) = c.registry.clone() else { return bad("This cluster has no Schema Registry in config.yaml") };
    let Some(subject) = subject.filter(|s| !s.is_empty()) else { return bad("Choose a schema") };
    Ok(Some(tokio::task::spawn_blocking(move || registry.latest(&subject)).await??))
}

fn encode(text: Bytes, format: Format, schema: Option<&Schema>) -> anyhow::Result<Bytes> {
    match (format, schema) {
        (Format::Schema, Some(s)) => Ok(s.encode(&text)?.into()),
        (Format::Json, _) => codec::check_json(&text).map(|()| text),
        _ => Ok(text),
    }
}

async fn publish(State(app): S, Path(id): Path<String>, Json(msg): Json<NewMessage>) -> Res<Published> {
    let c = cluster(&app, &id)?;
    may_publish(&c, &msg.topic)?;
    if msg.headers.iter().any(|(name, _)| name.trim().is_empty()) {
        return bad("Give every header a name");
    }
    let schema = schema(&c, msg.format, msg.subject).await?;
    let value = match encode(msg.value.into(), msg.format, schema.as_deref()) {
        Ok(v) => v,
        Err(e) => return bad(format!("Nothing was published. The message cannot be sent: {e:#}")),
    };
    let out = Outgoing { key: msg.key.map(Into::into), value, headers: msg.headers };
    let topic = msg.topic.clone();
    let done = tokio::task::spawn_blocking(move || c.source.publish(&msg.topic, msg.partition, &out)).await??;
    println!("Published to {topic} on {id}, partition {}, offset {}", done.partition, done.offset);
    Ok(Json(done))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BulkQuery {
    topic: String,
    partition: Option<i32>,
    #[serde(default)]
    format: Format,
    subject: Option<String>,
    /// Field of each JSON message to use as its key.
    key_field: Option<String>,
}

/// Every line of `body` as a message. If any line is wrong, says which, and nothing is sent.
fn split(body: &Bytes, format: Format, schema: Option<&Schema>, key_field: Option<&str>) -> Result<Vec<Outgoing>, String> {
    const SHOWN: usize = 5;
    let start = if body.starts_with(b"\xef\xbb\xbf") { 3 } else { 0 };
    let (mut out, mut wrong, mut problems, mut from) = (Vec::new(), 0, Vec::new(), start);
    for (i, line) in body[start..].split(|b| *b == b'\n').enumerate() {
        let range = from..from + line.strip_suffix(b"\r").unwrap_or(line).len();
        from += line.len() + 1;
        if line.trim_ascii().is_empty() {
            continue;
        }
        if out.len() == BULK_MESSAGES {
            return Err(format!("Send at most {BULK_MESSAGES} messages at a time"));
        }
        let text = body.slice(range);
        let made = encode(text.clone(), format, schema).and_then(|value| Ok(Outgoing { key: key_of(&text, key_field)?, value, headers: Vec::new() }));
        match made {
            Ok(m) => out.push(m),
            Err(e) => {
                wrong += 1;
                if problems.len() < SHOWN {
                    problems.push(format!("Line {}: {e:#}.", i + 1));
                }
            }
        }
    }
    match (wrong, out.is_empty()) {
        (0, false) => Ok(out),
        (0, true) => Err("There are no messages to publish".into()),
        _ => Err(format!("Nothing was published, because {wrong} of {} lines cannot be sent. {}", wrong + out.len(), problems.join(" "))),
    }
}

fn key_of(text: &Bytes, field: Option<&str>) -> anyhow::Result<Option<Bytes>> {
    let Some(field) = field else { return Ok(None) };
    let value: Value = serde_json::from_slice(text)?;
    match &value[field] {
        Value::String(s) => Ok(Some(s.clone().into())),
        v @ (Value::Number(_) | Value::Bool(_)) => Ok(Some(v.to_string().into())),
        _ => anyhow::bail!("has no field {field} to use as the key"),
    }
}

fn started(job: Option<Arc<Job>>, what: &str) -> Res<Value> {
    match job {
        Some(j) => Ok(Json(j.view())),
        None => Err(ApiError(StatusCode::CONFLICT, format!("Another {what} is running. Try again when it has finished"))),
    }
}

/// Pages of other sites can send plain text here without asking, but not this type. The other routes need JSON, which
/// protects them the same way.
const BULK_TYPE: &str = "application/octet-stream";

async fn publish_bulk(State(app): S, Path(id): Path<String>, Query(q): Query<BulkQuery>, headers: HeaderMap, body: Bytes) -> Res<Value> {
    if headers.get(header::CONTENT_TYPE).is_none_or(|t| t != BULK_TYPE) {
        return Err(ApiError(StatusCode::UNSUPPORTED_MEDIA_TYPE, format!("Send the messages with the content type {BULK_TYPE}")));
    }
    let c = cluster(&app, &id)?;
    may_publish(&c, &q.topic)?;
    let schema = schema(&c, q.format, q.subject).await?;
    let key_field = q.key_field.filter(|k| !k.is_empty());
    let messages = tokio::task::spawn_blocking(move || split(&body, q.format, schema.as_deref(), key_field.as_deref())).await?;
    let messages = match messages {
        Ok(m) => m,
        Err(why) => return bad(why),
    };
    started(app.jobs.publish(c, q.topic, q.partition, messages)?, "bulk publish")
}

#[derive(Deserialize)]
struct Export {
    #[serde(flatten)]
    read: ReadQuery,
    format: FileFormat,
    /// Move the group past these messages once the page has the file.
    #[serde(default)]
    advance: bool,
}

async fn export(State(app): S, Path(id): Path<String>, Json(e): Json<Export>) -> Res<Value> {
    let c = cluster(&app, &id)?;
    let name = [e.read.group.as_deref(), e.read.topic.as_deref()].into_iter().flatten().collect::<Vec<_>>().join("-");
    let req = read_request(&c, e.read, EXPORT_LIMIT)?;
    if e.advance {
        may_write(&c, "Marking messages as read")?;
        if req.group.is_none() {
            return bad("Only messages that a consumer group has not read yet can be marked as read");
        }
    }
    started(app.jobs.export(c, req, name, e.format, e.advance)?, "export")
}

fn job(app: &App, id: &str) -> Result<Arc<Job>, ApiError> {
    app.jobs.get(id).ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "This job is no longer known. The server may have restarted".into()))
}

async fn job_view(State(app): S, Path(id): Path<String>) -> Res<Value> {
    Ok(Json(job(&app, &id)?.view()))
}

/// The page has the whole file, so it is deleted here, and the group moves if that was asked for.
async fn job_saved(State(app): S, Path(id): Path<String>) -> Res<Value> {
    let job = job(&app, &id)?;
    let done = job.clone();
    tokio::task::spawn_blocking(move || done.saved()).await?;
    Ok(Json(job.view()))
}

async fn job_file(State(app): S, Path(id): Path<String>) -> Result<Response, ApiError> {
    let job = job(&app, &id)?;
    let gone = || ApiError(StatusCode::GONE, "This file is not on the server. It is deleted after the download, or when it is old".into());
    let path = job.file().ok_or_else(gone)?;
    let file = tokio::fs::File::open(&path).await.map_err(|_| gone())?;
    let size = file.metadata().await?.len();
    let name = format!("{}.zip", job.view()["name"].as_str().unwrap_or("messages").replace(|c: char| !c.is_ascii_alphanumeric() && !"._-".contains(c), "_"));
    let body = futures_util::stream::unfold(file, |mut file| async move {
        let mut chunk = vec![0; 64 << 10];
        match file.read(&mut chunk).await {
            Ok(0) => None,
            Ok(n) => {
                chunk.truncate(n);
                Some((Ok(Bytes::from(chunk)), file))
            }
            Err(e) => Some((Err(e), file)),
        }
    });
    let headers = [
        (header::CONTENT_TYPE, "application/zip".to_string()),
        (header::CONTENT_LENGTH, size.to_string()),
        (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}\"")),
        (header::CACHE_CONTROL, "no-store".to_string()),
    ];
    Ok((headers, Body::from_stream(body)).into_response())
}

#[derive(Deserialize)]
struct NextOffset {
    topic: String,
    partition: i32,
    offset: i64,
}

/// Marks messages as read for a group, after the page has them.
async fn advance(State(app): S, Path((id, group)): Path<(String, String)>, Json(next): Json<Vec<NextOffset>>) -> Result<StatusCode, ApiError> {
    let c = cluster(&app, &id)?;
    may_write(&c, "Marking messages as read")?;
    let next: Vec<_> = next.into_iter().map(|n| (n.topic, n.partition, n.offset)).collect();
    tokio::task::spawn_blocking(move || c.source.commit(&group, &next)).await??;
    Ok(StatusCode::NO_CONTENT)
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
        .route("/api/clusters/{id}/read", get(read))
        .route("/api/clusters/{id}/publish", post(publish))
        .route("/api/clusters/{id}/publish/bulk", post(publish_bulk).layer(DefaultBodyLimit::max(BULK_BYTES)))
        .route("/api/clusters/{id}/export", post(export))
        .route("/api/clusters/{id}/groups/{group}/advance", post(advance))
        .route("/api/jobs/{id}", get(job_view))
        .route("/api/jobs/{id}/file", get(job_file))
        .route("/api/jobs/{id}/saved", post(job_saved))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(body: &str, format: Format, key: Option<&str>) -> Result<Vec<Outgoing>, String> {
        split(&body.to_string().into(), format, None, key)
    }

    #[test]
    fn every_line_becomes_one_message() {
        let out = lines("\u{feff}one\r\n\n  \ntwo, 2\n three", Format::Text, None).unwrap();
        let values: Vec<_> = out.iter().map(|m| std::str::from_utf8(&m.value).unwrap()).collect();
        assert_eq!(values, ["one", "two, 2", " three"]);
        assert!(lines("\n \n", Format::Text, None).is_err());
    }

    #[test]
    fn one_wrong_line_stops_them_all() {
        let why = lines("{\"id\": 1}\n\n{oops}\n[2]", Format::Json, None).err().unwrap();
        assert!(why.starts_with("Nothing was published, because 1 of 3 lines cannot be sent. Line 3: not valid JSON"), "{why}");
    }

    #[test]
    fn the_key_comes_from_a_field() {
        let out = lines("{\"id\": 7, \"n\": \"a\"}", Format::Json, Some("id")).unwrap();
        assert_eq!(out[0].key.as_deref(), Some(&b"7"[..]));
        assert!(lines("{\"n\": \"a\"}", Format::Json, Some("id")).is_err());
    }
}
