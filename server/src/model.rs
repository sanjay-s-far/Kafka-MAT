use base64::{engine::general_purpose::STANDARD, Engine};
use axum::body::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Default)]
pub struct Snapshot {
    pub ts: i64,
    /// Kafka release, such as "4.3", when the cluster reports it.
    pub version: Option<String>,
    /// Broker id of the controller, when the cluster reports it.
    pub controller: Option<i32>,
    pub brokers: Vec<Broker>,
    pub topics: Vec<Topic>,
    pub groups: Vec<Group>,
}

#[derive(Clone, Serialize)]
pub struct Broker {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Topic {
    pub name: String,
    pub internal: bool,
    pub partitions: Vec<Partition>,
    /// Messages per second since the previous collection.
    pub rate_in: f64,
    // The Kafka protocol does not report these. They need broker metrics (JMX or Cloud Monitoring).
    pub bytes_in: Option<f64>,
    pub bytes_out: Option<f64>,
    pub log_size: Option<f64>,
    pub produce_rate: Option<f64>,
    pub fetch_rate: Option<f64>,
}

#[derive(Clone, Serialize)]
pub struct Partition {
    pub id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub start: i64,
    pub end: i64,
}

#[derive(Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub name: String,
    pub state: String,
    pub members: usize,
    pub lag: i64,
    pub rate_out: f64,
    pub topics: Vec<GroupTopic>,
    /// Running total of messages read. Filled in by the collector.
    pub read_total: i64,
    pub consumers: Vec<Consumer>,
    /// `None` until the collector has observed it.
    pub rebalances: Option<u32>,
    pub rebalance_ms: Option<i64>,
    pub last_commit: Option<i64>,
    pub commit_rate: Option<f64>,
    #[serde(skip)]
    pub rebalancing_since: Option<i64>,
}

#[derive(Clone, Serialize)]
pub struct Consumer {
    pub id: String,
    pub host: String,
    pub partitions: Vec<Assigned>,
}

#[derive(Clone, Serialize)]
pub struct Assigned {
    pub topic: String,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Serialize)]
pub struct GroupTopic {
    pub topic: String,
    pub partitions: Vec<GroupPartition>,
}

#[derive(Clone, Serialize)]
pub struct GroupPartition {
    pub id: i32,
    pub committed: i64,
    pub end: i64,
    pub lag: i64,
}

#[derive(Serialize)]
pub struct Message {
    pub partition: i32,
    pub offset: i64,
    pub ts: Option<i64>,
    pub key: Option<String>,
    pub value: Option<String>,
}

/// Bytes from Kafka. Anything that is not UTF-8 is kept whole as base64, so a file made from it loses nothing.
#[derive(Clone, Serialize)]
pub struct Content {
    pub text: String,
    pub base64: bool,
    /// Set when the bytes were decoded with a schema. `text` is then JSON.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<SchemaUsed>,
}

#[derive(Clone, Copy, Serialize)]
pub struct SchemaUsed {
    pub kind: &'static str,
    pub id: u32,
}

impl From<&[u8]> for Content {
    fn from(bytes: &[u8]) -> Self {
        match std::str::from_utf8(bytes) {
            Ok(text) => Self { text: text.into(), base64: false, schema: None },
            Err(_) => Self { text: STANDARD.encode(bytes), base64: true, schema: None },
        }
    }
}

/// A whole message, as the Consumer page saves it. `Message` is the shortened form for display.
#[derive(Clone, Serialize)]
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub ts: Option<i64>,
    pub key: Option<Content>,
    pub value: Option<Content>,
    pub headers: Vec<(String, Option<Content>)>,
}

#[derive(Clone, Copy)]
pub enum Start {
    Latest,
    Beginning,
    /// Milliseconds since 1970.
    Time(i64),
    /// Where the group stopped reading.
    Committed,
}

pub struct ReadRequest {
    pub topics: Vec<String>,
    /// Needed only for `Start::Committed`.
    pub group: Option<String>,
    pub from: Start,
    pub limit: usize,
}

#[derive(Serialize)]
pub struct ReadResult {
    pub messages: Vec<Record>,
    /// Why reading ended before the newest message: limit | size | time.
    pub stopped: Option<&'static str>,
}

/// How the text of a message becomes bytes.
#[derive(Clone, Copy, Default, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    /// Sent as typed.
    #[default]
    Text,
    /// Sent as typed, once it is known to be JSON.
    Json,
    /// Written with the newest schema of a subject: Avro, Protobuf or JSON Schema.
    Schema,
}

/// One message, as the Publisher page sends it.
#[derive(Deserialize)]
pub struct NewMessage {
    pub topic: String,
    /// `None` lets Kafka's usual rule decide: by key, or any partition without one.
    pub partition: Option<i32>,
    pub key: Option<String>,
    pub value: String,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub format: Format,
    /// Schema Registry subject, for the format `schema`.
    pub subject: Option<String>,
}

/// A message ready to be sent.
#[derive(Clone, Default)]
pub struct Outgoing {
    pub key: Option<Bytes>,
    pub value: Bytes,
    pub headers: Vec<(String, String)>,
}

/// Where reading stops at the latest, whatever the request asks for.
pub struct Bounds {
    pub time: std::time::Duration,
    pub bytes: usize,
}

#[derive(Serialize)]
pub struct Published {
    pub partition: i32,
    pub offset: i64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertRule {
    #[serde(default)]
    pub id: String,
    pub cluster: String,
    pub name: String,
    #[serde(default = "yes")]
    pub enabled: bool,
    /// info | warning | critical
    #[serde(default = "warning")]
    pub severity: String,
    /// See `notify::metric_label` for the list.
    pub metric: String,
    /// Group or topic name. Empty for cluster-wide metrics.
    #[serde(default)]
    pub target: String,
    /// ">" or "<"
    pub op: String,
    pub threshold: f64,
    /// How long the condition must hold before the alert fires.
    pub for_secs: i64,
    /// Send again every this many minutes while firing. 0 sends once.
    #[serde(default)]
    pub repeat_minutes: i64,
    #[serde(default = "yes")]
    pub notify_resolved: bool,
    #[serde(default)]
    pub email_to: Vec<String>,
    #[serde(default)]
    pub webex: bool,
    #[serde(default)]
    pub webex_room_id: String,
    /// Empty means the default template.
    #[serde(default)]
    pub subject: String,
    #[serde(default)]
    pub body: String,
    /// `None` checks all the time.
    #[serde(default)]
    pub schedule: Option<Schedule>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Schedule {
    /// Monday first.
    pub days: [bool; 7],
    /// "HH:MM". When `from` is later than `to`, the window runs past midnight.
    pub from: String,
    pub to: String,
    /// IANA name, for example "Asia/Kolkata".
    pub tz: String,
}

fn yes() -> bool {
    true
}

fn warning() -> String {
    "warning".into()
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AlertEvent {
    pub ts: i64,
    pub rule: String,
    pub name: String,
    pub cluster: String,
    /// "firing" or "resolved"
    pub state: String,
    pub value: f64,
    /// Channels the rule had when this happened.
    #[serde(default)]
    pub to: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_content_is_kept_whole() {
        let text = Content::from("héllo".as_bytes());
        assert_eq!((text.text.as_str(), text.base64), ("héllo", false));
        let binary = Content::from(&[0xff, 0x00, 0x01][..]);
        assert_eq!((binary.text.as_str(), binary.base64), ("/wAB", true));
    }
}
