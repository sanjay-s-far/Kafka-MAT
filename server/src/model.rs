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

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub name: String,
    pub state: String,
    pub members: usize,
    pub lag: i64,
    pub rate_out: f64,
    pub topics: Vec<GroupTopic>,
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
