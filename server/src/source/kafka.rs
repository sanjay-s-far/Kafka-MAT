//! Any cluster that speaks the Kafka protocol, through librdkafka.

use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rdkafka::client::{ClientContext, OAuthToken};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::{Message as _, Offset, TopicPartitionList};

use super::{gcp, version, Source};
use crate::config::ClusterConfig;
use crate::model::{Assigned, Broker, Consumer as ConsumerMember, Group, GroupPartition, GroupTopic, Message, Partition, Snapshot, Topic};
use crate::now;

const TIMEOUT: Duration = Duration::from_secs(8);

/// Carries the Google sign-in to the token callback.
#[derive(Clone)]
struct Ctx(Option<Arc<gcp::Google>>);

/// Decodes the standard consumer protocol's assignment: version, then topics with partition numbers.
fn assignment(mut b: &[u8]) -> Option<Vec<Assigned>> {
    fn take<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        let (head, tail) = b.split_at_checked(n)?;
        *b = tail;
        Some(head)
    }
    let short = |b: &mut &[u8]| Some(i16::from_be_bytes(take(b, 2)?.try_into().ok()?));
    let int = |b: &mut &[u8]| Some(i32::from_be_bytes(take(b, 4)?.try_into().ok()?));
    short(&mut b)?;
    let mut out = Vec::new();
    for _ in 0..int(&mut b)? {
        let len = usize::try_from(short(&mut b)?).ok()?;
        let topic = String::from_utf8(take(&mut b, len)?.to_vec()).ok()?;
        let mut partitions = Vec::new();
        for _ in 0..int(&mut b)? {
            partitions.push(int(&mut b)?);
        }
        out.push(Assigned { topic, partitions });
    }
    Some(out)
}

impl ClientContext for Ctx {
    // Only used when sasl.mechanisms=OAUTHBEARER, which we set up for Google Managed Kafka.
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn generate_oauth_token(&self, _cfg: Option<&str>) -> Result<OAuthToken, Box<dyn Error>> {
        Ok(self.0.as_ref().ok_or("OAUTHBEARER is supported only for clusters of type gcp")?.kafka_token()?)
    }
}
impl ConsumerContext for Ctx {}

type Client = BaseConsumer<Ctx>;

pub struct KafkaSource {
    base: ClientConfig,
    ctx: Ctx,
    meta: Client,
    /// Bootstrap list, set only for plaintext clusters, where the version can be asked for.
    plaintext: Option<String>,
    /// One handle per consumer group, used only to read its committed offsets.
    /// These never subscribe, so they do not join the group or trigger a rebalance.
    groups: Mutex<HashMap<String, Client>>,
}

fn client(base: &ClientConfig, ctx: &Ctx, group: &str) -> Result<Client> {
    let c: Client = base
        .clone()
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create_with_context(ctx.clone())
        .context("cannot create Kafka client")?;
    // Serves the token refresh callback before the first request.
    let until = Instant::now() + Duration::from_millis(300);
    while Instant::now() < until {
        let _ = c.poll(Duration::from_millis(50));
    }
    Ok(c)
}

impl KafkaSource {
    pub fn new(cfg: &ClusterConfig, google: Option<Arc<gcp::Google>>) -> Result<Self> {
        let mut base = ClientConfig::new();
        base.set("bootstrap.servers", &cfg.bootstrap).set("client.id", "kafka-mat");
        if cfg.kind == "gcp" {
            base.set("security.protocol", "SASL_SSL").set("sasl.mechanisms", "OAUTHBEARER");
        }
        for (k, v) in &cfg.properties {
            base.set(k, v);
        }
        let ctx = Ctx(google);
        let meta = client(&base, &ctx, "kafka-mat")?;
        let plaintext = base.get("security.protocol").is_none_or(|p| p.eq_ignore_ascii_case("plaintext")).then(|| cfg.bootstrap.clone());
        Ok(Self { base, ctx, meta, plaintext, groups: Mutex::new(HashMap::new()) })
    }
}

impl Source for KafkaSource {
    fn snapshot(&self) -> Result<Snapshot> {
        // Asked for here too, because librdkafka reports a failed sign-in only as a lost connection.
        if let Some(google) = self.ctx.0.as_ref().filter(|_| self.base.get("sasl.mechanisms") == Some("OAUTHBEARER")) {
            google.token()?;
        }
        let _ = self.meta.poll(Duration::ZERO);
        let md = self.meta.fetch_metadata(None, TIMEOUT).context("cannot reach the cluster")?;
        let brokers = md
            .brokers()
            .iter()
            .map(|b| Broker { id: b.id(), host: b.host().into(), port: b.port() })
            .collect();

        // SAFETY: the pointer belongs to `self.meta`, which outlives the call.
        let id = unsafe { rdkafka::bindings::rd_kafka_controllerid(self.meta.client().native_ptr(), 1000) };
        let controller = (id >= 0).then_some(id);

        // Sequential watermark calls: fine for hundreds of partitions, too slow for many thousands.
        let mut topics = Vec::new();
        let mut ends: HashMap<(String, i32), i64> = HashMap::new();
        for t in md.topics() {
            let mut partitions = Vec::new();
            for p in t.partitions() {
                let (start, end) = self.meta.fetch_watermarks(t.name(), p.id(), TIMEOUT).unwrap_or((-1, -1));
                ends.insert((t.name().into(), p.id()), end);
                partitions.push(Partition {
                    id: p.id(),
                    leader: p.leader(),
                    replicas: p.replicas().to_vec(),
                    isr: p.isr().to_vec(),
                    start,
                    end,
                });
            }
            partitions.sort_by_key(|p| p.id);
            topics.push(Topic {
                name: t.name().into(),
                internal: t.name().starts_with("__"),
                partitions,
                rate_in: 0.0,
                bytes_in: None,
                bytes_out: None,
                log_size: None,
                produce_rate: None,
                fetch_rate: None,
            });
        }
        topics.sort_by(|a, b| a.name.cmp(&b.name));

        let mut all = TopicPartitionList::new();
        for (t, p) in ends.keys() {
            all.add_partition(t, *p);
        }
        let list = self.meta.fetch_group_list(None, TIMEOUT).context("cannot list consumer groups")?;
        let mut cache = self.groups.lock().expect("group cache");
        let mut groups = Vec::new();
        for g in list.groups() {
            if g.name() == "kafka-mat" || g.name() == "kafka-mat-browser" {
                continue;
            }
            if !cache.contains_key(g.name()) {
                cache.insert(g.name().into(), client(&self.base, &self.ctx, g.name())?);
            }
            let committed = cache[g.name()]
                .committed_offsets(all.clone(), TIMEOUT)
                .with_context(|| format!("cannot read offsets of group {}", g.name()))?;
            let mut by_topic: HashMap<String, Vec<GroupPartition>> = HashMap::new();
            for e in committed.elements() {
                let Offset::Offset(off) = e.offset() else { continue };
                let end = ends[&(e.topic().to_string(), e.partition())];
                if end < 0 {
                    continue;
                }
                by_topic.entry(e.topic().into()).or_default().push(GroupPartition {
                    id: e.partition(),
                    committed: off,
                    end,
                    lag: (end - off).max(0),
                });
            }
            let mut group_topics: Vec<_> = by_topic
                .into_iter()
                .map(|(topic, mut partitions)| {
                    partitions.sort_by_key(|p| p.id);
                    GroupTopic { topic, partitions }
                })
                .collect();
            group_topics.sort_by(|a, b| a.topic.cmp(&b.topic));
            groups.push(Group {
                name: g.name().into(),
                state: g.state().into(),
                members: g.members().len(),
                lag: group_topics.iter().flat_map(|t| &t.partitions).map(|p| p.lag).sum(),
                rate_out: 0.0,
                topics: group_topics,
                consumers: g
                    .members()
                    .iter()
                    .map(|m| ConsumerMember {
                        id: m.client_id().into(),
                        host: m.client_host().trim_start_matches('/').into(),
                        partitions: m.assignment().and_then(assignment).unwrap_or_default(),
                    })
                    .collect(),
                rebalances: None,
                rebalance_ms: None,
                last_commit: None,
                commit_rate: None,
                rebalancing_since: None,
            });
        }
        groups.sort_by(|a, b| a.name.cmp(&b.name));
        let version = self.plaintext.as_deref().and_then(version::fetch);
        Ok(Snapshot { ts: now(), version, controller, brokers, topics, groups })
    }

    fn messages(&self, topic: &str, limit: usize) -> Result<Vec<Message>> {
        let c = client(&self.base, &self.ctx, "kafka-mat-browser")?;
        let md = c.fetch_metadata(Some(topic), TIMEOUT)?;
        let parts = md.topics().first().map(|t| t.partitions().len()).unwrap_or(0);
        anyhow::ensure!(parts > 0, "topic {topic} does not exist");
        let per = (limit / parts).max(1) as i64;
        let mut tpl = TopicPartitionList::new();
        let mut expected = 0;
        for p in md.topics()[0].partitions() {
            let (start, end) = c.fetch_watermarks(topic, p.id(), TIMEOUT)?;
            let from = (end - per).max(start);
            expected += (end - from).max(0) as usize;
            tpl.add_partition_offset(topic, p.id(), Offset::Offset(from))?;
        }
        c.assign(&tpl)?;
        let mut out = Vec::new();
        let until = Instant::now() + Duration::from_secs(4);
        while out.len() < expected.min(limit) && Instant::now() < until {
            let Some(m) = c.poll(Duration::from_millis(200)) else { continue };
            let m = m?;
            let text = |b: &[u8]| String::from_utf8_lossy(&b[..b.len().min(8192)]).into_owned();
            out.push(Message {
                partition: m.partition(),
                offset: m.offset(),
                ts: m.timestamp().to_millis(),
                key: m.key().map(text),
                value: m.payload().map(text),
            });
        }
        out.sort_by_key(|m| std::cmp::Reverse((m.ts, m.offset)));
        Ok(out)
    }
}
