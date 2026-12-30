//! Any cluster that speaks the Kafka protocol, through librdkafka.

use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rdkafka::client::{ClientContext, OAuthToken};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Headers, OwnedHeaders};
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer};
use rdkafka::{Message as _, Offset, TopicPartitionList};

use super::{gcp, version, Source};
use crate::codec::{self, Registry};
use crate::config::ClusterConfig;
use crate::jobs::Progress;
use crate::model::{
    Assigned, Bounds, Broker, Consumer as ConsumerMember, Content, Group, GroupPartition, GroupTopic, Message, Outgoing, Partition, Published,
    ReadRequest, Record, Snapshot, Start, Topic,
};
use crate::now;

const TIMEOUT: Duration = Duration::from_secs(8);
/// How long the cluster may take to store a message before it counts as refused.
const STORE_TIME: Duration = Duration::from_secs(30);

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

/// Reports what became of each message sent, to the work it belongs to.
struct Sending(Ctx);

/// The work a message belongs to, and its place in the list.
struct Label {
    progress: Arc<Progress>,
    number: usize,
}

impl ClientContext for Sending {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn generate_oauth_token(&self, cfg: Option<&str>) -> Result<OAuthToken, Box<dyn Error>> {
        self.0.generate_oauth_token(cfg)
    }
}

impl ProducerContext for Sending {
    type DeliveryOpaque = Box<Label>;

    fn delivery(&self, result: &DeliveryResult<'_>, label: Box<Label>) {
        match result {
            Ok(m) => label.progress.stored(m.partition(), m.offset()),
            Err((e, _)) => label.progress.refused(label.number, &e.to_string()),
        }
    }
}

type Client = BaseConsumer<Ctx>;

/// How long reading goes on without a message after the connection had trouble.
const PATIENCE: Duration = Duration::from_secs(30);

/// Trouble the client gets over by itself, by connecting again or asking another broker.
fn temporary(e: &KafkaError) -> bool {
    use RDKafkaErrorCode::{AllBrokersDown, BrokerTransportFailure, LeaderNotAvailable, NotLeaderForPartition, OperationTimedOut, RequestTimedOut, Resolve};
    let passing = [AllBrokersDown, BrokerTransportFailure, LeaderNotAvailable, NotLeaderForPartition, OperationTimedOut, RequestTimedOut, Resolve];
    !matches!(e, KafkaError::MessageConsumptionFatal(_)) && e.rdkafka_error_code().is_some_and(|c| passing.contains(&c))
}

pub struct KafkaSource {
    base: ClientConfig,
    ctx: Ctx,
    meta: Client,
    /// Bootstrap list, set only for plaintext clusters, where the version can be asked for.
    plaintext: Option<String>,
    /// One handle per consumer group, used only to read its committed offsets.
    /// These never subscribe, so they do not join the group or trigger a rebalance.
    groups: Mutex<HashMap<String, Client>>,
    /// Made by the first publish and kept, because a new one needs half a second before it can send without repeats.
    producer: Mutex<Option<Arc<ThreadedProducer<Sending>>>>,
    registry: Option<Arc<Registry>>,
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

/// Reads committed offsets. When a broker stopped or came back, groups move to another one, and the client learns that only
/// from a failed request. Without another try, one moved group would hold up the figures of the whole cluster.
fn committed(c: &Client, asked: &TopicPartitionList) -> Result<TopicPartitionList, KafkaError> {
    use RDKafkaErrorCode::{CoordinatorLoadInProgress, CoordinatorNotAvailable, NotCoordinator};
    let mut tries = 0;
    loop {
        match c.committed_offsets(asked.clone(), TIMEOUT) {
            Err(e) if tries < 5 && matches!(e.rdkafka_error_code(), Some(NotCoordinator | CoordinatorNotAvailable | CoordinatorLoadInProgress)) => {
                tries += 1;
                std::thread::sleep(Duration::from_millis(200));
            }
            result => return result,
        }
    }
}

/// Splits `limit` fairly over partitions holding `available` messages. What a short one cannot use goes to the others.
fn share(available: &[i64], limit: i64) -> Vec<i64> {
    let mut order: Vec<usize> = (0..available.len()).collect();
    order.sort_by_key(|i| available[*i]);
    let mut out = vec![0; available.len()];
    let mut left = limit;
    for (n, i) in order.iter().enumerate() {
        let parts = (order.len() - n) as i64;
        // Rounded up, so a limit below the number of partitions is still used in full.
        out[*i] = available[*i].min((left + parts - 1) / parts);
        left -= out[*i];
    }
    out
}

/// A stretch of one partition still to be read.
struct Span {
    topic: String,
    partition: i32,
    from: i64,
    /// First offset not to read.
    end: i64,
    /// Messages still wanted. Counted, because offsets can have gaps.
    want: i64,
}

impl KafkaSource {
    fn partitions(c: &Client, topic: &str) -> Result<Vec<i32>> {
        let md = c.fetch_metadata(Some(topic), TIMEOUT).context("cannot reach the cluster")?;
        let ids: Vec<i32> = md.topics().first().map(|t| t.partitions().iter().map(|p| p.id()).collect()).unwrap_or_default();
        anyhow::ensure!(!ids.is_empty(), "topic {topic} does not exist");
        Ok(ids)
    }

    fn spans(c: &Client, req: &ReadRequest) -> Result<Vec<Span>> {
        let mut spans = Vec::new();
        let mut asked = TopicPartitionList::new();
        for topic in &req.topics {
            for p in Self::partitions(c, topic)? {
                let (start, end) = c.fetch_watermarks(topic, p, TIMEOUT)?;
                spans.push(Span { topic: topic.clone(), partition: p, from: start, end, want: 0 });
                match req.from {
                    Start::Time(ms) => asked.add_partition_offset(topic, p, Offset::Offset(ms))?,
                    _ => drop(asked.add_partition(topic, p)),
                }
            }
        }
        let found = match req.from {
            Start::Latest | Start::Beginning => None,
            Start::Time(_) => Some(c.offsets_for_times(asked, TIMEOUT)?),
            Start::Committed => Some(committed(c, &asked)?),
        };
        if let Some(found) = found {
            for s in &mut spans {
                // No offset means nothing that late, or a partition the group never read. Neither has anything to show.
                s.from = match found.find_partition(&s.topic, s.partition).map(|e| e.offset()) {
                    Some(Offset::Offset(o)) => o.clamp(s.from, s.end),
                    _ => s.end,
                };
            }
        }
        let wanted = share(&spans.iter().map(|s| s.end - s.from).collect::<Vec<_>>(), req.limit as i64);
        for (s, want) in spans.iter_mut().zip(wanted) {
            s.want = want;
            if matches!(req.from, Start::Latest) {
                s.from = s.end - want;
            }
        }
        Ok(spans)
    }

    pub fn new(cfg: &ClusterConfig, google: Option<Arc<gcp::Google>>, registry: Option<Arc<Registry>>) -> Result<Self> {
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
        Ok(Self { base, ctx, meta, plaintext, groups: Mutex::default(), producer: Mutex::default(), registry })
    }

    fn content(&self, bytes: &[u8]) -> Content {
        codec::content(self.registry.as_deref(), bytes)
    }

    fn producer(&self) -> Result<Arc<ThreadedProducer<Sending>>> {
        let mut kept = self.producer.lock().expect("producer");
        // After a fatal error a producer without repeats never sends again.
        if let Some(p) = kept.as_ref().filter(|p| p.client().fatal_error().is_none()) {
            return Ok(p.clone());
        }
        let mut cfg = self.base.clone();
        for (name, value) in [
            // What Java producers use, so a key lands on the same partition as the application's own messages.
            ("partitioner", "murmur2_random"),
            // Without it, a resend after a lost answer could store a message twice.
            ("enable.idempotence", "true"),
            ("compression.type", "lz4"),
            ("linger.ms", "20"),
            // Messages without a key are spread over the partitions. Otherwise a fast bulk publish puts all of them in one.
            ("sticky.partitioning.linger.ms", "0"),
        ] {
            if cfg.get(name).is_none() {
                cfg.set(name, value);
            }
        }
        let made: ThreadedProducer<Sending> = cfg
            .set("message.timeout.ms", STORE_TIME.as_millis().to_string())
            .create_with_context(Sending(self.ctx.clone()))
            .context("cannot create Kafka producer")?;
        Ok(kept.insert(Arc::new(made)).clone())
    }

    /// Checked first, because brokers may create a topic when a producer names a missing one.
    fn check_target(&self, topic: &str, partition: Option<i32>) -> Result<()> {
        let ids = Self::partitions(&self.meta, topic)?;
        if let Some(p) = partition {
            anyhow::ensure!(ids.contains(&p), "topic {topic} has no partition {p}");
        }
        Ok(())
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
            let committed = committed(&cache[g.name()], &all).with_context(|| format!("cannot read offsets of group {}", g.name()))?;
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
                read_total: 0,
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
        let mut found = Vec::new();
        let until = Instant::now() + Duration::from_secs(4);
        while found.len() < expected.min(limit) && Instant::now() < until {
            let Some(m) = c.poll(Duration::from_millis(200)) else { continue };
            let m = match m {
                Err(e) if temporary(&e) => continue,
                m => m?,
            };
            found.push(m.detach());
        }
        // Only now, because looking up a schema can take longer than the messages may.
        let text = |b: &[u8]| self.content(b).text.chars().take(8192).collect();
        let mut out: Vec<_> = found
            .iter()
            .map(|m| Message {
                partition: m.partition(),
                offset: m.offset(),
                ts: m.timestamp().to_millis(),
                key: m.key().map(text),
                value: m.payload().map(text),
            })
            .collect();
        out.sort_by_key(|m| std::cmp::Reverse((m.ts, m.offset)));
        Ok(out)
    }

    fn read(&self, req: &ReadRequest, bounds: &Bounds, each: &mut dyn FnMut(Record) -> Result<()>) -> Result<Option<&'static str>> {
        let until = Instant::now() + bounds.time;
        let mut base = self.base.clone();
        base.set("enable.partition.eof", "true");
        // The group's name is needed to look up its position. The client only assigns, so it never joins the group.
        let c = client(&base, &self.ctx, req.group.as_deref().unwrap_or("kafka-mat-browser"))?;
        let mut spans = Self::spans(&c, req)?;
        let mut stopped = None;
        let mut bytes = 0;
        // Since when there is trouble, and what it is. Ends with the next message.
        let mut trouble: Option<(Instant, KafkaError)> = None;
        // One topic at a time, because the end-of-partition signal does not name its topic.
        for topic in &req.topics {
            let mut open: HashMap<i32, &mut Span> =
                spans.iter_mut().filter(|s| s.topic == *topic && s.from < s.end).map(|s| (s.partition, s)).collect();
            if open.values().any(|s| s.want == 0) {
                stopped = Some("limit");
                open.retain(|_, s| s.want > 0);
            }
            let mut tpl = TopicPartitionList::new();
            for s in open.values() {
                tpl.add_partition_offset(topic, s.partition, Offset::Offset(s.from))?;
            }
            c.assign(&tpl)?;
            while !open.is_empty() {
                let late = Instant::now() > until;
                if let Some((_, e)) = trouble.take_if(|(since, _)| late || since.elapsed() > PATIENCE) {
                    return Err(e).context("the connection to the cluster was lost");
                }
                if late {
                    return Ok(Some("time"));
                }
                let m = match c.poll(Duration::from_millis(200)) {
                    None => continue,
                    Some(Err(KafkaError::PartitionEOF(p))) => {
                        open.remove(&p);
                        trouble = None;
                        continue;
                    }
                    Some(Err(e)) if temporary(&e) => {
                        trouble.get_or_insert((Instant::now(), e));
                        continue;
                    }
                    Some(m) => m?,
                };
                trouble = None;
                let Some(s) = open.get_mut(&m.partition()) else { continue };
                let mut done = m.offset() + 1 >= s.end;
                // Can be past the end, when the messages before it were compacted away.
                if m.offset() < s.end {
                    let headers = m.headers().map(|h| h.iter().map(|h| (h.key.to_string(), h.value.map(Into::into))).collect());
                    bytes += m.key_len() + m.payload_len();
                    each(Record {
                        topic: topic.clone(),
                        partition: m.partition(),
                        offset: m.offset(),
                        ts: m.timestamp().to_millis(),
                        key: m.key().map(|b| self.content(b)),
                        value: m.payload().map(|b| self.content(b)),
                        headers: headers.unwrap_or_default(),
                    })?;
                    s.want -= 1;
                    if !done && s.want == 0 {
                        stopped = Some("limit");
                        done = true;
                    }
                }
                if done {
                    open.remove(&m.partition());
                    let mut finished = TopicPartitionList::new();
                    finished.add_partition(topic, m.partition());
                    c.pause(&finished)?;
                }
                if bytes >= bounds.bytes {
                    return Ok(Some("size"));
                }
            }
        }
        Ok(stopped)
    }

    fn publish(&self, topic: &str, partition: Option<i32>, msg: &Outgoing) -> Result<Published> {
        let progress = Arc::new(Progress::new(1));
        self.publish_all(topic, partition, std::slice::from_ref(msg), &progress)?;
        if let Some(why) = progress.reasons().first() {
            anyhow::bail!("message was not published to {topic}: {why}");
        }
        let (partition, range) = progress.ranges().into_iter().next().context("the cluster did not confirm the message")?;
        Ok(Published { partition, offset: range.first })
    }

    fn publish_all(&self, topic: &str, partition: Option<i32>, messages: &[Outgoing], progress: &Arc<Progress>) -> Result<()> {
        self.check_target(topic, partition)?;
        let producer = self.producer()?;
        for (number, msg) in messages.iter().enumerate() {
            let mut record = BaseRecord::with_opaque_to(topic, Box::new(Label { progress: progress.clone(), number })).payload(&msg.value[..]);
            record.key = msg.key.as_deref();
            record.partition = partition;
            if !msg.headers.is_empty() {
                let headers = msg.headers.iter().fold(OwnedHeaders::new(), |h, (key, value)| h.insert(Header { key, value: Some(value) }));
                record = record.headers(headers);
            }
            loop {
                match producer.send(record) {
                    Ok(()) => break,
                    // The client holds as much as it may, so wait for the cluster to take some of it.
                    Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                        record = back;
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err((e, _)) => {
                        progress.refused(number, &e.to_string());
                        break;
                    }
                }
            }
        }
        // Not a flush, which would also wait for what others are publishing.
        let until = Instant::now() + STORE_TIME + TIMEOUT;
        while progress.reported() < messages.len() as u64 {
            anyhow::ensure!(Instant::now() < until, "the cluster did not confirm every message in time");
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    fn commit(&self, group: &str, next: &[(String, i32, i64)]) -> Result<()> {
        let list = self.meta.fetch_group_list(Some(group), TIMEOUT)?;
        let running = list.groups().iter().find(|g| g.name() == group).map_or(0, |g| g.members().len());
        // Kafka refuses this too, but without a reason that helps.
        anyhow::ensure!(running == 0, "{group} has {running} consumers running. Only they can move its position, so stop them first");
        let c = client(&self.base, &self.ctx, group)?;
        let mut asked = TopicPartitionList::new();
        for (topic, partition, _) in next {
            asked.add_partition(topic, *partition);
        }
        let now = committed(&c, &asked)?;
        let mut tpl = TopicPartitionList::new();
        for (topic, partition, offset) in next {
            // Someone else may have moved the group on in the meantime, and it must not go back.
            let behind = !matches!(now.find_partition(topic, *partition).map(|e| e.offset()), Some(Offset::Offset(o)) if o >= *offset);
            if behind {
                tpl.add_partition_offset(topic, *partition, Offset::Offset(*offset))?;
            }
        }
        if tpl.count() > 0 {
            c.commit(&tpl, CommitMode::Sync).with_context(|| format!("cannot move the position of {group}"))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_limit_is_shared_fairly_and_used_in_full() {
        assert_eq!(share(&[100, 100], 10), [5, 5]);
        assert_eq!(share(&[100, 2, 0], 10), [8, 2, 0]);
        assert_eq!(share(&[3, 3], 10), [3, 3]);
        assert_eq!(share(&[9, 9, 9], 2).iter().sum::<i64>(), 2);
        assert_eq!(share(&[], 10), [0i64; 0]);
    }

    #[test]
    fn only_passing_trouble_is_waited_for() {
        use RDKafkaErrorCode::*;
        for code in [BrokerTransportFailure, AllBrokersDown, NotLeaderForPartition] {
            assert!(temporary(&KafkaError::MessageConsumption(code)), "{code:?}");
        }
        for code in [Authentication, TopicAuthorizationFailed, UnknownTopicOrPartition] {
            assert!(!temporary(&KafkaError::MessageConsumption(code)), "{code:?}");
        }
        assert!(!temporary(&KafkaError::MessageConsumptionFatal(BrokerTransportFailure)));
    }
}
