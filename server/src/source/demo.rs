//! A simulated shop cluster, so the app can be tried without a broker.

use std::sync::Mutex;

use anyhow::{bail, ensure, Context, Result};

use super::Source;
use crate::model::*;
use crate::now;

/// Average record size per topic, in bytes.
const SIZES: [f64; 8] = [1400.0, 420.0, 900.0, 310.0, 760.0, 2100.0, 640.0, 120.0];

const TOPICS: &[(&str, i32, f64)] = &[
    ("orders.created", 12, 420.0),
    ("orders.status", 6, 260.0),
    ("payments.captured", 6, 190.0),
    ("inventory.adjusted", 8, 310.0),
    ("shipments.events", 6, 95.0),
    ("reviews.submitted", 3, 12.0),
    ("clickstream.raw", 24, 2400.0),
    ("__consumer_offsets", 10, 40.0),
];

/// name, topic, members, base lag per partition
const GROUPS: &[(&str, &str, usize, f64)] = &[
    ("order-fulfilment", "orders.created", 4, 30.0),
    ("payment-ledger", "payments.captured", 3, 8.0),
    ("search-indexer", "inventory.adjusted", 2, 2600.0),
    ("analytics-sink", "clickstream.raw", 8, 900.0),
    ("shipment-notifier", "shipments.events", 2, 5.0),
    ("review-moderation", "reviews.submitted", 0, 410.0),
];

/// How many published messages the demo remembers.
const REMEMBERED: usize = 100;

pub struct DemoSource {
    born: i64,
    /// Messages sent from the Publisher page, newest first.
    published: Mutex<Vec<Record>>,
}

impl DemoSource {
    pub fn new() -> Self {
        Self { born: now(), published: Mutex::default() }
    }

    /// Offset of a partition at time `t`: a steady rate with a slow wave on top.
    /// The wave's slope stays below the rate, so offsets never go backwards.
    fn end(&self, topic: usize, p: i32, t: i64) -> i64 {
        let (_, parts, rate) = TOPICS[topic];
        let per = rate / parts as f64 * (1.0 + 0.25 * ((p as f64) * 1.7).sin());
        let age = (t - self.born) as f64 + 90_000.0;
        let wave = (age / 420.0 + topic as f64).sin() * 0.6 * 420.0;
        (per * (age + wave)) as i64
    }
}

impl Source for DemoSource {
    fn snapshot(&self) -> Result<Snapshot> {
        let t = now();
        let brokers = (1..=3)
            .map(|id| Broker { id, host: format!("broker-{id}.demo.internal"), port: 9092 })
            .collect();
        let topics = TOPICS
            .iter()
            .enumerate()
            .map(|(ti, (name, parts, _))| Topic {
                name: name.to_string(),
                internal: name.starts_with("__"),
                rate_in: 0.0,
                bytes_in: None,
                bytes_out: None,
                log_size: None,
                produce_rate: None,
                fetch_rate: None,
                partitions: (0..*parts)
                    .map(|p| {
                        let leader = 1 + (p + ti as i32) % 3;
                        let replicas = vec![leader, 1 + leader % 3, 1 + (leader + 1) % 3];
                        // One partition is a replica short, to show what that looks like.
                        let isr = if ti == 3 && p == 5 { replicas[..2].to_vec() } else { replicas.clone() };
                        let end = self.end(ti, p, t);
                        Partition { id: p, leader, replicas, isr, start: (end - 500_000).max(0), end }
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        let topics: Vec<Topic> = topics
            .into_iter()
            .enumerate()
            .map(|(ti, mut tp)| {
                let rate = TOPICS[ti].2 * (1.0 + 0.12 * (t as f64 / 90.0 + ti as f64).sin());
                let readers = GROUPS.iter().filter(|g| g.1 == tp.name && g.2 > 0).count() as f64;
                let records: i64 = tp.partitions.iter().map(|p| p.end - p.start).sum();
                tp.bytes_in = Some(rate * SIZES[ti]);
                tp.bytes_out = Some(rate * SIZES[ti] * readers);
                tp.log_size = Some(records as f64 * SIZES[ti]);
                tp.produce_rate = Some(rate / 40.0);
                tp.fetch_rate = Some(readers * TOPICS[ti].1 as f64 * 2.0);
                tp
            })
            .collect();
        let groups = GROUPS
            .iter()
            .enumerate()
            .map(|(gi, (name, topic, members, base))| {
                let tp = topics.iter().find(|x| x.name == *topic).expect("demo topic");
                let partitions: Vec<GroupPartition> = tp
                    .partitions
                    .iter()
                    .map(|p| {
                        let phase = t as f64 / 180.0 + gi as f64 + p.id as f64 * 0.9;
                        let skew = if *members == 2 && p.id == 3 { 4.0 } else { 1.0 };
                        let lag = (base * skew * (1.0 + 0.55 * phase.sin())) as i64;
                        let lag = lag.min(p.end);
                        GroupPartition { id: p.id, committed: p.end - lag, end: p.end, lag }
                    })
                    .collect();
                let mine = |m: usize| partitions.iter().map(|p| p.id).filter(|id| *id as usize % members == m).collect();
                let consumers = (0..*members)
                    .map(|m| Consumer {
                        id: format!("{name}-{}", m + 1),
                        host: format!("10.8.{gi}.{}", 11 + m),
                        partitions: vec![Assigned { topic: topic.to_string(), partitions: mine(m) }],
                    })
                    .collect();
                let restless = *name == "search-indexer";
                Group {
                    consumers,
                    rebalances: Some(if restless { 3 } else { u32::from(gi % 3 == 0) }),
                    rebalance_ms: if restless { Some(4200) } else { (gi % 3 == 0).then_some(850) },
                    last_commit: Some(if *members == 0 { self.born - 3600 } else { t - 1 - gi as i64 }),
                    commit_rate: Some(*members as f64 * 0.2),
                    rebalancing_since: None,
                    name: name.to_string(),
                    state: if *members == 0 { "Empty" } else { "Stable" }.into(),
                    members: *members,
                    lag: partitions.iter().map(|p| p.lag).sum(),
                    rate_out: 0.0,
                    read_total: 0,
                    topics: vec![GroupTopic { topic: topic.to_string(), partitions }],
                }
            })
            .collect();
        Ok(Snapshot { ts: t, version: None, controller: Some(1), brokers, topics, groups })
    }

    fn messages(&self, topic: &str, limit: usize) -> Result<Vec<Message>> {
        let Some(ti) = TOPICS.iter().position(|x| x.0 == topic) else {
            bail!("topic {topic} does not exist");
        };
        let t = now();
        let parts = TOPICS[ti].1;
        Ok((0..limit)
            .map(|i| {
                let p = (i as i32) % parts;
                let offset = self.end(ti, p, t) - 1 - (i as i32 / parts) as i64;
                Message {
                    partition: p,
                    offset,
                    ts: Some((t - i as i64 / 4) * 1000),
                    key: Some(format!("cust-{}", 1000 + (offset * 7) % 900)),
                    value: Some(format!(
                        "{{\"id\":{offset},\"topic\":\"{topic}\",\"amount\":{:.2},\"currency\":\"INR\"}}",
                        ((offset * 37) % 90_000) as f64 / 100.0
                    )),
                }
            })
            .collect())
    }

    /// Published messages come first, then simulated ones, so what was just sent can be found again.
    fn read(&self, req: &ReadRequest, _bounds: &Bounds, each: &mut dyn FnMut(Record) -> Result<()>) -> Result<Option<&'static str>> {
        let since = match req.from {
            Start::Time(ms) => ms,
            _ => i64::MIN,
        };
        let wanted = |r: &Record| req.topics.contains(&r.topic) && r.ts.is_some_and(|ts| ts >= since);
        let mut messages: Vec<Record> = self.published.lock().expect("published").iter().filter(|r| wanted(r)).take(req.limit).cloned().collect();
        let share = (req.limit - messages.len()).div_ceil(req.topics.len().max(1));
        for topic in &req.topics {
            let simulated = self.messages(topic, share)?.into_iter().map(|m| Record {
                topic: topic.clone(),
                partition: m.partition,
                offset: m.offset,
                ts: m.ts,
                key: m.key.map(|k| k.as_bytes().into()),
                value: m.value.map(|v| v.as_bytes().into()),
                headers: Vec::new(),
            });
            messages.extend(simulated.filter(|r| wanted(r)));
        }
        messages.truncate(req.limit);
        messages.sort_by_key(|m| (m.ts, m.offset));
        messages.into_iter().try_for_each(each)?;
        Ok(None)
    }

    fn publish(&self, topic: &str, partition: Option<i32>, msg: &Outgoing) -> Result<Published> {
        let ti = TOPICS.iter().position(|x| x.0 == topic).with_context(|| format!("topic {topic} does not exist"))?;
        let parts = TOPICS[ti].1;
        let partition = partition.unwrap_or_else(|| msg.key.iter().flatten().fold(0, |h: i32, b| (h * 31 + i32::from(*b)) % parts));
        ensure!((0..parts).contains(&partition), "topic {topic} has no partition {partition}");
        let offset = self.end(ti, partition, now());
        let mut published = self.published.lock().expect("published");
        published.insert(
            0,
            Record {
                topic: topic.into(),
                partition,
                offset,
                ts: Some(now() * 1000),
                key: msg.key.as_ref().map(|k| k[..].into()),
                value: Some(msg.value[..].into()),
                headers: msg.headers.iter().map(|(k, v)| (k.clone(), Some(v.as_bytes().into()))).collect(),
            },
        );
        published.truncate(REMEMBERED);
        Ok(Published { partition, offset })
    }

    fn commit(&self, _group: &str, _next: &[(String, i32, i64)]) -> Result<()> {
        bail!("the demo's consumer groups are simulated, so they cannot be moved")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_published_message_can_be_read_back() {
        let demo = DemoSource::new();
        let msg = Outgoing { key: Some("k".into()), value: "hello".into(), headers: vec![] };
        demo.publish("orders.created", Some(2), &msg).unwrap();
        let read = |topic: &str| {
            let req = ReadRequest { topics: vec![topic.into()], group: None, from: Start::Latest, limit: 5 };
            let mut found = Vec::new();
            let bounds = Bounds { time: std::time::Duration::from_secs(1), bytes: 1 << 20 };
            demo.read(&req, &bounds, &mut |r| Ok(found.push(r))).unwrap();
            found
        };
        let found = read("orders.created");
        assert_eq!(found.len(), 5);
        assert!(found.iter().any(|m| m.partition == 2 && m.value.as_ref().is_some_and(|v| v.text == "hello")));
        assert!(read("orders.status").iter().all(|m| m.value.as_ref().is_some_and(|v| v.text != "hello")));
        assert!(demo.publish("orders.created", Some(99), &msg).is_err());
    }
}
