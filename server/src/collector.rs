//! Every 10 seconds: snapshot each cluster, derive rates, store history, check alerts.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::alerts::{offline, under_replicated};
use crate::model::{Snapshot, Topic};
use crate::{App, ClusterState, REFRESH_SECS};

/// Totals change steadily, so one a minute is enough and saves space.
const COUNT_SECS: i64 = 60;
const AHEAD: &str = "group.ahead:";

fn derive_rates(prev: &Snapshot, cur: &mut Snapshot) {
    let dt = (cur.ts - prev.ts).max(1) as f64;
    for t in &mut cur.topics {
        let Some(p) = prev.topics.iter().find(|x| x.name == t.name) else { continue };
        let delta: i64 = t
            .partitions
            .iter()
            .filter_map(|a| p.partitions.iter().find(|b| b.id == a.id).map(|b| (a.end - b.end).max(0)))
            .sum();
        t.rate_in = delta as f64 / dt;
    }
    for g in &mut cur.groups {
        let Some(p) = prev.groups.iter().find(|x| x.name == g.name) else { continue };
        let mut delta = 0;
        for t in &g.topics {
            let Some(pt) = p.topics.iter().find(|x| x.topic == t.topic) else { continue };
            for a in &t.partitions {
                if let Some(b) = pt.partitions.iter().find(|b| b.id == a.id) {
                    delta += (a.committed - b.committed).max(0);
                }
            }
        }
        g.rate_out = delta as f64 / dt;

        // A real cluster reports none of these, so note what changes between collections.
        if g.rebalances.is_none() {
            let ids = |x: &crate::model::Group| {
                let mut v: Vec<String> = x.consumers.iter().map(|c| format!("{}@{}", c.id, c.host)).collect();
                v.sort();
                v
            };
            let moving = g.state.contains("Rebalance");
            let was_moving = p.state.contains("Rebalance");
            let changed = !was_moving && (moving || ids(g) != ids(p));
            g.rebalances = Some(p.rebalances.unwrap_or(0) + u32::from(changed));
            g.rebalancing_since = if moving { p.rebalancing_since.or(Some(cur.ts)) } else { None };
            g.rebalance_ms = match p.rebalancing_since {
                Some(since) if !moving => Some((cur.ts - since) * 1000),
                _ => p.rebalance_ms,
            };
        }
        if g.last_commit.is_none() {
            g.last_commit = if delta > 0 { Some(cur.ts) } else { p.last_commit };
        }
    }
}

/// Counts what a group reads. The sum of its positions is not enough: a partition it reads for the first time would add
/// everything that was ever written there, and going back to read again would look like nothing was read.
#[derive(Default)]
struct Reads {
    /// Last known position in each partition. One that is missing for a while is not forgotten.
    positions: HashMap<(String, i32), i64>,
    total: i64,
}

impl Reads {
    /// How far the positions are above the total. Stored, so that counting goes on after a restart.
    fn ahead(&self) -> i64 {
        self.positions.values().sum::<i64>() - self.total
    }
}

/// `ahead` holds what earlier runs stored.
fn count_reads(groups: &mut HashMap<String, Reads>, ahead: &HashMap<String, f64>, cur: &mut Snapshot) {
    for g in cur.groups.iter_mut().filter(|g| !g.topics.is_empty()) {
        let now = g.topics.iter().flat_map(|t| t.partitions.iter().map(|p| ((t.topic.clone(), p.id), p.committed)));
        let r = groups.entry(g.name.clone()).or_insert_with(|| {
            let positions: HashMap<_, _> = now.clone().collect();
            let total = positions.values().sum::<i64>() - ahead.get(&g.name).map_or(0, |v| *v as i64);
            Reads { positions, total }
        });
        for (partition, position) in now {
            if let Some(before) = r.positions.insert(partition, position) {
                r.total += (position - before).max(0);
            }
        }
        g.read_total = r.total;
    }
}

fn samples(s: &Snapshot) -> Vec<(String, f64)> {
    let public = || s.topics.iter().filter(|t| !t.internal);
    let mut out = vec![
        ("cluster.rate_in".to_string(), public().map(|t| t.rate_in).sum()),
        ("cluster.rate_out".to_string(), s.groups.iter().map(|g| g.rate_out).sum()),
        ("cluster.lag".to_string(), s.groups.iter().map(|g| g.lag as f64).sum()),
        ("cluster.under_replicated".to_string(), under_replicated(s) as f64),
        ("cluster.offline".to_string(), offline(s) as f64),
    ];
    for (name, pick) in [
        ("cluster.bytes_in", (|t| t.bytes_in) as fn(&Topic) -> Option<f64>),
        ("cluster.bytes_out", |t| t.bytes_out),
    ] {
        if public().any(|t| pick(t).is_some()) {
            out.push((name.to_string(), public().filter_map(pick).sum()));
        }
    }
    out.extend(public().map(|t| (format!("topic.rate_in:{}", t.name), t.rate_in)));
    for g in &s.groups {
        out.push((format!("group.lag:{}", g.name), g.lag as f64));
        out.push((format!("group.rate_out:{}", g.name), g.rate_out));
    }
    out
}

/// Running totals, from which the message counts of any period are worked out. A partition that cannot be read
/// would make its total drop, so the total is left out until all can be.
fn counts(s: &Snapshot, reads: &HashMap<String, Reads>) -> Vec<(String, f64)> {
    let mut out = Vec::new();
    for t in s.topics.iter().filter(|t| !t.internal && t.partitions.iter().all(|p| p.end >= 0)) {
        out.push((format!("topic.count:{}", t.name), t.partitions.iter().map(|p| p.end as f64).sum()));
    }
    for g in s.groups.iter().filter(|g| !g.topics.is_empty()) {
        out.push((format!("group.count:{}", g.name), g.read_total as f64));
        // Zero for most groups, and then not worth a row.
        if let Some(ahead) = reads.get(&g.name).map(Reads::ahead).filter(|a| *a != 0) {
            out.push((format!("{AHEAD}{}", g.name), ahead as f64));
        }
    }
    out
}

async fn collect(app: Arc<App>, c: Arc<ClusterState>) {
    let mut tick = tokio::time::interval(Duration::from_secs(REFRESH_SECS));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut prev: Option<Snapshot> = None;
    let mut counted = 0;
    let mut reads = HashMap::new();
    let ahead = app.store.newest(&c.config.id, AHEAD).await.unwrap_or_else(|e| {
        eprintln!("[{}] cannot load message counts: {e:#}", c.config.id);
        HashMap::new()
    });
    loop {
        tick.tick().await;
        let source = c.clone();
        let result = tokio::task::spawn_blocking(move || source.source.snapshot()).await;
        let mut snap = match result.map_err(anyhow::Error::from).and_then(|r| r) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("[{}] {e:#}", c.config.id);
                *c.error.write().expect("error") = Some(format!("{e:#}"));
                continue;
            }
        };
        *c.error.write().expect("error") = None;

        count_reads(&mut reads, &ahead, &mut snap);
        if snap.ts - counted >= COUNT_SECS {
            counted = snap.ts;
            if let Err(e) = app.store.record(&c.config.id, snap.ts, &counts(&snap, &reads)).await {
                eprintln!("[{}] cannot store message counts: {e:#}", c.config.id);
            }
        }

        // The first snapshot has no rates yet, so it is neither shown nor recorded.
        let measured = prev.is_some();
        if let Some(p) = &prev {
            derive_rates(p, &mut snap);
            if let Err(e) = app.store.record(&c.config.id, snap.ts, &samples(&snap)).await {
                eprintln!("[{}] cannot store samples: {e:#}", c.config.id);
            }
            if app.alerts_enabled() {
                let (due, history) = app.alerts.evaluate(&c.config.id, &snap);
                if let Err(e) = app.store.add_events(&history).await {
                    eprintln!("[{}] cannot store alert events: {e:#}", c.config.id);
                }
                for (rule, event) in due {
                    let app = app.clone();
                    // Sent off the collection loop, so a slow mail server cannot delay it.
                    tokio::spawn(async move {
                        let delivery = app.notifier.send(&rule, &event).await;
                        for d in delivery.iter().filter(|d| d.error.is_some()) {
                            eprintln!("{} for \"{}\" failed: {}", d.channel, rule.name, d.error.as_deref().unwrap_or(""));
                        }
                        if let Some(st) = app.alerts.state.lock().expect("state").get_mut(&rule.id) {
                            st.delivery = delivery;
                        }
                    });
                }
            }
        }
        if measured {
            *c.latest.write().expect("latest") = Some(snap.clone());
        }
        prev = Some(snap);
    }
}

pub fn start(app: &Arc<App>) {
    for c in &app.clusters {
        tokio::spawn(collect(app.clone(), c.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Group, GroupPartition, GroupTopic};

    /// Counts one snapshot after the other, each given as the group's position in some partitions.
    fn totals(reads: &mut HashMap<String, Reads>, ahead: &HashMap<String, f64>, steps: &[&[(i32, i64)]]) -> Vec<i64> {
        let step = |positions: &&[(i32, i64)]| {
            let partitions = positions.iter().map(|(id, committed)| GroupPartition { id: *id, committed: *committed, end: 0, lag: 0 }).collect();
            let group = Group { name: "g".into(), topics: vec![GroupTopic { topic: "t".into(), partitions }], ..Default::default() };
            let mut s = Snapshot { groups: vec![group], ..Default::default() };
            count_reads(reads, ahead, &mut s);
            s.groups[0].read_total
        };
        steps.iter().map(step).collect()
    }

    #[test]
    fn only_messages_read_are_counted() {
        let mut reads = HashMap::new();
        let steps: [&[(i32, i64)]; 6] = [
            &[(0, 1_000_000)],
            // A second partition, which already holds two million messages.
            &[(0, 1_000_010), (1, 2_000_000)],
            &[(0, 1_000_020), (1, 2_000_005)],
            // One cannot be read for a while.
            &[(0, 1_000_030)],
            // Back at the beginning of partition 0, to read it again.
            &[(0, 0), (1, 2_000_006)],
            &[(0, 500), (1, 2_000_006)],
        ];
        let seen = totals(&mut reads, &HashMap::new(), &steps);
        assert_eq!(seen, [1_000_000, 1_000_010, 1_000_025, 1_000_035, 1_000_036, 1_000_536]);

        // After a restart it goes on from there, with what was read in the meantime.
        let ahead = HashMap::from([("g".to_string(), reads["g"].ahead() as f64)]);
        assert_eq!(totals(&mut HashMap::new(), &ahead, &[&[(0, 520), (1, 2_000_006)]]), [1_000_556]);
    }

    #[tokio::test]
    async fn totals_keep_the_time_they_were_measured() {
        let store = crate::store::Store::memory();
        let now = crate::now();
        // In long periods several measurements share a stretch, and the last one counts.
        let day = 86_400;
        let start = (now - 7200) / 360 * 360;
        for (at, v) in [(start + 10, 5.0), (start + 200, 9.0), (start + 370, 12.0)] {
            store.record("c", at, &[("topic.count:t".into(), v), ("group.ahead:g:1".into(), v)]).await.unwrap();
        }
        assert_eq!(store.series("c", "topic.count:t", day).await.unwrap(), [(start + 200, 9.0), (start + 370, 12.0)]);
        assert_eq!(store.newest("c", AHEAD).await.unwrap(), HashMap::from([("g:1".to_string(), 12.0)]));
    }
}
