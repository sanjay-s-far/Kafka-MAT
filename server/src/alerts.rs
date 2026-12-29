use std::collections::HashMap;
use std::sync::Mutex;

use anyhow::Result;
use chrono::{DateTime, Datelike, Timelike};
use chrono_tz::Tz;
use serde::Serialize;

use crate::model::{AlertEvent, AlertRule, Schedule, Snapshot};
use crate::notify::Delivery;
use crate::store::{Store, EVENTS_KEPT};

#[derive(Clone, Serialize, Default)]
pub struct RuleState {
    /// When the condition first became true, if it still is.
    pub since: Option<i64>,
    pub firing: bool,
    /// False while the rule is outside its scheduled hours.
    pub active: bool,
    pub value: Option<f64>,
    #[serde(skip)]
    pub notified: i64,
    /// Outcome of the latest notification, one entry per channel.
    pub delivery: Vec<Delivery>,
}

#[derive(Default)]
pub struct Alerts {
    pub rules: Mutex<Vec<AlertRule>>,
    pub state: Mutex<HashMap<String, RuleState>>,
    pub events: Mutex<Vec<AlertEvent>>,
}

fn value_of(rule: &AlertRule, s: &Snapshot) -> Option<f64> {
    let group = || s.groups.iter().find(|g| g.name == rule.target);
    let topic = || s.topics.iter().find(|t| t.name == rule.target);
    match rule.metric.as_str() {
        "group_lag" => group().map(|g| g.lag as f64),
        "partition_lag" => group().map(|g| g.topics.iter().flat_map(|t| &t.partitions).map(|p| p.lag).max().unwrap_or(0) as f64),
        "group_rate_out" => group().map(|g| g.rate_out),
        "group_members" => group().map(|g| g.members as f64),
        "topic_rate_in" => topic().map(|t| t.rate_in),
        "topic_bytes_in" => topic().and_then(|t| t.bytes_in),
        "under_replicated" if rule.target.is_empty() => Some(under_replicated(s) as f64),
        "under_replicated" => topic().map(|t| t.partitions.iter().filter(|p| p.isr.len() < p.replicas.len()).count() as f64),
        "offline_partitions" => Some(offline(s) as f64),
        _ => None,
    }
}

/// Whether `ts` falls inside the schedule. An unknown time zone counts as inside,
/// so a bad value cannot silently switch an alert off.
pub fn in_schedule(s: &Schedule, ts: i64) -> bool {
    let (Ok(tz), Some(utc)) = (s.tz.parse::<Tz>(), DateTime::from_timestamp(ts, 0)) else { return true };
    let at = utc.with_timezone(&tz);
    let now = format!("{:02}:{:02}", at.hour(), at.minute());
    let inside = if s.from <= s.to { now >= s.from && now < s.to } else { now >= s.from || now < s.to };
    s.days[at.weekday().num_days_from_monday() as usize] && inside
}

pub fn under_replicated(s: &Snapshot) -> usize {
    s.topics.iter().flat_map(|t| &t.partitions).filter(|p| p.isr.len() < p.replicas.len()).count()
}

pub fn offline(s: &Snapshot) -> usize {
    s.topics.iter().flat_map(|t| &t.partitions).filter(|p| p.leader < 0).count()
}

impl Alerts {
    pub async fn load(store: &Store) -> Result<Self> {
        let a = Alerts::default();
        let (rules, events) = store.alerts().await?;
        *a.rules.lock().expect("rules") = rules;
        *a.events.lock().expect("events") = events;
        Ok(a)
    }

    pub async fn save_rules(&self, store: &Store) -> Result<()> {
        // Copied out, so the lock is not held while the database is written.
        let rules = self.rules.lock().expect("rules").clone();
        store.save_rules(&rules).await
    }

    /// Returns the notifications that are due, and the new history events to save.
    pub fn evaluate(&self, cluster: &str, snap: &Snapshot) -> (Vec<(AlertRule, AlertEvent)>, Vec<AlertEvent>) {
        let rules = self.rules.lock().expect("rules").clone();
        let mut state = self.state.lock().expect("state");
        let mut due = Vec::new();
        let mut history = Vec::new();
        for r in rules.iter().filter(|r| r.cluster == cluster && r.enabled) {
            let st = state.entry(r.id.clone()).or_default();
            st.value = value_of(r, snap);
            st.active = r.schedule.as_ref().is_none_or(|x| in_schedule(x, snap.ts));
            if !st.active {
                // Outside its hours a rule is quiet and starts afresh next time.
                st.since = None;
                st.firing = false;
                continue;
            }
            let Some(v) = st.value else { continue };
            let breached = if r.op == "<" { v < r.threshold } else { v > r.threshold };
            let event = |s: &str| AlertEvent {
                ts: snap.ts,
                rule: r.id.clone(),
                name: r.name.clone(),
                cluster: cluster.into(),
                state: s.into(),
                value: v,
                to: r.channels(),
            };
            if breached {
                let since = *st.since.get_or_insert(snap.ts);
                if !st.firing && snap.ts - since >= r.for_secs {
                    st.firing = true;
                    st.notified = snap.ts;
                    history.push(event("firing"));
                    due.push((r.clone(), event("firing")));
                } else if st.firing && r.repeat_minutes > 0 && snap.ts - st.notified >= r.repeat_minutes * 60 {
                    st.notified = snap.ts;
                    due.push((r.clone(), event("still firing")));
                }
            } else {
                if st.firing {
                    history.push(event("resolved"));
                    if r.notify_resolved {
                        due.push((r.clone(), event("resolved")));
                    }
                }
                st.since = None;
                st.firing = false;
            }
        }
        if !history.is_empty() {
            let mut events = self.events.lock().expect("events");
            events.extend(history.iter().cloned());
            let extra = events.len().saturating_sub(EVENTS_KEPT);
            events.drain(..extra);
        }
        (due, history)
    }
}

impl AlertRule {
    pub fn channels(&self) -> String {
        match (!self.email_to.is_empty(), self.webex) {
            (true, true) => "Email, Webex",
            (true, false) => "Email",
            (false, true) => "Webex",
            (false, false) => "Nobody",
        }
        .into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn office(tz: &str, from: &str, to: &str) -> Schedule {
        Schedule { days: [true, true, true, true, true, false, false], from: from.into(), to: to.into(), tz: tz.into() }
    }

    // 2026-12-28 is a Monday.
    const MONDAY_0600_UTC: i64 = 1_798_437_600;

    #[test]
    fn schedule_uses_its_own_time_zone() {
        assert!(!in_schedule(&office("UTC", "09:00", "18:00"), MONDAY_0600_UTC));
        assert!(in_schedule(&office("Asia/Kolkata", "09:00", "18:00"), MONDAY_0600_UTC));
    }

    #[test]
    fn schedule_can_run_past_midnight_and_skips_days() {
        assert!(in_schedule(&office("UTC", "22:00", "07:00"), MONDAY_0600_UTC));
        assert!(!in_schedule(&office("UTC", "22:00", "07:00"), MONDAY_0600_UTC + 5 * 86400));
    }
}
