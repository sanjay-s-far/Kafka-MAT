mod demo;
pub mod gcp;
mod kafka;
mod version;

use std::sync::Arc;

use anyhow::Result;

use crate::codec::Registry;
use crate::config::ClusterConfig;
use crate::jobs::Progress;
use crate::model::{Bounds, Message, Outgoing, Published, ReadRequest, Record, Snapshot};

/// Where a cluster's data comes from. Calls block, so run them off the async runtime.
pub trait Source: Send + Sync {
    /// Offsets and membership right now. Rates are filled in by the collector.
    fn snapshot(&self) -> Result<Snapshot>;
    fn messages(&self, topic: &str, limit: usize) -> Result<Vec<Message>>;
    /// Hands over whole messages one by one, in order within each partition. Never joins a group or moves its position.
    /// Returns why it ended before the newest message, if it did: limit | size | time.
    fn read(&self, req: &ReadRequest, bounds: &Bounds, each: &mut dyn FnMut(Record) -> Result<()>) -> Result<Option<&'static str>>;
    /// Sends one message and waits until the cluster has stored it.
    fn publish(&self, topic: &str, partition: Option<i32>, msg: &Outgoing) -> Result<Published>;
    /// Sends many messages, noting in `progress` each one the cluster has stored or refused.
    fn publish_all(&self, topic: &str, partition: Option<i32>, messages: &[Outgoing], progress: &Arc<Progress>) -> Result<()> {
        for (i, m) in messages.iter().enumerate() {
            match self.publish(topic, partition, m) {
                Ok(p) => progress.stored(p.partition, p.offset),
                Err(e) => progress.refused(i, &format!("{e:#}")),
            }
        }
        Ok(())
    }
    /// Moves a group's position forward to these next offsets, so it does not receive the messages before them.
    fn commit(&self, group: &str, next: &[(String, i32, i64)]) -> Result<()>;
}

/// `google` is the sign-in of a cluster of type gcp.
pub fn open(cfg: &ClusterConfig, google: Option<Arc<gcp::Google>>, registry: Option<Arc<Registry>>) -> Result<Box<dyn Source>> {
    Ok(if cfg.kind == "demo" {
        Box::new(demo::DemoSource::new())
    } else {
        Box::new(kafka::KafkaSource::new(cfg, google, registry)?)
    })
}
