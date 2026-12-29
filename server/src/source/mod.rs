mod demo;
mod gcp;
mod kafka;
mod version;

use anyhow::Result;

use crate::config::ClusterConfig;
use crate::model::{Message, Snapshot};

/// Where a cluster's data comes from. Calls block, so run them off the async runtime.
pub trait Source: Send + Sync {
    /// Offsets and membership right now. Rates are filled in by the collector.
    fn snapshot(&self) -> Result<Snapshot>;
    fn messages(&self, topic: &str, limit: usize) -> Result<Vec<Message>>;
}

pub fn open(cfg: &ClusterConfig) -> Result<Box<dyn Source>> {
    Ok(if cfg.kind == "demo" {
        Box::new(demo::DemoSource::new())
    } else {
        Box::new(kafka::KafkaSource::new(cfg)?)
    })
}
