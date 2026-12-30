mod alerts;
mod api;
mod auth;
mod avro;
mod codec;
mod collector;
mod config;
mod jobs;
mod model;
mod notify;
mod settings;
mod source;
mod store;

use std::net::ToSocketAddrs;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

pub const REFRESH_SECS: u64 = 10;

pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub struct ClusterState {
    pub config: config::ClusterConfig,
    pub source: Box<dyn source::Source>,
    /// Sign-in to Google Cloud, for the type gcp.
    pub google: Option<Arc<source::gcp::Google>>,
    pub registry: Option<Arc<codec::Registry>>,
    pub latest: RwLock<Option<model::Snapshot>>,
    pub error: RwLock<Option<String>>,
}

pub struct App {
    pub clusters: Vec<Arc<ClusterState>>,
    pub store: store::Store,
    pub alerts: alerts::Alerts,
    pub notifier: notify::Notifier,
    pub jobs: jobs::Jobs,
    /// Fixed at startup, shown read-only in the UI.
    pub settings: serde_json::Value,
    /// Set when sign-in is enabled.
    pub login: Option<auth::Login>,
    flexi: bool,
}

impl App {
    pub fn alerts_enabled(&self) -> bool {
        self.flexi
    }
}

/// Docker's health check: is the server of this configuration accepting connections?
fn health(addr: &str) -> Result<()> {
    let mut addr = addr.to_socket_addrs()?.next().context("server.listen has no address")?;
    if addr.ip().is_unspecified() {
        addr.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
    }
    std::net::TcpStream::connect_timeout(&addr, std::time::Duration::from_secs(2)).with_context(|| format!("nothing answers on {addr}"))?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = config::Config::load()?;
    let addr = cfg.listen.clone().unwrap_or_else(|| "127.0.0.1:8787".into());
    if std::env::args().nth(1).as_deref() == Some("--health") {
        return health(&addr);
    }
    let flexi = cfg.flexi();
    let store = match &cfg.database {
        Some(db) => store::Store::postgres(db).await?,
        None => store::Store::memory(),
    };
    let mut clusters = Vec::new();
    for c in &cfg.clusters {
        let named = || format!("cluster {}", c.id);
        let google = c.gcp.as_ref().map(source::gcp::Google::new).transpose().with_context(named)?.map(Arc::new);
        let registry = c.schema_registry.as_ref().map(|url| Arc::new(codec::Registry::new(url, google.clone())));
        clusters.push(Arc::new(ClusterState {
            source: source::open(c, google.clone(), registry.clone()).with_context(named)?,
            google,
            registry,
            config: c.clone(),
            latest: RwLock::default(),
            error: RwLock::default(),
        }));
    }
    let notifier = notify::Notifier::new(&cfg)?;
    let login = cfg.login.clone().map(|(u, p)| auth::Login::new(u, p));
    let settings = settings::describe(&cfg, &notifier, &addr, flexi);
    let app = Arc::new(App {
        notifier,
        jobs: jobs::Jobs::new(&addr),
        settings,
        clusters,
        alerts: alerts::Alerts::load(&store).await?,
        store,
        login,
        flexi,
    });
    collector::start(&app);

    let listener = tokio::net::TcpListener::bind(&addr).await.with_context(|| format!("cannot listen on {addr}"))?;
    println!("Kafka MAT on http://{addr} ({} mode)", if flexi { "flexi" } else { "realtime" });
    if app.login.is_none() && !addr.starts_with("127.") {
        eprintln!("warning: sign-in is disabled in config.yaml, anyone who can reach {addr} can read messages, publish where allow_publish is true, and edit alerts");
    }
    axum::serve(listener, api::router(app))
        .with_graceful_shutdown(async {
            #[cfg(unix)]
            {
                use tokio::signal::unix::{signal, SignalKind};
                let mut term = signal(SignalKind::terminate()).expect("signal handler");
                tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
            }
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
