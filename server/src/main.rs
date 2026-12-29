mod alerts;
mod api;
mod auth;
mod collector;
mod config;
mod model;
mod notify;
mod settings;
mod source;
mod store;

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
    pub latest: RwLock<Option<model::Snapshot>>,
    pub error: RwLock<Option<String>>,
}

pub struct App {
    pub clusters: Vec<Arc<ClusterState>>,
    pub store: store::Store,
    pub alerts: alerts::Alerts,
    pub notifier: notify::Notifier,
    /// Fixed at startup, shown read-only in the UI.
    pub settings: serde_json::Value,
    /// Set when KMAT_LOGIN is enabled.
    pub login: Option<auth::Login>,
    flexi: bool,
}

impl App {
    pub fn alerts_enabled(&self) -> bool {
        self.flexi
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = config::Config::load()?;
    let flexi = cfg.flexi();
    let store = match &cfg.database_url {
        Some(url) if flexi => store::Store::postgres(url).await?,
        _ => store::Store::memory(),
    };
    if !flexi && cfg.mode.is_none() {
        println!("No KMAT_DATABASE_URL: running in realtime mode, without alerts. See docs/database.md.");
    }
    let mut clusters = Vec::new();
    for c in &cfg.clusters {
        clusters.push(Arc::new(ClusterState {
            source: source::open(c).with_context(|| format!("cluster {}", c.id))?,
            config: c.clone(),
            latest: RwLock::default(),
            error: RwLock::default(),
        }));
    }
    let notifier = notify::Notifier::new(&cfg)?;
    let login = match (&cfg.username, &cfg.password) {
        (Some(u), Some(p)) if cfg.login => Some(auth::Login::new(u.clone(), p.clone())),
        _ => None,
    };
    let addr = cfg.listen.clone().unwrap_or_else(|| "127.0.0.1:8787".into());
    let settings = settings::describe(&cfg, &notifier, &addr, flexi);
    let app = Arc::new(App {
        notifier,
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
        eprintln!("warning: KMAT_LOGIN is not enabled, anyone who can reach {addr} can read messages and edit alerts");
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
