//! What the server is running with, for the read-only Settings page. Secrets are never included.

use serde_json::{json, Value};

use crate::config::{Config, GcpAuth, SECURITY};
use crate::notify::Notifier;

const HIDDEN: &str = "***";

/// A URL with its password shown as ***. The query is dropped, as it can hold secrets too.
fn masked(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(mut u) if u.host_str().is_some() => {
            if u.password().is_some() {
                let _ = u.set_password(Some(HIDDEN));
            }
            u.set_query(None);
            u.to_string()
        }
        _ => "set, hidden".into(),
    }
}

fn or_not_set(value: Option<String>) -> String {
    value.unwrap_or_else(|| "Not set".into())
}

fn row(label: &str, key: &str, value: impl Into<String>, default: bool) -> Value {
    json!({ "label": label, "key": key, "value": value.into(), "isDefault": default })
}

/// Where in config.yaml a librdkafka property is set.
fn property_key(property: &str) -> String {
    match SECURITY.iter().find(|s| s.1 == property) {
        Some((key, _)) => format!("cluster.security.{key}"),
        None => "cluster.properties".into(),
    }
}

pub fn describe(cfg: &Config, notifier: &Notifier, addr: &str, flexi: bool) -> Value {
    let hidden = |v: &Option<String>| or_not_set(v.as_ref().map(|_| HIDDEN.into()));
    let mut server = vec![
        row("Mode", "server.mode", if flexi { "flexi" } else { "realtime" }, false),
        row("Listen address", "server.listen", addr, cfg.listen.is_none()),
        row("Config file", "KMAT_CONFIG", cfg.path.clone(), std::env::var("KMAT_CONFIG").is_err()),
        row("Sign-in", "sign_in.enabled", if cfg.login.is_some() { "Enabled" } else { "Disabled" }, cfg.login.is_none()),
    ];
    if let Some((username, _)) = &cfg.login {
        server.push(row("Username", "sign_in.username", username.clone(), false));
        server.push(row("Password", "sign_in.password", HIDDEN, false));
    }
    server.push(row("Refresh interval", "Built in", format!("{} seconds", crate::REFRESH_SECS), true));
    server.push(row("History kept", "Set by mode", if flexi { "30 days" } else { "24 hours" }, true));
    let channels = vec![
        row("SMTP server", "email.smtp_url", or_not_set(cfg.smtp_url.as_deref().map(masked)), cfg.smtp_url.is_none()),
        row("SMTP username", "email.username", or_not_set(cfg.smtp_username.clone()), cfg.smtp_username.is_none()),
        row("SMTP password", "email.password", hidden(&cfg.smtp_password), cfg.smtp_password.is_none()),
        row("Email sender", "email.from", or_not_set(cfg.email_from.clone()), cfg.email_from.is_none()),
        row("Webex bot token", "webex.bot_token", hidden(&cfg.webex_bot_token), cfg.webex_bot_token.is_none()),
    ];
    let mut groups = vec![json!({ "title": "Server", "rows": server })];
    if let Some(db) = &cfg.database {
        let rows = vec![
            row("Server", "database.host", format!("{}:{}", db.host, db.port), false),
            row("Database", "database.name", db.name.clone(), false),
            row("Username", "database.username", db.username.clone(), false),
            row("Password", "database.password", hidden(&db.password), db.password.is_none()),
            row("Encryption", "database.ssl_mode", db.ssl_mode.clone(), db.ssl_mode == "prefer"),
        ];
        groups.push(json!({ "title": "Database", "rows": rows }));
    }
    groups.push(json!({ "title": "Alert channels", "rows": channels }));
    for c in &cfg.clusters {
        let mut rows = vec![
            row("Type", "cluster.type", c.kind.clone(), false),
            row("Environment", "cluster.environment", c.environment.clone(), false),
            row("Bootstrap servers", "cluster.bootstrap_servers", if c.bootstrap.is_empty() { "None" } else { &c.bootstrap }, false),
            row("Schema registry", "cluster.schema_registry_url", c.schema_registry.as_deref().map(masked).unwrap_or_else(|| "Not set".into()), c.schema_registry.is_none()),
        ];
        rows.push(row("Publish messages", "cluster.allow_publish", if c.allow_publish { "Enabled" } else { "Disabled" }, !c.allow_publish));
        match c.gcp.as_ref().map(|g| &g.auth) {
            Some(GcpAuth::WorkloadIdentity { service_account }) => {
                rows.push(row("Google sign-in", "cluster.gcp.auth", "workload_identity", false));
                rows.push(row("Service account", "cluster.gcp.service_account", service_account.clone().unwrap_or_else(|| "Found automatically".into()), service_account.is_none()));
            }
            Some(GcpAuth::ServiceAccountKey { file }) => {
                rows.push(row("Google sign-in", "cluster.gcp.auth", "service_account_key", false));
                rows.push(row("Key file", "cluster.gcp.credentials_file", file.clone(), false));
            }
            None => {}
        }
        for (k, v) in &c.properties {
            // Only values known to be harmless are shown.
            let safe = ["security.protocol", "sasl.mechanisms", "sasl.mechanism", "sasl.username", "client.id", "ssl.ca.location"].contains(&k.as_str());
            rows.push(row(k, &property_key(k), if safe { v.as_str() } else { HIDDEN }, false));
        }
        groups.push(json!({ "title": format!("Cluster: {}", c.name), "rows": rows }));
    }
    json!({ "groups": groups, "emailReady": notifier.email_ready(), "webexReady": notifier.webex_ready() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passwords_are_shown_as_stars() {
        assert_eq!(masked("http://mat:s3cret@registry:8081/?password=x"), "http://mat:***@registry:8081/");
        assert_eq!(masked("smtp://relay.internal:25"), "smtp://relay.internal:25");
    }
}
