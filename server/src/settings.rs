//! What the server is running with, for the read-only Settings page. Secrets are never included.

use serde_json::{json, Value};

use crate::config::Config;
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

/// The configuration.json key a librdkafka property is set with.
fn property_key(property: &str) -> &'static str {
    match property {
        "security.protocol" => "KAFKA_SECURITY_PROTOCOL",
        "sasl.mechanisms" => "KAFKA_SASL_MECHANISM",
        "sasl.username" => "KAFKA_SASL_USERNAME",
        "sasl.password" => "KAFKA_SASL_PASSWORD",
        "ssl.ca.location" => "KAFKA_SSL_CA_LOCATION",
        _ => "KAFKA_PROPERTIES",
    }
}

pub fn describe(cfg: &Config, notifier: &Notifier, addr: &str, flexi: bool) -> Value {
    let path_set = std::env::var("KMAT_CONFIG").is_ok();
    let file = if cfg.file_found { cfg.path.clone() } else { format!("{} (not found)", cfg.path) };
    let server = vec![
        row("Mode", "KMAT_MODE", if flexi { "flexi" } else { "realtime" }, cfg.mode.is_none()),
        row("Listen address", "KMAT_LISTEN", addr, cfg.listen.is_none()),
        row("Database", "KMAT_DATABASE_URL", cfg.database_url.as_deref().map(masked).unwrap_or_else(|| "Not set".into()), cfg.database_url.is_none()),
        row("Config file", "KMAT_CONFIG", file, !path_set),
        row("Sign-in", "KMAT_LOGIN", if cfg.login { "Enabled" } else { "Disabled" }, !cfg.login),
        row("Username", "KMAT_USERNAME", or_not_set(cfg.username.clone()), cfg.username.is_none()),
        row("Password", "KMAT_PASSWORD", or_not_set(cfg.password.as_ref().map(|_| HIDDEN.into())), cfg.password.is_none()),
        row("Refresh interval", "Built in", format!("{} seconds", crate::REFRESH_SECS), true),
        row("History kept", "Set by mode", if flexi { "30 days" } else { "24 hours" }, true),
    ];
    let channels = vec![
        row("SMTP server", "KMAT_SMTP_URL", or_not_set(cfg.smtp_url.as_deref().map(masked)), cfg.smtp_url.is_none()),
        row("SMTP username", "KMAT_SMTP_USERNAME", or_not_set(cfg.smtp_username.clone()), cfg.smtp_username.is_none()),
        row("SMTP password", "KMAT_SMTP_PASSWORD", or_not_set(cfg.smtp_password.as_ref().map(|_| HIDDEN.into())), cfg.smtp_password.is_none()),
        row("Email sender", "KMAT_EMAIL_FROM", or_not_set(cfg.email_from.clone()), cfg.email_from.is_none()),
        row("Webex bot token", "KMAT_WEBEX_BOT_TOKEN", or_not_set(cfg.webex_bot_token.as_ref().map(|_| HIDDEN.into())), cfg.webex_bot_token.is_none()),
    ];
    let mut groups = vec![json!({ "title": "Server", "rows": server }), json!({ "title": "Alert channels", "rows": channels })];
    for c in &cfg.clusters {
        let mut rows = vec![
            row("Type", "KAFKA_CLUSTER_TYPE", c.kind.clone(), false),
            row("Environment", "KAFKA_CLUSTER_ENVIRONMENT", c.environment.clone(), false),
            row("Bootstrap servers", "KAFKA_BOOTSTRAP_URL", if c.bootstrap.is_empty() { "None" } else { &c.bootstrap }, false),
            row("Schema registry", "KAFKA_SCHEMA_REGISTRY_URL", c.schema_registry.as_deref().map(masked).unwrap_or_else(|| "Not set".into()), c.schema_registry.is_none()),
        ];
        for (k, v) in &c.properties {
            // Only values known to be harmless are shown.
            let safe = ["security.protocol", "sasl.mechanisms", "sasl.mechanism", "sasl.username", "client.id", "ssl.ca.location"].contains(&k.as_str());
            rows.push(row(k, property_key(k), if safe { v.as_str() } else { HIDDEN }, false));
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
        assert_eq!(masked("postgres://mat:s3cret@db:5432/k?password=x"), "postgres://mat:***@db:5432/k");
        assert_eq!(masked("postgres://mat@db/k"), "postgres://mat@db/k");
    }
}
