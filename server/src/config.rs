//! Settings come from `configuration.json`. An environment variable with the same name as a key
//! wins over the file. See `docs/configuration.md`.

use std::collections::{BTreeMap, HashSet};

use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;

pub const DEFAULT_PATH: &str = "configuration.json";

/// One list of names drives the file's keys, the environment overrides and the `env:` references.
macro_rules! keys {
    ($name:ident { $($field:ident = $key:literal),+ $(,)? } $($extra:tt)*) => {
        #[derive(Deserialize, Default)]
        #[serde(deny_unknown_fields)]
        struct $name {
            $(#[serde(default, rename = $key)] $field: Option<String>,)+
            $($extra)*
        }

        impl $name {
            /// Resolves `env:` references, then lets `env` override. Empty text means "not set".
            fn resolve(&mut self, env: &dyn Fn(&str) -> Option<String>, overridable: bool) -> Result<()> {
                $(
                    if let Some(v) = overridable.then(|| env($key)).flatten().filter(|v| !v.is_empty()) {
                        self.$field = Some(v);
                    } else if let Some(name) = self.$field.as_deref().and_then(|v| v.strip_prefix("env:")) {
                        self.$field = Some(env(name).with_context(|| format!("environment variable {name} is not set (used by {})", $key))?);
                    }
                    self.$field = self.$field.take().filter(|v| !v.is_empty());
                )+
                Ok(())
            }
        }
    };
}

keys!(RawCluster {
    id = "KAFKA_CLUSTER_ID",
    name = "KAFKA_CLUSTER_NAME",
    environment = "KAFKA_CLUSTER_ENVIRONMENT",
    kind = "KAFKA_CLUSTER_TYPE",
    bootstrap = "KAFKA_BOOTSTRAP_URL",
    schema_registry = "KAFKA_SCHEMA_REGISTRY_URL",
    security_protocol = "KAFKA_SECURITY_PROTOCOL",
    sasl_mechanism = "KAFKA_SASL_MECHANISM",
    sasl_username = "KAFKA_SASL_USERNAME",
    sasl_password = "KAFKA_SASL_PASSWORD",
    ssl_ca_location = "KAFKA_SSL_CA_LOCATION",
    gcp_principal = "KAFKA_GCP_AUTH_PRINCIPAL",
} #[serde(default, rename = "KAFKA_PROPERTIES")] properties: BTreeMap<String, String>,);

keys!(RawConfig {
    listen = "KMAT_LISTEN",
    mode = "KMAT_MODE",
    database_url = "KMAT_DATABASE_URL",
    login = "KMAT_LOGIN",
    username = "KMAT_USERNAME",
    password = "KMAT_PASSWORD",
    smtp_url = "KMAT_SMTP_URL",
    smtp_username = "KMAT_SMTP_USERNAME",
    smtp_password = "KMAT_SMTP_PASSWORD",
    email_from = "KMAT_EMAIL_FROM",
    webex_bot_token = "KMAT_WEBEX_BOT_TOKEN",
} #[serde(default, rename = "KAFKA_CLUSTERS")] clusters: Vec<RawCluster>,);

pub struct Config {
    /// The file that was asked for, and whether it was there.
    pub path: String,
    pub file_found: bool,
    pub listen: Option<String>,
    /// "flexi" or "realtime". Unset means flexi with a database URL, otherwise realtime.
    pub mode: Option<String>,
    /// postgres://user:password@host:5432/database, used by Flexi mode.
    pub database_url: Option<String>,
    /// KMAT_LOGIN is "enabled". The username and password are then both set.
    pub login: bool,
    pub username: Option<String>,
    pub password: Option<String>,
    pub smtp_url: Option<String>,
    pub smtp_username: Option<String>,
    pub smtp_password: Option<String>,
    pub email_from: Option<String>,
    /// Access token of the Webex bot that sends alerts.
    pub webex_bot_token: Option<String>,
    pub clusters: Vec<ClusterConfig>,
}

#[derive(Clone)]
pub struct ClusterConfig {
    pub id: String,
    pub name: String,
    pub environment: String,
    /// apache | confluent | gcp | compatible | demo
    pub kind: String,
    pub bootstrap: String,
    pub schema_registry: Option<String>,
    pub gcp_principal: Option<String>,
    /// librdkafka properties, including those from the named KAFKA_SASL_* and similar keys.
    pub properties: BTreeMap<String, String>,
}

impl Config {
    pub fn flexi(&self) -> bool {
        self.mode.as_deref() != Some("realtime") && self.database_url.is_some()
    }

    pub fn load() -> Result<Self> {
        let path = std::env::var("KMAT_CONFIG").unwrap_or_else(|_| DEFAULT_PATH.into());
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => Some(text),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e).with_context(|| format!("cannot read {path}")),
        };
        Self::parse(path, text.as_deref(), &|name| std::env::var(name).ok())
    }

    fn parse(path: String, text: Option<&str>, env: &dyn Fn(&str) -> Option<String>) -> Result<Self> {
        let mut raw: RawConfig = match text {
            Some(text) => serde_json::from_str(text).with_context(|| format!("cannot parse {path}"))?,
            None => RawConfig::default(),
        };
        raw.resolve(env, true)?;
        if let Some(m) = &raw.mode {
            if m != "flexi" && m != "realtime" {
                bail!("KMAT_MODE must be \"flexi\" or \"realtime\", got \"{m}\"");
            }
        }
        if raw.mode.as_deref() == Some("flexi") && raw.database_url.is_none() {
            bail!("Flexi mode needs PostgreSQL: set KMAT_DATABASE_URL, or set KMAT_MODE to \"realtime\"");
        }
        // Ignoring the old setting would leave a protected server open.
        if env("KMAT_BASIC_AUTH").is_some_and(|v| !v.is_empty()) {
            bail!("KMAT_BASIC_AUTH was replaced: set KMAT_LOGIN=enabled, KMAT_USERNAME and KMAT_PASSWORD");
        }
        let login = match raw.login.as_deref() {
            None | Some("disabled") => false,
            Some("enabled") => true,
            Some(other) => bail!("KMAT_LOGIN must be \"enabled\" or \"disabled\", got \"{other}\""),
        };
        if login && (raw.username.is_none() || raw.password.is_none()) {
            bail!("KMAT_LOGIN is enabled, so set both KMAT_USERNAME and KMAT_PASSWORD");
        }
        // With no cluster in the file, KAFKA_* variables can still describe one.
        if raw.clusters.is_empty() {
            raw.clusters.push(RawCluster::default());
        }

        let mut clusters = Vec::new();
        let mut ids = HashSet::new();
        for (i, mut c) in raw.clusters.into_iter().enumerate() {
            // Plain KAFKA_* variables describe the first cluster only. Others use "env:NAME".
            c.resolve(env, i == 0)?;
            for v in c.properties.values_mut() {
                if let Some(name) = v.strip_prefix("env:") {
                    *v = env(name).with_context(|| format!("environment variable {name} is not set (used by KAFKA_PROPERTIES)"))?;
                }
            }
            let kind = c.kind.unwrap_or_else(|| if c.bootstrap.is_some() { "apache" } else { "demo" }.into());
            ensure!(
                ["apache", "confluent", "gcp", "compatible", "demo"].contains(&kind.as_str()),
                "KAFKA_CLUSTER_TYPE must be apache, confluent, gcp, compatible or demo, got \"{kind}\""
            );
            let demo = kind == "demo";
            let id = c.id.unwrap_or_else(|| match (demo, i) {
                (true, 0) => "demo".into(),
                (false, 0) => "local".into(),
                _ => format!("cluster-{}", i + 1),
            });
            ensure!(ids.insert(id.clone()), "two clusters have the KAFKA_CLUSTER_ID \"{id}\"");
            ensure!(demo || c.bootstrap.is_some(), "cluster {id}: KAFKA_BOOTSTRAP_URL is required");
            let mut properties = c.properties;
            for (key, value) in [
                ("security.protocol", c.security_protocol),
                ("sasl.mechanisms", c.sasl_mechanism),
                ("sasl.username", c.sasl_username),
                ("sasl.password", c.sasl_password),
                ("ssl.ca.location", c.ssl_ca_location),
            ] {
                if let Some(value) = value {
                    properties.insert(key.into(), value);
                }
            }
            clusters.push(ClusterConfig {
                name: c.name.unwrap_or_else(|| if demo { "Demo shop cluster".into() } else { id.clone() }),
                environment: c.environment.unwrap_or_else(|| if demo { "demo".into() } else { String::new() }),
                bootstrap: c.bootstrap.unwrap_or_default(),
                schema_registry: c.schema_registry,
                gcp_principal: c.gcp_principal,
                properties,
                kind,
                id,
            });
        }

        Ok(Config {
            file_found: text.is_some(),
            path,
            listen: raw.listen,
            mode: raw.mode,
            database_url: raw.database_url,
            login,
            username: raw.username,
            password: raw.password,
            smtp_url: raw.smtp_url,
            smtp_username: raw.smtp_username,
            smtp_password: raw.smtp_password,
            email_from: raw.email_from,
            webex_bot_token: raw.webex_bot_token,
            clusters,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(text: Option<&str>, vars: &[(&str, &str)]) -> Result<Config> {
        Config::parse("test.json".into(), text, &|name| vars.iter().find(|v| v.0 == name).map(|v| v.1.to_string()))
    }

    fn error(text: &str) -> String {
        format!("{:#}", load(Some(text), &[]).err().expect("an error"))
    }

    #[test]
    fn nothing_set_gives_the_demo_cluster() {
        for text in [None, Some("{}"), Some(include_str!("../../configuration.json"))] {
            let c = load(text, &[]).unwrap();
            assert_eq!(c.clusters.len(), 1);
            assert_eq!((c.clusters[0].id.as_str(), c.clusters[0].kind.as_str()), ("demo", "demo"));
        }
    }

    #[test]
    fn environment_wins_over_the_file_for_the_first_cluster_only() {
        let text = r#"{"KMAT_MODE": "flexi", "KMAT_DATABASE_URL": "postgres://db", "KAFKA_CLUSTERS": [
            {"KAFKA_CLUSTER_NAME": "one", "KAFKA_BOOTSTRAP_URL": "a:9092", "KAFKA_SASL_PASSWORD": "env:PASS"},
            {"KAFKA_CLUSTER_NAME": "two", "KAFKA_BOOTSTRAP_URL": "b:9092"}]}"#;
        let c = load(Some(text), &[("KMAT_MODE", "realtime"), ("KAFKA_BOOTSTRAP_URL", "c:9092"), ("PASS", "s3")]).unwrap();
        assert_eq!(c.mode.as_deref(), Some("realtime"));
        assert_eq!(c.clusters[0].bootstrap, "c:9092");
        assert_eq!(c.clusters[0].properties["sasl.password"], "s3");
        assert_eq!(c.clusters[1].bootstrap, "b:9092");
        assert_eq!(c.clusters[1].id, "cluster-2");
    }

    #[test]
    fn environment_alone_describes_a_cluster() {
        let c = load(None, &[("KAFKA_BOOTSTRAP_URL", "a:9092"), ("KAFKA_CLUSTER_NAME", "Orders")]).unwrap();
        assert_eq!((c.clusters[0].kind.as_str(), c.clusters[0].name.as_str()), ("apache", "Orders"));
    }

    #[test]
    fn mode_follows_the_database_url() {
        assert!(!load(None, &[]).unwrap().flexi());
        assert!(load(None, &[("KMAT_DATABASE_URL", "postgres://db")]).unwrap().flexi());
        assert!(!load(None, &[("KMAT_DATABASE_URL", "postgres://db"), ("KMAT_MODE", "realtime")]).unwrap().flexi());
        assert!(error(r#"{"KMAT_MODE": "flexi"}"#).contains("KMAT_DATABASE_URL"));
    }

    #[test]
    fn login_is_off_unless_enabled() {
        assert!(!load(None, &[]).unwrap().login);
        let c = load(None, &[("KMAT_LOGIN", "enabled"), ("KMAT_USERNAME", "admin"), ("KMAT_PASSWORD", "s3")]).unwrap();
        assert!(c.login);
        assert!(load(None, &[("KMAT_BASIC_AUTH", "a:b")]).is_err());
    }

    #[test]
    fn mistakes_are_reported() {
        assert!(error(r#"{"KAFKA_BOOTSTRAP": "a"}"#).contains("unknown field"));
        assert!(error(r#"{"KMAT_MODE": "fast"}"#).contains("KMAT_MODE"));
        assert!(error(r#"{"KAFKA_CLUSTERS": [{"KAFKA_CLUSTER_TYPE": "gcp"}]}"#).contains("KAFKA_BOOTSTRAP_URL"));
        assert!(error(r#"{"KMAT_PASSWORD": "env:MISSING"}"#).contains("MISSING"));
        assert!(error(r#"{"KMAT_LOGIN": "yes"}"#).contains("KMAT_LOGIN"));
        assert!(error(r#"{"KMAT_LOGIN": "enabled", "KMAT_USERNAME": "admin"}"#).contains("KMAT_PASSWORD"));
    }
}
