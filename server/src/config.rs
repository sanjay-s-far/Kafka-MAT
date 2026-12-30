//! Every setting comes from one file, `config.yaml`. `docs/configuration-cheat-sheet.md` explains each key.
//! A value written as `env:NAME` is read from the environment variable NAME, which keeps secrets out of the file.

use std::collections::{BTreeMap, HashSet};

use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_yaml_ng::Value;

pub const DEFAULT_PATH: &str = "config.yaml";

pub struct Config {
    /// The file the settings were read from.
    pub path: String,
    pub listen: Option<String>,
    /// PostgreSQL. Set in Flexi mode, absent in Realtime mode.
    pub database: Option<Database>,
    /// Set when sign-in is enabled.
    pub login: Option<(String, String)>,
    pub smtp_url: Option<String>,
    pub smtp_username: Option<String>,
    pub smtp_password: Option<String>,
    pub email_from: Option<String>,
    /// Access token of the Webex bot that sends alerts.
    pub webex_bot_token: Option<String>,
    pub clusters: Vec<ClusterConfig>,
}

#[derive(Debug)]
pub struct Database {
    pub host: String,
    pub port: u16,
    pub name: String,
    pub username: String,
    pub password: Option<String>,
    pub ssl_mode: String,
    pub ssl_root_certificate: Option<String>,
}

#[derive(Clone, Default)]
pub struct ClusterConfig {
    pub id: String,
    pub name: String,
    pub environment: String,
    /// apache | confluent | gcp | compatible | demo
    pub kind: String,
    pub bootstrap: String,
    pub schema_registry: Option<String>,
    /// May messages be published from the UI? Always true for the type demo.
    pub allow_publish: bool,
    /// Set for the type gcp.
    pub gcp: Option<GcpConfig>,
    /// librdkafka properties, including those from the named `security` keys.
    pub properties: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct GcpConfig {
    pub auth: GcpAuth,
}

#[derive(Clone, Debug)]
pub enum GcpAuth {
    /// The service account of the pod or machine. The email is found automatically unless given.
    WorkloadIdentity { service_account: Option<String> },
    /// The JSON key file of a service account.
    ServiceAccountKey { file: String },
}

type Env<'e> = &'e dyn Fn(&str) -> Option<String>;

/// The file as written. Unknown and repeated keys are errors, so a typing mistake is never ignored.
/// Every section and value is optional here, because an empty one means "not set".
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    server: Option<RawServer>,
    database: Option<RawDatabase>,
    sign_in: Option<RawSignIn>,
    email: Option<RawEmail>,
    webex: Option<RawWebex>,
    clusters: Option<Vec<RawCluster>>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawServer {
    mode: Option<String>,
    listen: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawDatabase {
    host: Option<String>,
    port: Option<u16>,
    name: Option<String>,
    username: Option<String>,
    password: Option<String>,
    ssl_mode: Option<String>,
    ssl_root_certificate: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawSignIn {
    enabled: Option<bool>,
    username: Option<String>,
    password: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawEmail {
    smtp_url: Option<String>,
    username: Option<String>,
    password: Option<String>,
    from: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawWebex {
    bot_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCluster {
    id: Option<String>,
    name: Option<String>,
    environment: Option<String>,
    r#type: Option<String>,
    bootstrap_servers: Option<String>,
    schema_registry_url: Option<String>,
    allow_publish: Option<bool>,
    security: Option<RawSecurity>,
    gcp: Option<RawGcp>,
    properties: Option<BTreeMap<String, Value>>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawSecurity {
    protocol: Option<String>,
    sasl_mechanism: Option<String>,
    sasl_username: Option<String>,
    sasl_password: Option<String>,
    ca_certificate: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawGcp {
    auth: Option<String>,
    credentials_file: Option<String>,
    service_account: Option<String>,
}

/// Resolves an `env:NAME` reference. Empty means "not set".
fn value(raw: Option<String>, key: &str, env: Env) -> Result<Option<String>> {
    let Some(text) = raw else { return Ok(None) };
    let text = match text.trim().strip_prefix("env:") {
        Some(name) => env(name).with_context(|| format!("environment variable {name} is not set (used by {key})"))?,
        None => text.trim().to_string(),
    };
    Ok(Some(text).filter(|t| !t.is_empty()))
}

fn required(raw: Option<String>, key: &str, env: Env) -> Result<String> {
    value(raw, key, env)?.with_context(|| format!("{key} is required"))
}

impl Config {
    pub fn flexi(&self) -> bool {
        self.database.is_some()
    }

    pub fn load() -> Result<Self> {
        let path = std::env::var("KMAT_CONFIG").unwrap_or_else(|_| DEFAULT_PATH.into());
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("cannot read {path}. Every setting comes from this file; KMAT_CONFIG names another location"))?;
        Self::parse(path, &text, &|name| std::env::var(name).ok())
    }

    fn parse(path: String, text: &str, env: Env) -> Result<Self> {
        // Earlier versions took these from the environment. Ignoring them would leave a protected server open.
        for old in ["KMAT_BASIC_AUTH", "KMAT_LOGIN"] {
            ensure!(env(old).is_none_or(|v| v.is_empty()), "{old} is no longer read: set sign_in.enabled in {path} and unset the variable");
        }
        let problem = format!("cannot use {path}");
        serde_yaml_ng::from_str(text).map_err(Into::into).and_then(|raw| Self::read(path, raw, env)).context(problem)
    }

    fn read(path: String, raw: RawConfig, env: Env) -> Result<Self> {
        let server = raw.server.unwrap_or_default();
        let db = raw.database.unwrap_or_default();
        let database = match required(server.mode, "server.mode", env)?.as_str() {
            // The section may stay filled in, so that a mode change is a one-word edit.
            "realtime" => None,
            "flexi" => Some(Database {
                host: required(db.host, "database.host", env)?,
                port: db.port.unwrap_or(5432),
                name: required(db.name, "database.name", env)?,
                username: required(db.username, "database.username", env)?,
                password: value(db.password, "database.password", env)?,
                ssl_mode: match value(db.ssl_mode, "database.ssl_mode", env)?.unwrap_or_else(|| "prefer".into()) {
                    m if ["disable", "prefer", "require", "verify-ca", "verify-full"].contains(&m.as_str()) => m,
                    m => bail!("database.ssl_mode must be disable, prefer, require, verify-ca or verify-full, got \"{m}\""),
                },
                ssl_root_certificate: value(db.ssl_root_certificate, "database.ssl_root_certificate", env)?,
            }),
            other => bail!("server.mode must be \"flexi\" or \"realtime\", got \"{other}\""),
        };

        let sign_in = raw.sign_in.unwrap_or_default();
        let login = if sign_in.enabled.unwrap_or(false) {
            Some((required(sign_in.username, "sign_in.username", env)?, required(sign_in.password, "sign_in.password", env)?))
        } else {
            None
        };

        let mut clusters = Vec::new();
        let mut ids = HashSet::new();
        for (i, c) in raw.clusters.unwrap_or_default().into_iter().enumerate() {
            let c = cluster(i + 1, c, env)?;
            ensure!(ids.insert(c.id.clone()), "two clusters have the id \"{}\"", c.id);
            clusters.push(c);
        }
        ensure!(!clusters.is_empty(), "clusters needs at least one entry");

        let email = raw.email.unwrap_or_default();
        Ok(Config {
            path,
            listen: value(server.listen, "server.listen", env)?,
            database,
            login,
            smtp_url: value(email.smtp_url, "email.smtp_url", env)?,
            smtp_username: value(email.username, "email.username", env)?,
            smtp_password: value(email.password, "email.password", env)?,
            email_from: value(email.from, "email.from", env)?,
            webex_bot_token: value(raw.webex.unwrap_or_default().bot_token, "webex.bot_token", env)?,
            clusters,
        })
    }
}

fn cluster(number: usize, c: RawCluster, env: Env) -> Result<ClusterConfig> {
    let id = required(c.id, &format!("id of cluster {number}"), env)?;
    let key = |name: &str| format!("{name} of cluster {id}");
    let kind = required(c.r#type, &key("type"), env)?;
    ensure!(
        ["apache", "confluent", "gcp", "compatible", "demo"].contains(&kind.as_str()),
        "{} must be apache, confluent, gcp, compatible or demo, got \"{kind}\"",
        key("type")
    );
    let bootstrap = value(c.bootstrap_servers, &key("bootstrap_servers"), env)?;
    ensure!(kind == "demo" || bootstrap.is_some(), "{} is required", key("bootstrap_servers"));

    let g = c.gcp.unwrap_or_default();
    let auth = value(g.auth, &key("gcp.auth"), env)?;
    let file = value(g.credentials_file, &key("gcp.credentials_file"), env)?;
    let service_account = value(g.service_account, &key("gcp.service_account"), env)?;
    // Values that would have no effect are errors, so nobody believes they are in use.
    let gcp = if kind == "gcp" {
        let auth = match auth.as_deref() {
            None | Some("workload_identity") => {
                ensure!(file.is_none(), "{} is used only when gcp.auth is service_account_key", key("gcp.credentials_file"));
                GcpAuth::WorkloadIdentity { service_account }
            }
            Some("service_account_key") => {
                ensure!(service_account.is_none(), "{} is used only when gcp.auth is workload_identity", key("gcp.service_account"));
                GcpAuth::ServiceAccountKey { file: file.with_context(|| format!("{} is required", key("gcp.credentials_file")))? }
            }
            Some(other) => bail!("{} must be workload_identity or service_account_key, got \"{other}\"", key("gcp.auth")),
        };
        Some(GcpConfig { auth })
    } else {
        ensure!(auth.is_none() && file.is_none() && service_account.is_none(), "cluster {id} has gcp settings, but its type is {kind}");
        None
    };

    let mut properties = BTreeMap::new();
    for (name, v) in c.properties.unwrap_or_default() {
        // Written as in librdkafka's own documentation, so true and 5000 need no quotes.
        let text = match v {
            Value::Null => None,
            Value::String(s) => Some(s),
            Value::Bool(b) => Some(b.to_string()),
            Value::Number(n) => Some(n.to_string()),
            _ => bail!("property {name} of cluster {id} must be a single value"),
        };
        if let Some(v) = value(text, &key(&format!("property {name}")), env)? {
            properties.insert(name, v);
        }
    }
    let s = c.security.unwrap_or_default();
    for ((name, property), v) in SECURITY.into_iter().zip([s.protocol, s.sasl_mechanism, s.sasl_username, s.sasl_password, s.ca_certificate]) {
        if let Some(v) = value(v, &key(&format!("security.{name}")), env)? {
            properties.insert(property.into(), v);
        }
    }
    Ok(ClusterConfig {
        name: value(c.name, &key("name"), env)?.unwrap_or_else(|| id.clone()),
        environment: value(c.environment, &key("environment"), env)?.unwrap_or_default(),
        bootstrap: bootstrap.unwrap_or_default(),
        schema_registry: value(c.schema_registry_url, &key("schema_registry_url"), env)?,
        allow_publish: kind == "demo" || c.allow_publish.unwrap_or(false),
        gcp,
        properties,
        kind,
        id,
    })
}

/// Keys of `security`, in the order of `RawSecurity`, and the librdkafka properties they set.
pub const SECURITY: [(&str, &str); 5] = [
    ("protocol", "security.protocol"),
    ("sasl_mechanism", "sasl.mechanisms"),
    ("sasl_username", "sasl.username"),
    ("sasl_password", "sasl.password"),
    ("ca_certificate", "ssl.ca.location"),
];

#[cfg(test)]
mod tests {
    use super::*;

    const DEMO: &str = "clusters: [{id: demo, type: demo}]\n";
    const REALTIME: &str = "server: {mode: realtime}\n";

    fn load(text: &str, vars: &[(&str, &str)]) -> Result<Config> {
        Config::parse("test.yaml".into(), text, &|name| vars.iter().find(|v| v.0 == name).map(|v| v.1.to_string()))
    }

    fn error(text: &str) -> String {
        format!("{:#}", load(text, &[]).err().expect("an error"))
    }

    #[test]
    fn the_shipped_file_starts_the_demo_in_flexi_mode() {
        let c = load(include_str!("../../config.yaml"), &[("KMAT_DB_PASSWORD", "p@ss/word")]).unwrap();
        let db = c.database.as_ref().unwrap();
        assert_eq!((db.host.as_str(), db.port, db.password.as_deref()), ("postgres", 5432, Some("p@ss/word")));
        assert_eq!((c.clusters.len(), c.clusters[0].kind.as_str()), (1, "demo"));
        assert!(c.login.is_none());
    }

    #[test]
    fn a_cluster_is_read_in_full() {
        let text = format!(
            "{REALTIME}clusters:
  - id: prod
    name: R&D
    type: confluent
    bootstrap_servers: a:9092,b:9092
    security:
      protocol: SASL_SSL
      sasl_mechanism: PLAIN
      sasl_username: user
      sasl_password: env:PASS
      ca_certificate: /ca.pem
    properties:
      socket.keepalive.enable: true
      socket.timeout.ms: 5000
"
        );
        let c = load(&text, &[("PASS", "s3")]).unwrap();
        let c = &c.clusters[0];
        assert_eq!((c.name.as_str(), c.bootstrap.as_str()), ("R&D", "a:9092,b:9092"));
        let expected = [
            ("sasl.mechanisms", "PLAIN"),
            ("sasl.password", "s3"),
            ("sasl.username", "user"),
            ("security.protocol", "SASL_SSL"),
            ("socket.keepalive.enable", "true"),
            ("socket.timeout.ms", "5000"),
            ("ssl.ca.location", "/ca.pem"),
        ];
        assert_eq!(c.properties, expected.map(|(k, v)| (k.to_string(), v.to_string())).into());
    }

    #[test]
    fn publishing_is_off_unless_allowed() {
        let allowed = |kind: &str, rest: &str| {
            let text = format!("{REALTIME}clusters: [{{id: a, type: {kind}, bootstrap_servers: b:9092{rest}}}]");
            load(&text, &[]).unwrap().clusters[0].allow_publish
        };
        assert!(!allowed("apache", "") && !allowed("apache", ", allow_publish: "));
        assert!(allowed("apache", ", allow_publish: true"));
        // The demo has no Kafka behind it.
        assert!(allowed("demo", ", allow_publish: false"));
    }

    #[test]
    fn mode_decides_whether_the_database_is_used() {
        let db = "database: {host: db, name: k, username: u, password: \"env:P\"}\n";
        // Realtime mode does not need the secret of a database it will not open.
        assert!(!load(&format!("{REALTIME}{db}{DEMO}"), &[]).unwrap().flexi());
        let flexi = format!("server: {{mode: flexi}}\n{db}{DEMO}");
        assert!(load(&flexi, &[("P", "x")]).unwrap().flexi());
        assert!(error(&flexi).contains("variable P is not set (used by database.password)"));
        assert!(error(&format!("server: {{mode: flexi}}\n{DEMO}")).contains("database.host is required"));
        assert!(error(DEMO).contains("server.mode is required"));
        assert!(error(&format!("server: {{mode: fast}}\n{DEMO}")).contains("server.mode must be"));
    }

    #[test]
    fn sign_in_needs_both_values_and_is_never_dropped_silently() {
        let on = |rest: &str| format!("{REALTIME}{DEMO}sign_in: {{enabled: true, username: a{rest}}}\n");
        assert!(load(&on(", password: b"), &[]).unwrap().login.is_some());
        assert!(error(&on("")).contains("sign_in.password is required"));
        assert!(load(&on(", password: \"env:P\""), &[("P", "")]).is_err());
        assert!(load(&format!("{REALTIME}{DEMO}sign_in: {{enabled: yes}}\n"), &[]).is_err());
        assert!(load(&format!("{REALTIME}{DEMO}"), &[("KMAT_LOGIN", "enabled")]).is_err());
    }

    #[test]
    fn google_sign_in_is_one_of_two_ways() {
        let gcp = |kind: &str, rest: &str| format!("{REALTIME}clusters: [{{id: g, type: {kind}, bootstrap_servers: b:9092, gcp: {{{rest}}}}}]");
        let auth = |rest: &str| load(&gcp("gcp", rest), &[]).unwrap().clusters.remove(0).gcp.unwrap().auth;
        assert!(matches!(auth(""), GcpAuth::WorkloadIdentity { service_account: None }));
        assert!(matches!(auth("auth: workload_identity, service_account: a@b"), GcpAuth::WorkloadIdentity { service_account: Some(_) }));
        assert!(matches!(auth("auth: service_account_key, credentials_file: /k.json"), GcpAuth::ServiceAccountKey { file } if file == "/k.json"));
        assert!(error(&gcp("gcp", "auth: service_account_key")).contains("credentials_file of cluster g is required"));
        assert!(error(&gcp("gcp", "credentials_file: /k.json")).contains("only when gcp.auth is service_account_key"));
        assert!(error(&gcp("gcp", "auth: token")).contains("must be workload_identity or service_account_key"));
        assert!(error(&gcp("apache", "auth: workload_identity")).contains("its type is apache"));
    }

    #[test]
    fn mistakes_are_reported() {
        let typo = error(&format!("{DEMO}server:\n  mod: flexi\n"));
        assert!(typo.contains("unknown field `mod`") && typo.contains("line 3"), "{typo}");
        assert!(error(&format!("{DEMO}server:\n  mode: flexi\n  mode: realtime\n")).contains("duplicate"));
        assert!(error(REALTIME).contains("at least one"));
        assert!(error(&format!("{REALTIME}clusters: [{{id: a, type: gcp}}]")).contains("bootstrap_servers of cluster a is required"));
        assert!(error(&format!("{REALTIME}clusters: [{{id: a, type: demo}}, {{id: a, type: demo}}]")).contains("two clusters"));
    }
}
