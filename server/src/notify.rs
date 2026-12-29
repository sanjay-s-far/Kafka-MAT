//! Alert delivery: email over SMTP, and Webex messages sent by a bot.

use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use lettre::message::header::ContentType;
use lettre::message::Mailbox;
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};
use serde::Serialize;

use crate::config::Config;
use crate::model::{AlertEvent, AlertRule};

const WEBEX_MESSAGES: &str = "https://webexapis.com/v1/messages";
pub const DEFAULT_SUBJECT: &str = "[{{severity}}] {{alert}} is {{state}}";
pub const DEFAULT_BODY: &str = "{{alert}} is {{state}} on {{cluster}}.\n\n{{metric}} {{target}} is {{value}} (limit {{condition}} {{threshold}}).\n\nTime: {{time}}";

#[derive(Serialize, Clone)]
pub struct Delivery {
    pub channel: &'static str,
    pub error: Option<String>,
}

pub struct Notifier {
    smtp: Option<(AsyncSmtpTransport<Tokio1Executor>, Mailbox)>,
    /// Access token of the Webex bot.
    webex_token: Option<String>,
    http: reqwest::Client,
}

fn utc(ts: i64) -> String {
    // Civil-from-days, so a date needs no extra dependency.
    let (days, secs) = (ts.div_euclid(86400), ts.rem_euclid(86400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02} UTC", secs / 3600, secs % 3600 / 60, secs % 60)
}

pub fn metric_label(metric: &str) -> &'static str {
    match metric {
        "group_lag" => "Total consumer lag",
        "partition_lag" => "Largest partition lag",
        "group_rate_out" => "Consumer throughput",
        "group_members" => "Consumer count",
        "topic_rate_in" => "Topic messages a second",
        "topic_bytes_in" => "Topic bytes a second",
        "under_replicated" => "Under-replicated partitions",
        "offline_partitions" => "Offline partitions",
        _ => "Metric",
    }
}

pub fn render(template: &str, rule: &AlertRule, event: &AlertEvent) -> String {
    let number = |v: f64| if v.fract() == 0.0 { format!("{v:.0}") } else { format!("{v:.1}") };
    let values = [
        ("alert", rule.name.clone()),
        ("cluster", event.cluster.clone()),
        ("severity", rule.severity.clone()),
        ("state", event.state.clone()),
        ("metric", metric_label(&rule.metric).to_string()),
        ("target", rule.target.clone()),
        ("value", number(event.value)),
        ("condition", if rule.op == "<" { "below" } else { "above" }.to_string()),
        ("threshold", number(rule.threshold)),
        ("time", utc(event.ts)),
    ];
    // One pass over the template, so text inside a value is never expanded again.
    let mut out = String::new();
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        let Some(len) = rest[start + 2..].find("}}") else { break };
        let name = &rest[start + 2..start + 2 + len];
        out.push_str(&rest[..start]);
        match values.iter().find(|v| v.0 == name.trim()) {
            Some(v) => out.push_str(&v.1),
            None => out.push_str(&rest[start..start + len + 4]),
        }
        rest = &rest[start + len + 4..];
    }
    out.push_str(rest);
    out
}

fn webex_request(http: &reqwest::Client, token: &str, room: &str, subject: &str, body: &str) -> reqwest::RequestBuilder {
    let message = serde_json::json!({ "roomId": room, "markdown": format!("**{subject}**\n\n{body}") });
    http.post(WEBEX_MESSAGES).bearer_auth(token.trim()).json(&message)
}

/// The SMTP username and password, which are settings of their own.
fn smtp_login(url: Option<&str>, username: Option<&str>, password: Option<&str>) -> Result<Option<Credentials>> {
    if let Some(u) = url.and_then(|u| reqwest::Url::parse(u).ok()) {
        ensure!(
            u.username().is_empty() && u.password().is_none(),
            "email.smtp_url must not hold a username or password: set email.username and email.password"
        );
    }
    Ok(match (username, password) {
        (None, None) => None,
        (Some(u), Some(p)) => {
            ensure!(url.is_some(), "email.username needs email.smtp_url");
            Some(Credentials::new(u.into(), p.into()))
        }
        _ => bail!("set both email.username and email.password, or neither"),
    })
}

impl Notifier {
    pub fn new(cfg: &Config) -> Result<Self> {
        let login = smtp_login(cfg.smtp_url.as_deref(), cfg.smtp_username.as_deref(), cfg.smtp_password.as_deref())?;
        let smtp = match cfg.smtp_url.as_deref() {
            Some(url) => {
                let from = cfg.email_from.as_deref().context("email.from is required with email.smtp_url")?;
                let mut transport = AsyncSmtpTransport::<Tokio1Executor>::from_url(url)
                    .context("email.smtp_url is not a valid SMTP URL")?
                    .timeout(Some(Duration::from_secs(10)));
                if let Some(login) = login {
                    transport = transport.credentials(login);
                }
                Some((transport.build(), from.parse().context("email.from is not a valid address")?))
            }
            None => None,
        };
        let webex_token = cfg.webex_bot_token.as_deref().filter(|t| !t.trim().is_empty()).map(str::to_string);
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self { smtp, webex_token, http })
    }

    pub fn email_ready(&self) -> bool {
        self.smtp.is_some()
    }

    pub fn webex_ready(&self) -> bool {
        self.webex_token.is_some()
    }

    async fn email(&self, to: &[String], subject: &str, body: &str) -> Result<()> {
        let (transport, from) = self.smtp.as_ref().context("email is not set up: set email.smtp_url in config.yaml")?;
        let mut msg = Message::builder()
            .from(from.clone())
            .subject(subject.replace(['\r', '\n'], " "))
            .header(ContentType::TEXT_PLAIN);
        for address in to {
            msg = msg.to(address.parse().with_context(|| format!("{address} is not a valid address"))?);
        }
        transport.send(msg.body(body.to_string())?).await?;
        Ok(())
    }

    async fn webex(&self, room: &str, subject: &str, body: &str) -> Result<()> {
        let token = self.webex_token.as_deref().context("Webex is not set up: set webex.bot_token in config.yaml")?;
        anyhow::ensure!(!room.is_empty(), "add a Webex Room ID to the alert");
        let res = webex_request(&self.http, token, room, subject, body).send().await.context("cannot reach Webex")?;
        match res.status().as_u16() {
            200..=299 => Ok(()),
            401 => anyhow::bail!("Webex rejected the bot token"),
            403 | 404 => anyhow::bail!("Webex cannot post to this room. Check the Room ID and that the bot is a member"),
            code => anyhow::bail!("Webex answered with status {code}"),
        }
    }

    pub async fn send(&self, rule: &AlertRule, event: &AlertEvent) -> Vec<Delivery> {
        let pick = |own: &str, default: &str| render(if own.trim().is_empty() { default } else { own }, rule, event);
        let subject = pick(&rule.subject, DEFAULT_SUBJECT);
        let body = pick(&rule.body, DEFAULT_BODY);
        let error = |r: Result<()>| r.err().map(|e| format!("{e:#}"));
        let mut out = Vec::new();
        if !rule.email_to.is_empty() {
            out.push(Delivery { channel: "Email", error: error(self.email(&rule.email_to, &subject, &body).await) });
        }
        if rule.webex {
            out.push(Delivery { channel: "Webex", error: error(self.webex(rule.webex_room_id.trim(), &subject, &body).await) });
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smtp_login_is_set_apart_from_the_url() {
        let url = Some("smtps://smtp.example.com:465");
        assert!(smtp_login(url, None, None).unwrap().is_none());
        assert!(smtp_login(url, Some("bot@example.com"), Some("p@ss")).unwrap().is_some());
        assert!(smtp_login(url, Some("bot"), None).is_err());
        assert!(smtp_login(None, Some("bot"), Some("p")).is_err());
        assert!(smtp_login(Some("smtps://bot:p@smtp.example.com"), None, None).is_err());
    }

    #[test]
    fn webex_message_goes_to_the_room_as_the_bot() {
        let req = webex_request(&reqwest::Client::new(), "secret", "ROOM", "Lag", "Behind").build().expect("request");
        assert_eq!(req.url().as_str(), WEBEX_MESSAGES);
        assert_eq!(req.headers()["authorization"], "Bearer secret");
        let body = req.body().and_then(|b| b.as_bytes()).expect("body");
        let json: serde_json::Value = serde_json::from_slice(body).expect("json");
        assert_eq!(json["roomId"], "ROOM");
        assert_eq!(json["markdown"], "**Lag**\n\nBehind");
    }
}
