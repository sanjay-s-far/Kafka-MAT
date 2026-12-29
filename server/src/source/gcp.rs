//! SASL/OAUTHBEARER tokens for Google Cloud Managed Service for Apache Kafka.
//! Token layout follows googleapis/managedkafka's local auth server.
//! The access token comes from the GKE / GCE metadata server (Workload Identity).

use std::error::Error;
use std::time::Duration;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use rdkafka::client::OAuthToken;
use serde_json::{json, Value};

use crate::now;

const METADATA: &str = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default";

fn metadata(client: &reqwest::blocking::Client, path: &str) -> Result<String, reqwest::Error> {
    client
        .get(format!("{METADATA}/{path}"))
        .header("Metadata-Flavor", "Google")
        .send()?
        .error_for_status()?
        .text()
}

pub fn token(principal: Option<&str>) -> Result<OAuthToken, Box<dyn Error>> {
    let principal = principal.map(str::to_owned);
    // The blocking client must not be built inside the async runtime, so use a plain thread.
    let (access, expires_in, email) = std::thread::spawn(move || -> Result<_, Box<dyn Error + Send + Sync>> {
        let client = reqwest::blocking::Client::builder().timeout(Duration::from_secs(5)).build()?;
        let body: Value = serde_json::from_str(&metadata(&client, "token")?)?;
        let access = body["access_token"].as_str().ok_or("metadata server returned no access_token")?.to_owned();
        let expires_in = body["expires_in"].as_i64().unwrap_or(300);
        let email = match principal.or_else(|| std::env::var("GOOGLE_MANAGED_KAFKA_AUTH_PRINCIPAL").ok()) {
            Some(v) if !v.is_empty() => v,
            _ => metadata(&client, "email")?.trim().to_owned(),
        };
        Ok((access, expires_in, email))
    })
    .join()
    .map_err(|_| "token thread panicked")?
    .map_err(|e| -> Box<dyn Error> { e })?;

    let iat = now();
    let exp = iat + expires_in;
    let part = |s: String| URL_SAFE_NO_PAD.encode(s);
    let token = format!(
        "{}.{}.{}",
        part(json!({"typ": "JWT", "alg": "GOOG_OAUTH2_TOKEN"}).to_string()),
        part(json!({"exp": exp, "iss": "Google", "iat": iat, "sub": email}).to_string()),
        part(access),
    );
    Ok(OAuthToken { token, principal_name: email, lifetime_ms: exp * 1000 })
}
