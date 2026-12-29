//! Sign-in to Google Cloud, for Managed Service for Apache Kafka and its Schema Registry.
//! Access tokens come from the metadata server (Workload Identity) or from a service account key.
//! The Kafka token's layout follows googleapis/managedkafka's local auth server.

use std::sync::Mutex;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use rdkafka::client::OAuthToken;
use ring::signature::{RsaKeyPair, RSA_PKCS1_SHA256};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::config::{GcpAuth, GcpConfig};
use crate::now;

const METADATA: &str = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default";
const SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
/// A token this close to its end is replaced.
const MARGIN_SECS: i64 = 300;

pub struct Google {
    origin: Origin,
    cached: Mutex<Option<Token>>,
}

enum Origin {
    /// Workload Identity. The email is looked up unless the configuration gives it.
    Metadata(Option<String>),
    Key(Key),
}

struct Key {
    email: String,
    id: String,
    pair: RsaKeyPair,
    token_uri: String,
}

#[derive(Clone)]
pub struct Token {
    pub access: String,
    email: String,
    expires: i64,
}

fn part(s: impl AsRef<[u8]>) -> String {
    URL_SAFE_NO_PAD.encode(s)
}

/// Reads the JSON key file that Google Cloud creates for a service account.
fn parse_key(text: &str) -> Result<Key> {
    #[derive(Deserialize)]
    struct File {
        r#type: String,
        client_email: Option<String>,
        private_key_id: Option<String>,
        private_key: Option<String>,
        token_uri: Option<String>,
    }
    // The parser's own message is dropped, as it can quote the file.
    let file: File = serde_json::from_str(text).ok().context("it is not a Google credentials file")?;
    ensure!(file.r#type == "service_account", "it holds \"{}\" credentials, but a service account key is needed", file.r#type);
    let pem = file.private_key.context("it has no private_key")?;
    let body: String = pem.lines().filter(|l| !l.starts_with("-----")).map(str::trim).collect();
    let der = STANDARD.decode(body).ok().context("its private_key is damaged")?;
    let token_uri = file.token_uri.unwrap_or_else(|| "https://oauth2.googleapis.com/token".into());
    ensure!(token_uri.starts_with("https://"), "its token_uri must start with https://");
    Ok(Key {
        email: file.client_email.context("it has no client_email")?,
        id: file.private_key_id.unwrap_or_default(),
        pair: RsaKeyPair::from_pkcs8(&der).ok().context("its private_key is damaged")?,
        token_uri,
    })
}

impl Key {
    /// The signed request that Google exchanges for an access token.
    fn assertion(&self, iat: i64) -> Result<String> {
        let header = json!({ "alg": "RS256", "typ": "JWT", "kid": self.id });
        let claims = json!({ "iss": self.email, "scope": SCOPE, "aud": self.token_uri, "iat": iat, "exp": iat + 3600 });
        let text = format!("{}.{}", part(header.to_string()), part(claims.to_string()));
        let mut signature = vec![0; self.pair.public().modulus_len()];
        self.pair
            .sign(&RSA_PKCS1_SHA256, &ring::rand::SystemRandom::new(), text.as_bytes(), &mut signature)
            .ok()
            .context("cannot sign with the service account key")?;
        Ok(format!("{text}.{}", part(signature)))
    }
}

impl Origin {
    fn fetch(&self) -> Result<Token> {
        let http = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let metadata = |path: &str| -> Result<String> {
            let res = http.get(format!("{METADATA}/{path}")).header("Metadata-Flavor", "Google").send();
            let res = res.ok().context(
                "the Google Cloud metadata server cannot be reached. workload_identity works only on Google Cloud; elsewhere, set gcp.auth to service_account_key",
            )?;
            Ok(res.error_for_status()?.text()?)
        };
        let (body, email) = match self {
            Origin::Metadata(email) => {
                let body: Value = serde_json::from_str(&metadata("token")?)?;
                let email = match email {
                    Some(e) => e.clone(),
                    None => metadata("email")?.trim().to_owned(),
                };
                (body, email)
            }
            Origin::Key(key) => {
                let form = [("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"), ("assertion", &key.assertion(now())?)];
                let res = http.post(&key.token_uri).form(&form).send().context("cannot reach Google's token service")?;
                let status = res.status();
                let body: Value = res.json().unwrap_or_default();
                if !status.is_success() {
                    let why = body["error_description"].as_str().or(body["error"].as_str()).unwrap_or("no reason given");
                    bail!("Google refused the key of {} (status {}): {why}", key.email, status.as_u16());
                }
                (body, key.email.clone())
            }
        };
        let access = body["access_token"].as_str().context("Google returned no access token")?.to_owned();
        Ok(Token { access, email, expires: now() + body["expires_in"].as_i64().unwrap_or(300) })
    }
}

impl Google {
    pub fn new(cfg: &GcpConfig) -> Result<Self> {
        let origin = match &cfg.auth {
            GcpAuth::WorkloadIdentity { service_account } => Origin::Metadata(service_account.clone()),
            GcpAuth::ServiceAccountKey { file } => {
                let text = std::fs::read_to_string(file).with_context(|| format!("cannot read gcp.credentials_file {file}"))?;
                Origin::Key(parse_key(&text).with_context(|| format!("cannot use gcp.credentials_file {file}"))?)
            }
        };
        Ok(Self { origin, cached: Mutex::default() })
    }

    /// A valid access token, from memory while it lasts. Blocks while asking for a new one.
    pub fn token(&self) -> Result<Token> {
        let mut cached = self.cached.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(t) = cached.as_ref().filter(|t| t.expires > now() + MARGIN_SECS) {
            return Ok(t.clone());
        }
        // The blocking client must not be built inside the async runtime, so use a plain thread.
        let fetched = std::thread::scope(|s| s.spawn(|| self.origin.fetch()).join());
        let token = fetched.ok().context("the token request failed")?.context("cannot sign in to Google Cloud")?;
        *cached = Some(token.clone());
        Ok(token)
    }

    /// The same token, wrapped the way Google's Kafka brokers expect it.
    pub fn kafka_token(&self) -> Result<OAuthToken> {
        let t = self.token()?;
        let token = format!(
            "{}.{}.{}",
            part(json!({"typ": "JWT", "alg": "GOOG_OAUTH2_TOKEN"}).to_string()),
            part(json!({"exp": t.expires, "iss": "Google", "iat": now(), "sub": t.email}).to_string()),
            part(t.access),
        );
        Ok(OAuthToken { token, principal_name: t.email, lifetime_ms: t.expires * 1000 })
    }
}

/// Whether an address belongs to Google's APIs, the only place an access token may be sent.
pub fn is_google_api(url: &reqwest::Url) -> bool {
    url.scheme() == "https" && url.host_str().is_some_and(|h| h.ends_with(".googleapis.com"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    /// A key made for this run only, so that no private key is kept in the repository.
    fn key_file(kind: &str) -> String {
        let out = std::process::Command::new("openssl")
            .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"])
            .output()
            .expect("openssl");
        let pem = String::from_utf8(out.stdout).expect("pem");
        json!({ "type": kind, "client_email": "mat@p.iam.gserviceaccount.com", "private_key_id": "k1", "private_key": pem }).to_string()
    }

    #[test]
    fn a_key_is_exchanged_once_for_a_token() {
        let mut key = parse_key(&key_file("service_account")).unwrap();
        let public = key.pair.public().as_ref().to_vec();
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        key.token_uri = format!("http://{}/token", server.local_addr().unwrap());
        // Answers one request only, so a second exchange would fail.
        let request = std::thread::spawn(move || {
            let (mut s, _) = server.accept().unwrap();
            let (mut got, mut buf) = (String::new(), [0; 4096]);
            loop {
                let n = s.read(&mut buf).unwrap();
                got.push_str(std::str::from_utf8(&buf[..n]).unwrap());
                let Some((head, body)) = got.split_once("\r\n\r\n") else { continue };
                let len = head.lines().find_map(|l| l.to_lowercase().strip_prefix("content-length: ").map(str::to_owned)).unwrap();
                if body.len() == len.parse::<usize>().unwrap() {
                    break;
                }
            }
            let body = r#"{"access_token":"ya29.test","expires_in":3599}"#;
            write!(s, "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).unwrap();
            got
        });
        let google = Google { origin: Origin::Key(key), cached: Mutex::default() };
        assert_eq!(google.token().unwrap().access, "ya29.test");
        let kafka = google.kafka_token().unwrap();
        assert_eq!(kafka.principal_name, "mat@p.iam.gserviceaccount.com");
        assert!(kafka.token.ends_with(&part("ya29.test")));

        let request = request.join().unwrap();
        let jwt = request.split_once("assertion=").unwrap().1;
        let (text, signature) = jwt.rsplit_once('.').unwrap();
        ring::signature::UnparsedPublicKey::new(&ring::signature::RSA_PKCS1_2048_8192_SHA256, public)
            .verify(text.as_bytes(), &URL_SAFE_NO_PAD.decode(signature).unwrap())
            .expect("signature");
        let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(text.split_once('.').unwrap().1).unwrap()).unwrap();
        assert_eq!((claims["iss"].as_str(), claims["scope"].as_str()), (Some("mat@p.iam.gserviceaccount.com"), Some(SCOPE)));
    }

    #[test]
    fn other_credential_files_are_refused() {
        let error = |text: &str| format!("{:#}", parse_key(text).err().expect("an error"));
        assert!(error("{}").contains("not a Google credentials file"));
        assert!(error(r#"{"type":"authorized_user"}"#).contains("authorized_user"));
        assert!(error(r#"{"type":"service_account","private_key":"x!"}"#).contains("damaged"));
    }

    #[test]
    fn tokens_go_only_to_google() {
        let google = |u: &str| is_google_api(&reqwest::Url::parse(u).unwrap());
        assert!(google("https://managedkafka.googleapis.com/v1/projects/p"));
        assert!(!google("http://managedkafka.googleapis.com/v1"));
        assert!(!google("https://googleapis.com.example.org"));
        assert!(!google("https://registry.example.com"));
    }
}
