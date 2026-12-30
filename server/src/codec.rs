//! Message formats: plain text, JSON, and the Schema Registry's Avro, Protobuf and JSON Schema.
//!
//! A message with a schema starts with a zero byte and the schema's number, so any reader can look the schema up.
//! Protobuf adds the position of the message type inside its file.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::writer::datum::GenericDatumWriter;
use prost_reflect::prost::Message as _;
use prost_reflect::{DynamicMessage, FileDescriptor, MessageDescriptor};
use protox::file::{File, FileResolver, GoogleFileResolver};
use serde::de::IgnoredAny;
use serde_json::Value;

use crate::avro;
use crate::model::{Content, SchemaUsed};
use crate::source::gcp::{is_google_api, Google};

const MAGIC: u8 = 0;
/// How long messages are shown undecoded after the registry could not be asked, before it is asked again.
const PAUSE: Duration = Duration::from_secs(30);

pub enum Kind {
    Avro(Box<apache_avro::Schema>),
    Protobuf(FileDescriptor),
    Json(Box<jsonschema::Validator>),
}

pub struct Schema {
    pub id: u32,
    pub kind: Kind,
}

/// One Protobuf source held in memory, plus the types Google ships with the compiler.
struct Single(String);

const PROTO: &str = "schema.proto";

impl FileResolver for Single {
    fn resolve_path(&self, path: &Path) -> Option<String> {
        path.to_str().map(Into::into)
    }

    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        if name == PROTO {
            File::from_source(name, &self.0)
        } else {
            GoogleFileResolver::new().open_file(name)
        }
    }
}

fn varint(out: &mut Vec<u8>, n: i64) {
    let mut z = ((n << 1) ^ (n >> 63)) as u64;
    while z >= 0x80 {
        out.push(z as u8 | 0x80);
        z >>= 7;
    }
    out.push(z as u8);
}

fn take_varint(b: &mut &[u8]) -> Option<i64> {
    let mut z = 0u64;
    for shift in (0..64).step_by(7) {
        let (first, rest) = b.split_first()?;
        *b = rest;
        z |= u64::from(first & 0x7f) << shift;
        if first & 0x80 == 0 {
            return Some((z >> 1) as i64 ^ -((z & 1) as i64));
        }
    }
    None
}

/// The message type a Protobuf payload names, moving `b` past the name. A lone 0 is short for the first type.
fn message_type(file: &FileDescriptor, b: &mut &[u8]) -> Option<MessageDescriptor> {
    let count = take_varint(b)?;
    let first = if count == 0 { 0 } else { usize::try_from(take_varint(b)?).ok()? };
    let mut found = file.messages().nth(first)?;
    for _ in 1..count {
        let next = usize::try_from(take_varint(b)?).ok()?;
        let child = found.child_messages().nth(next)?;
        found = child;
    }
    Some(found)
}

impl Schema {
    /// `kind` is the registry's `schemaType`, which it leaves out for Avro.
    pub fn parse(id: u32, kind: Option<&str>, text: &str) -> Result<Self> {
        let kind = match kind.unwrap_or("AVRO") {
            "AVRO" => Kind::Avro(Box::new(apache_avro::Schema::parse_str(text).context("the Avro schema cannot be read")?)),
            "JSON" => {
                let schema: Value = serde_json::from_str(text).context("the JSON Schema cannot be read")?;
                Kind::Json(Box::new(jsonschema::validator_for(&schema).map_err(|e| anyhow::anyhow!("the JSON Schema cannot be read: {e}"))?))
            }
            "PROTOBUF" => {
                let mut compiler = protox::Compiler::with_file_resolver(Single(text.into()));
                compiler.include_imports(true).open_file(PROTO).context("the Protobuf schema cannot be read")?;
                let file = compiler.descriptor_pool().get_file_by_name(PROTO).context("the Protobuf schema is empty")?;
                ensure!(file.messages().len() > 0, "the Protobuf schema has no message");
                Kind::Protobuf(file)
            }
            other => bail!("schemas of type {other} are not supported"),
        };
        Ok(Self { id, kind })
    }

    pub fn name(&self) -> &'static str {
        match self.kind {
            Kind::Avro(_) => "Avro",
            Kind::Protobuf(_) => "Protobuf",
            Kind::Json(_) => "JSON Schema",
        }
    }

    /// Turns JSON into the bytes Kafka clients with a Schema Registry expect.
    pub fn encode(&self, json: &[u8]) -> Result<Vec<u8>> {
        let mut out = vec![MAGIC];
        out.extend(self.id.to_be_bytes());
        match &self.kind {
            Kind::Avro(schema) => {
                let value: Value = serde_json::from_slice(json).context("not valid JSON")?;
                let value = avro::from_json(&value, schema).context("does not match the schema")?;
                GenericDatumWriter::builder(schema).build()?.write_value(&mut out, value)?;
            }
            Kind::Protobuf(file) => {
                let first = file.messages().next().context("the schema has no message")?;
                let mut parser = serde_json::Deserializer::from_slice(json);
                let message = DynamicMessage::deserialize(first, &mut parser).context("does not match the schema")?;
                parser.end().context("not valid JSON")?;
                varint(&mut out, 0);
                message.encode(&mut out)?;
            }
            Kind::Json(validator) => {
                let value: Value = serde_json::from_slice(json).context("not valid JSON")?;
                if let Err(e) = validator.validate(&value) {
                    bail!("does not match the schema: {e}");
                }
                out.extend(json);
            }
        }
        Ok(out)
    }

    /// `body` is what follows the schema's number. The result is JSON.
    fn decode(&self, mut body: &[u8]) -> Result<String> {
        Ok(match &self.kind {
            Kind::Avro(schema) => {
                let value = GenericDatumReader::builder(schema).build()?.read_value(&mut body)?;
                ensure!(body.is_empty(), "bytes are left over");
                Value::try_from(value)?.to_string()
            }
            Kind::Protobuf(file) => {
                let kind = message_type(file, &mut body).context("names an unknown message type")?;
                serde_json::to_string(&DynamicMessage::decode(kind, body)?)?
            }
            Kind::Json(_) => {
                serde_json::from_slice::<IgnoredAny>(body)?;
                std::str::from_utf8(body)?.to_string()
            }
        })
    }
}

/// Why a line cannot be published as plain JSON, if it cannot.
pub fn check_json(text: &[u8]) -> Result<()> {
    serde_json::from_slice::<IgnoredAny>(text).map(drop).map_err(|e| anyhow::anyhow!("not valid JSON: {e}"))
}

/// The Schema Registry of one cluster. Calls block, so use it off the async runtime.
pub struct Registry {
    url: String,
    google: Option<Arc<Google>>,
    /// `None` marks a number the registry does not know, so it is asked only once.
    known: Mutex<HashMap<u32, Option<Arc<Schema>>>>,
    /// Set after a failure. Otherwise every message would wait for a registry that does not answer.
    paused: Mutex<Option<Instant>>,
}

impl Registry {
    pub fn new(url: &str, google: Option<Arc<Google>>) -> Self {
        Self { url: url.into(), google, known: Mutex::default(), paused: Mutex::default() }
    }

    /// `None` when the registry answers that there is no such thing.
    fn get(&self, path: &[&str]) -> Result<Option<Value>> {
        let mut url = reqwest::Url::parse(&self.url)?;
        url.path_segments_mut().ok().context("invalid schema registry URL")?.pop_if_empty().extend(path);
        let http = reqwest::blocking::Client::builder().connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(8)).build()?;
        let mut request = http.get(url.clone());
        if let Some(google) = self.google.as_ref().filter(|_| is_google_api(&url)) {
            request = request.bearer_auth(google.token()?.access);
        }
        let answer = request.send().context("cannot reach the Schema Registry")?;
        if answer.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Ok(Some(answer.error_for_status()?.json()?))
    }

    fn parse(id: u32, found: &Value) -> Result<Arc<Schema>> {
        ensure!(found["references"].as_array().is_none_or(Vec::is_empty), "schemas that refer to other schemas are not supported yet");
        let text = found["schema"].as_str().context("the Schema Registry returned no schema")?;
        Ok(Arc::new(Schema::parse(id, found["schemaType"].as_str(), text)?))
    }

    /// The newest version of a subject.
    pub fn latest(&self, subject: &str) -> Result<Arc<Schema>> {
        let found = self.get(&["subjects", subject, "versions", "latest"])?.with_context(|| format!("the Schema Registry has no subject {subject}"))?;
        let id = found["id"].as_u64().and_then(|n| u32::try_from(n).ok()).context("the Schema Registry returned no schema number")?;
        Self::parse(id, &found)
    }

    /// The schema a message names. No lock is held while the registry is asked, so nobody else waits for it.
    fn numbered(&self, id: u32) -> Option<Arc<Schema>> {
        if let Some(found) = self.known.lock().expect("known schemas").get(&id) {
            return found.clone();
        }
        if self.paused.lock().expect("pause").is_some_and(|until| Instant::now() < until) {
            return None;
        }
        match self.get(&["schemas", "ids", &id.to_string()]) {
            Ok(found) => {
                let schema = found.and_then(|f| Self::parse(id, &f).ok());
                self.known.lock().expect("known schemas").insert(id, schema.clone());
                schema
            }
            Err(e) => {
                eprintln!("Messages are shown undecoded for {} seconds: {e:#}", PAUSE.as_secs());
                *self.paused.lock().expect("pause") = Some(Instant::now() + PAUSE);
                None
            }
        }
    }

    /// The message as JSON, when it was written with a schema of this registry.
    fn decode(&self, bytes: &[u8]) -> Option<Content> {
        let (head, body) = bytes.split_at_checked(5)?;
        if head[0] != MAGIC {
            return None;
        }
        let id = u32::from_be_bytes(head[1..].try_into().ok()?);
        let schema = self.numbered(id)?;
        let text = schema.decode(body).ok()?;
        Some(Content { text, base64: false, schema: Some(SchemaUsed { kind: schema.name(), id }) })
    }
}

/// Decoded with its schema if it has one, as text if it is text, and otherwise as base64.
pub fn content(registry: Option<&Registry>, bytes: &[u8]) -> Content {
    registry.and_then(|r| r.decode(bytes)).unwrap_or_else(|| bytes.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const AVRO: &str = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"tier","type":{"type":"enum","name":"T","symbols":["A","B"]}},{"name":"note","type":["null","string"],"default":null}]}"#;
    const PROTOBUF: &str = r#"syntax = "proto3"; import "google/protobuf/timestamp.proto"; message Outer { int64 id = 1; string name = 2; google.protobuf.Timestamp at = 3; message Inner { bool ok = 1; } } message Second { int32 n = 1; }"#;
    const JSON: &str = r#"{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}"#;

    fn round(kind: Option<&str>, schema: &str, json: &str) -> Value {
        let s = Schema::parse(7, kind, schema).unwrap();
        let bytes = s.encode(json.as_bytes()).unwrap();
        assert_eq!(bytes[..5], [0, 0, 0, 0, 7]);
        serde_json::from_str(&s.decode(&bytes[5..]).unwrap()).unwrap()
    }

    #[test]
    fn every_kind_survives_a_round_trip() {
        let avro = round(None, AVRO, r#"{"id": 5, "tier": "B", "note": "hi"}"#);
        assert_eq!(avro, serde_json::json!({ "id": 5, "tier": "B", "note": "hi" }));
        // A field with a default may be left out.
        assert_eq!(round(None, AVRO, r#"{"id": 5, "tier": "A"}"#)["note"], Value::Null);
        let proto = round(Some("PROTOBUF"), PROTOBUF, r#"{"id": "9007199254740993", "name": "x", "at": "2026-12-29T10:00:00Z"}"#);
        assert_eq!(proto, serde_json::json!({ "id": "9007199254740993", "name": "x", "at": "2026-12-29T10:00:00Z" }));
        assert_eq!(round(Some("JSON"), JSON, r#"{"id": 1}"#), serde_json::json!({ "id": 1 }));
    }

    #[test]
    fn a_message_that_does_not_fit_is_refused() {
        for (kind, schema, json) in [
            (None, AVRO, r#"{"id": "five", "tier": "A"}"#),
            (None, AVRO, r#"{"id": 5, "tier": "C"}"#),
            (Some("PROTOBUF"), PROTOBUF, r#"{"unknown": 1}"#),
            (Some("JSON"), JSON, r#"{"name": "no id"}"#),
            (Some("JSON"), JSON, "{"),
        ] {
            assert!(Schema::parse(1, kind, schema).unwrap().encode(json.as_bytes()).is_err(), "{json}");
        }
    }

    #[test]
    fn protobuf_type_positions_are_followed() {
        let Kind::Protobuf(file) = Schema::parse(1, Some("PROTOBUF"), PROTOBUF).unwrap().kind else { panic!() };
        let name = |path: &[i64]| {
            let mut b = Vec::new();
            path.iter().for_each(|n| varint(&mut b, *n));
            message_type(&file, &mut &b[..]).map(|m| m.name().to_string())
        };
        assert_eq!(name(&[0]).as_deref(), Some("Outer"));
        assert_eq!(name(&[1, 1]).as_deref(), Some("Second"));
        assert_eq!(name(&[2, 0, 0]).as_deref(), Some("Inner"));
        assert_eq!(name(&[1, 9]), None);
        assert_eq!(name(&[]), None);
    }

    #[test]
    fn varints_keep_their_value() {
        for n in [0, 1, -1, 63, 64, 300, i64::MAX, i64::MIN] {
            let mut b = Vec::new();
            varint(&mut b, n);
            assert_eq!(take_varint(&mut &b[..]), Some(n));
        }
    }

    /// Answers every request with `answer` after `wait`, and counts them.
    fn server(answer: &'static str, wait: Duration) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::io::{Read, Write};
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", socket.local_addr().unwrap());
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = asked.clone();
        std::thread::spawn(move || {
            for mut c in socket.incoming().flatten() {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                std::thread::sleep(wait);
                let _ = c.read(&mut [0; 4096]);
                let _ = write!(c, "HTTP/1.1 {answer}");
            }
        });
        (url, asked)
    }

    #[test]
    fn a_failing_registry_is_asked_once_and_blocks_nobody() {
        let (url, asked) = server("503 Down\r\ncontent-length: 0\r\nconnection: close\r\n\r\n", Duration::from_millis(500));
        let r = Registry::new(&url, None);
        r.known.lock().unwrap().insert(1, Some(Arc::new(Schema::parse(1, Some("JSON"), JSON).unwrap())));
        std::thread::scope(|s| {
            let slow = s.spawn(|| content(Some(&r), &[0, 0, 0, 0, 9, 1]));
            std::thread::sleep(Duration::from_millis(150));
            let began = Instant::now();
            assert_eq!(content(Some(&r), b"\0\0\0\0\x01{\"id\":1}").text, "{\"id\":1}");
            assert!(began.elapsed() < Duration::from_millis(200), "waited for someone else's request");
            assert!(slow.join().unwrap().schema.is_none());
        });
        let began = Instant::now();
        for id in 0..1000u32 {
            assert!(content(Some(&r), &[&[0][..], &(id + 10).to_be_bytes(), b"{}"].concat()).schema.is_none());
        }
        assert!(began.elapsed() < Duration::from_millis(200));
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        // The failure is forgotten after the pause.
        *r.paused.lock().unwrap() = Some(Instant::now());
        r.numbered(9);
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 2);
    }
}
