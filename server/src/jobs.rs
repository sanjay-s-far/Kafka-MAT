//! Work that outlasts a request: publishing many messages, and packing many into a zip file.
//! Jobs live in memory. The page asks for their progress, and says when it has a zip file, which is then deleted.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use zip::write::SimpleFileOptions;

use crate::model::{Bounds, Content, Outgoing, ReadRequest, Record};
use crate::ClusterState;

/// Messages in each file inside the zip.
pub const PER_FILE: u64 = 25_000;
/// A zip file that nobody downloads is deleted after this long.
const KEEP: Duration = Duration::from_secs(3600);
/// Zip files waiting for their download may take this much disk together. The oldest go first, but never the newest.
const KEPT_BYTES: u64 = 2 << 30;
/// Finished jobs that are remembered.
const REMEMBERED: usize = 20;
const EXPORT: Bounds = Bounds { time: Duration::from_secs(600), bytes: 2 << 30 };
/// Reasons kept when messages are refused. They are usually all the same.
const REASONS: usize = 5;

/// The first and last offset written to a partition, and how many messages lie there.
#[derive(Clone, Copy, Serialize)]
pub struct Range {
    pub first: i64,
    pub last: i64,
    pub count: u64,
}

impl Range {
    fn add(ranges: &mut BTreeMap<i32, Range>, partition: i32, offset: i64) {
        let r = ranges.entry(partition).or_insert(Range { first: offset, last: offset, count: 0 });
        r.first = r.first.min(offset);
        r.last = r.last.max(offset);
        r.count += 1;
    }
}

/// What became of the messages so far. Shared with Kafka's own thread.
pub struct Progress {
    total: AtomicU64,
    done: AtomicU64,
    failed: AtomicU64,
    ranges: Mutex<BTreeMap<i32, Range>>,
    reasons: Mutex<Vec<String>>,
}

impl Progress {
    pub fn new(total: u64) -> Self {
        Self { total: total.into(), done: 0.into(), failed: 0.into(), ranges: Mutex::default(), reasons: Mutex::default() }
    }

    pub fn stored(&self, partition: i32, offset: i64) {
        Range::add(&mut self.ranges.lock().expect("ranges"), partition, offset);
        self.done.fetch_add(1, Relaxed);
    }

    /// `number` counts from zero.
    pub fn refused(&self, number: usize, why: &str) {
        let mut reasons = self.reasons.lock().expect("reasons");
        if reasons.len() < REASONS {
            reasons.push(format!("Message {}: {why}", number + 1));
        }
        drop(reasons);
        // Last, because the publisher looks at the reasons as soon as every message is counted.
        self.failed.fetch_add(1, Relaxed);
    }

    /// How many messages are either stored or refused.
    pub fn reported(&self) -> u64 {
        self.done.load(Relaxed) + self.failed.load(Relaxed)
    }

    pub fn ranges(&self) -> BTreeMap<i32, Range> {
        self.ranges.lock().expect("ranges").clone()
    }

    pub fn reasons(&self) -> Vec<String> {
        self.reasons.lock().expect("reasons").clone()
    }
}

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Running,
    Done,
    Failed,
}

struct State {
    status: Status,
    error: Option<String>,
    /// Set when the work ended.
    took: Option<Duration>,
    details: Value,
}

pub struct Job {
    pub id: String,
    kind: &'static str,
    cluster: String,
    /// What the job is about: a topic, or a group and its topics.
    name: String,
    began: Instant,
    pub progress: Arc<Progress>,
    state: Mutex<State>,
    /// The zip file and its size.
    file: Mutex<Option<(PathBuf, u64)>>,
    downloaded: AtomicBool,
    /// The group to move past the packed messages once the browser has them.
    advance: Mutex<Option<Advance>>,
}

struct Advance {
    cluster: Arc<ClusterState>,
    group: String,
    next: Vec<(String, i32, i64)>,
}

impl Job {
    fn finish(&self, result: Result<Value>) {
        let mut s = self.state.lock().expect("job");
        s.took = Some(self.began.elapsed());
        match result {
            Ok(details) => {
                s.status = Status::Done;
                s.details = details;
            }
            Err(e) => {
                s.status = Status::Failed;
                s.error = Some(format!("{e:#}"));
            }
        }
    }

    fn running(&self) -> bool {
        self.state.lock().expect("job").status == Status::Running
    }

    pub fn view(&self) -> Value {
        let s = self.state.lock().expect("job");
        let took = s.took.unwrap_or_else(|| self.began.elapsed());
        let done = self.progress.done.load(Relaxed);
        let partitions: Vec<_> = self.progress.ranges().into_iter().map(|(id, r)| json!({ "id": id, "first": r.first, "last": r.last, "count": r.count })).collect();
        json!({
            "id": self.id,
            "kind": self.kind,
            "cluster": self.cluster,
            "name": self.name,
            "status": s.status,
            "error": s.error,
            "total": self.progress.total.load(Relaxed),
            "done": done,
            "failed": self.progress.failed.load(Relaxed),
            "reasons": self.progress.reasons(),
            "partitions": partitions,
            "ms": took.as_millis() as u64,
            "perSecond": done as f64 / took.as_secs_f64().max(0.001),
            "ready": self.file.lock().expect("file").is_some(),
            "downloaded": self.downloaded.load(Relaxed),
            "details": s.details,
        })
    }

    pub fn file(&self) -> Option<PathBuf> {
        self.file.lock().expect("file").as_ref().map(|f| f.0.clone())
    }

    fn remove_file(&self) {
        if let Some((path, _)) = self.file.lock().expect("file").take() {
            if let Err(e) = fs::remove_file(&path) {
                eprintln!("cannot delete {}: {e}", path.display());
            }
        }
    }

    /// The browser has the whole file. Only the browser can know that, because a proxy may take the file faster than it
    /// passes it on. Blocks while the group is moved, if that was asked for. After a failure it can be called again.
    pub fn saved(&self) {
        let mut advance = self.advance.lock().expect("advance");
        self.remove_file();
        let moved = advance.as_ref().map(|a| (a.cluster.source.commit(&a.group, &a.next), json!(a.group)));
        let mut s = self.state.lock().expect("job");
        match moved {
            Some((Ok(()), group)) => {
                *advance = None;
                s.details["advanced"] = group;
                s.details["advanceError"] = Value::Null;
            }
            Some((Err(e), _)) => s.details["advanceError"] = json!(format!("{e:#}")),
            None => {}
        }
        self.downloaded.store(true, Relaxed);
    }
}

/// Deletes the oldest zip files while they take more than `most` bytes together. The newest always stays.
fn make_room(jobs: &Mutex<Vec<Arc<Job>>>, most: u64) {
    let mut total = 0;
    for job in jobs.lock().expect("jobs").iter().rev() {
        let size = job.file.lock().expect("file").as_ref().map_or(0, |f| f.1);
        if total > 0 && total + size > most {
            job.remove_file();
        } else {
            total += size;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileFormat {
    Jsonl,
    Json,
    Csv,
}

const COLUMNS: [&str; 9] = ["topic", "partition", "offset", "timestamp", "key", "keyEncoding", "value", "valueEncoding", "headers"];

/// The same layout as `ui/src/dump.ts`, which writes the smaller files.
fn plain(r: &Record) -> serde_json::Map<String, Value> {
    let time = r.ts.map(|ms| chrono::DateTime::from_timestamp_millis(ms).map_or_else(|| ms.to_string(), |t| t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()));
    let text = |c: &Option<Content>| c.as_ref().map(|c| c.text.clone());
    let binary = |c: &Option<Content>| c.as_ref().is_some_and(|c| c.base64);
    let mut out = serde_json::Map::new();
    let mut put = |name: &str, v: Value| drop(out.insert(name.into(), v));
    put("topic", json!(r.topic));
    put("partition", json!(r.partition));
    put("offset", json!(r.offset));
    put("timestamp", json!(time));
    put("key", json!(text(&r.key)));
    if binary(&r.key) {
        put("keyEncoding", json!("base64"));
    }
    put("value", json!(text(&r.value)));
    if binary(&r.value) {
        put("valueEncoding", json!("base64"));
    }
    if let Some(s) = r.value.as_ref().and_then(|c| c.schema) {
        put("valueSchema", json!(s));
    }
    let headers: Vec<_> = r
        .headers
        .iter()
        .map(|(name, v)| {
            let mut h = json!({ "name": name, "value": text(v) });
            if binary(v) {
                h["encoding"] = json!("base64");
            }
            h
        })
        .collect();
    put("headers", json!(headers));
    out
}

fn cell(v: Option<&Value>) -> String {
    let s = match v {
        None | Some(Value::Null) => return String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(a)) if a.is_empty() => return String::new(),
        Some(other) => other.to_string(),
    };
    if s.contains(['"', ',', '\r', '\n']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s
    }
}

/// Writes messages into a zip, starting a new file inside it after every `PER_FILE`.
struct Packer<W: Write + std::io::Seek> {
    zip: zip::ZipWriter<W>,
    name: String,
    format: FileFormat,
    parts: Vec<Value>,
    in_part: u64,
}

impl<W: Write + std::io::Seek> Packer<W> {
    fn new(out: W, name: String, format: FileFormat) -> Self {
        Self { zip: zip::ZipWriter::new(out), name, format, parts: Vec::new(), in_part: 0 }
    }

    fn start(&mut self, file: &str) -> Result<()> {
        Ok(self.zip.start_file(file, SimpleFileOptions::default().large_file(true))?)
    }

    fn end_part(&mut self) -> Result<()> {
        if self.in_part > 0 {
            if self.format == FileFormat::Json {
                self.zip.write_all(b"\n]\n")?;
            }
            self.parts.last_mut().expect("a part was started")["messages"] = json!(self.in_part);
            self.in_part = 0;
        }
        Ok(())
    }

    fn add(&mut self, r: &Record) -> Result<()> {
        if self.in_part == PER_FILE {
            self.end_part()?;
        }
        if self.in_part == 0 {
            let extension = match self.format {
                FileFormat::Jsonl => "jsonl",
                FileFormat::Json => "json",
                FileFormat::Csv => "csv",
            };
            let file = format!("{}-part-{:03}.{extension}", self.name, self.parts.len() + 1);
            self.start(&file)?;
            self.parts.push(json!({ "file": file }));
            match self.format {
                FileFormat::Jsonl => {}
                FileFormat::Json => self.zip.write_all(b"[\n")?,
                FileFormat::Csv => self.zip.write_all((COLUMNS.join(",") + "\r\n").as_bytes())?,
            }
        } else if self.format == FileFormat::Json {
            self.zip.write_all(b",\n")?;
        }
        let row = plain(r);
        let line = match self.format {
            FileFormat::Jsonl => serde_json::to_string(&row)? + "\n",
            FileFormat::Json => serde_json::to_string(&row)?,
            FileFormat::Csv => COLUMNS.map(|c| cell(row.get(c))).join(",") + "\r\n",
        };
        self.zip.write_all(line.as_bytes())?;
        self.in_part += 1;
        Ok(())
    }

    fn finish(mut self, manifest: impl FnOnce(&[Value]) -> Value) -> Result<(W, Vec<Value>)> {
        self.end_part()?;
        self.start("manifest.json")?;
        self.zip.write_all(serde_json::to_string_pretty(&manifest(&self.parts))?.as_bytes())?;
        Ok((self.zip.finish()?, self.parts))
    }
}

pub struct Jobs {
    all: Arc<Mutex<Vec<Arc<Job>>>>,
    folder: PathBuf,
}

impl Jobs {
    /// `name` keeps two servers on one machine apart. What an earlier run left behind is deleted.
    pub fn new(name: &str) -> Self {
        let folder = std::env::temp_dir().join(format!("kafka-mat-{}", name.replace(|c: char| !c.is_ascii_alphanumeric(), "-")));
        let _ = fs::remove_dir_all(&folder);
        Self { all: Arc::default(), folder }
    }

    pub fn get(&self, id: &str) -> Option<Arc<Job>> {
        self.all.lock().expect("jobs").iter().find(|j| j.id == id).cloned()
    }

    /// `None` when a job of this kind is still running. Each can hold many messages in memory, so there is one at a time.
    fn add(&self, kind: &'static str, cluster: &str, name: String, total: u64) -> Result<Option<Arc<Job>>> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
        let job = Arc::new(Job {
            id: bytes.iter().map(|b| format!("{b:02x}")).collect(),
            kind,
            cluster: cluster.into(),
            name,
            began: Instant::now(),
            progress: Arc::new(Progress::new(total)),
            state: Mutex::new(State { status: Status::Running, error: None, took: None, details: json!({}) }),
            file: Mutex::default(),
            downloaded: false.into(),
            advance: Mutex::default(),
        });
        let mut all = self.all.lock().expect("jobs");
        if all.iter().any(|j| j.kind == kind && j.running()) {
            return Ok(None);
        }
        if all.len() >= REMEMBERED {
            if let Some(i) = all.iter().position(|j| !j.running()) {
                all.remove(i).remove_file();
            }
        }
        all.push(job.clone());
        Ok(Some(job))
    }

    pub fn publish(&self, c: Arc<ClusterState>, topic: String, partition: Option<i32>, messages: Vec<Outgoing>) -> Result<Option<Arc<Job>>> {
        let Some(job) = self.add("publish", &c.config.id, topic.clone(), messages.len() as u64)? else { return Ok(None) };
        let work = job.clone();
        tokio::task::spawn_blocking(move || {
            let sent = c.source.publish_all(&topic, partition, &messages, &work.progress);
            work.finish(sent.map(|()| json!({})));
            let (done, failed) = (work.progress.done.load(Relaxed), work.progress.failed.load(Relaxed));
            println!("Published {done} messages to {topic} on {}, {failed} refused", c.config.id);
        });
        Ok(Some(job))
    }

    /// `advance` moves the group past the messages once the browser has them, so its consumers will not receive them.
    pub fn export(&self, c: Arc<ClusterState>, req: ReadRequest, name: String, format: FileFormat, advance: bool) -> Result<Option<Arc<Job>>> {
        fs::create_dir_all(&self.folder).with_context(|| format!("cannot create {}", self.folder.display()))?;
        let Some(job) = self.add("export", &c.config.id, name, req.limit as u64)? else { return Ok(None) };
        let path = self.folder.join(format!("{}.zip", job.id));
        let work = job.clone();
        let all = self.all.clone();
        tokio::task::spawn_blocking(move || {
            let packed = pack(&c, &req, &work, &path, format);
            match packed {
                // Nothing to download.
                Ok((details, _)) if work.progress.reported() == 0 => {
                    let _ = fs::remove_file(&path);
                    work.finish(Ok(details));
                }
                Ok((details, next)) => {
                    if let Some(group) = req.group.filter(|_| advance) {
                        *work.advance.lock().expect("advance") = Some(Advance { cluster: c, group, next });
                    }
                    let size = details["bytes"].as_u64().unwrap_or(0);
                    *work.file.lock().expect("file") = Some((path, size));
                    make_room(&all, KEPT_BYTES);
                    work.finish(Ok(details));
                }
                Err(e) => {
                    let _ = fs::remove_file(&path);
                    work.finish(Err(e));
                }
            }
        });
        let forgotten = job.clone();
        tokio::spawn(async move {
            tokio::time::sleep(EXPORT.time + KEEP).await;
            forgotten.remove_file();
        });
        Ok(Some(job))
    }
}

type Next = Vec<(String, i32, i64)>;

fn pack(c: &ClusterState, req: &ReadRequest, job: &Job, path: &PathBuf, format: FileFormat) -> Result<(Value, Next)> {
    let file = fs::File::create(path).with_context(|| format!("cannot create {}", path.display()))?;
    let safe = job.name.replace(|c: char| !c.is_ascii_alphanumeric() && !"._-".contains(c), "_");
    let mut packer = Packer::new(BufWriter::new(file), safe, format);
    let mut topics: HashMap<String, BTreeMap<i32, Range>> = HashMap::new();
    let stopped = c.source.read(req, &EXPORT, &mut |r| {
        packer.add(&r)?;
        Range::add(topics.entry(r.topic).or_default(), r.partition, r.offset);
        job.progress.done.fetch_add(1, Relaxed);
        Ok(())
    })?;
    let messages = job.progress.done.load(Relaxed);
    job.progress.total.store(messages, Relaxed);
    let partitions: Vec<_> = topics
        .iter()
        .flat_map(|(topic, ranges)| ranges.iter().map(move |(id, r)| json!({ "topic": topic, "partition": id, "firstOffset": r.first, "lastOffset": r.last, "messages": r.count })))
        .collect();
    let (out, parts) = packer.finish(|parts| json!({ "cluster": c.config.id, "messages": messages, "messagesPerFile": PER_FILE, "files": parts, "partitions": partitions }))?;
    out.into_inner().context("cannot finish the zip file")?.sync_all()?;
    let next = topics.into_iter().flat_map(|(topic, ranges)| ranges.into_iter().map(move |(id, r)| (topic.clone(), id, r.last + 1))).collect();
    Ok((json!({ "files": parts, "bytes": fs::metadata(path)?.len(), "stopped": stopped }), next))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Read};

    fn record(offset: i64) -> Record {
        Record {
            topic: "t".into(),
            partition: 0,
            offset,
            ts: Some(1_798_437_600_123),
            key: None,
            value: Some(b"say \"hi\", you"[..].into()),
            headers: vec![("h".into(), Some([0xff][..].into()))],
        }
    }

    fn packed(count: u64, format: FileFormat) -> Vec<(String, String)> {
        let mut p = Packer::new(Cursor::new(Vec::new()), "t".into(), format);
        (0..count).for_each(|i| p.add(&record(i as i64)).unwrap());
        let (out, _) = p.finish(|parts| json!({ "files": parts })).unwrap();
        let mut zip = zip::ZipArchive::new(out).unwrap();
        (0..zip.len())
            .map(|i| {
                let mut f = zip.by_index(i).unwrap();
                let mut text = String::new();
                f.read_to_string(&mut text).unwrap();
                (f.name().unwrap().to_string(), text)
            })
            .collect()
    }

    #[test]
    fn a_new_file_starts_after_25000_messages() {
        let files = packed(PER_FILE * 2 + 1, FileFormat::Jsonl);
        let lines: Vec<_> = files.iter().map(|(n, t)| (n.as_str(), t.lines().count() as u64)).collect();
        assert_eq!(lines[..3], [("t-part-001.jsonl", PER_FILE), ("t-part-002.jsonl", PER_FILE), ("t-part-003.jsonl", 1)]);
        assert_eq!(files[3].0, "manifest.json");
        let manifest: Value = serde_json::from_str(&files[3].1).unwrap();
        assert_eq!(manifest["files"][2], json!({ "file": "t-part-003.jsonl", "messages": 1 }));
    }

    #[test]
    fn exactly_full_files_leave_no_empty_one() {
        assert_eq!(packed(PER_FILE, FileFormat::Jsonl).len(), 2);
        assert_eq!(packed(0, FileFormat::Json).len(), 1);
    }

    #[test]
    fn every_format_can_be_read_back() {
        let row: Value = serde_json::from_str(&packed(1, FileFormat::Jsonl)[0].1).unwrap();
        assert_eq!(row["value"], "say \"hi\", you");
        assert_eq!(row["timestamp"], "2026-12-28T06:00:00.123Z");
        assert_eq!(row["headers"][0], json!({ "name": "h", "value": "/w==", "encoding": "base64" }));
        let list: Vec<Value> = serde_json::from_str(&packed(3, FileFormat::Json)[0].1).unwrap();
        assert_eq!(list.len(), 3);
        let csv = &packed(1, FileFormat::Csv)[0].1;
        assert!(csv.contains(",\"say \"\"hi\"\", you\","), "{csv}");
    }

    /// A cluster with three messages, whose group can be moved unless it is `busy`.
    #[derive(Default)]
    struct Fake {
        busy: AtomicBool,
        moved: Mutex<Vec<(String, i32, i64)>>,
    }

    impl crate::source::Source for Arc<Fake> {
        fn snapshot(&self) -> Result<crate::model::Snapshot> {
            unreachable!()
        }
        fn messages(&self, _: &str, _: usize) -> Result<Vec<crate::model::Message>> {
            unreachable!()
        }
        fn read(&self, _: &ReadRequest, _: &Bounds, each: &mut dyn FnMut(Record) -> Result<()>) -> Result<Option<&'static str>> {
            (0..3).try_for_each(|i| each(record(i)))?;
            Ok(None)
        }
        fn publish(&self, _: &str, _: Option<i32>, _: &Outgoing) -> Result<crate::model::Published> {
            unreachable!()
        }
        fn commit(&self, _: &str, next: &[(String, i32, i64)]) -> Result<()> {
            anyhow::ensure!(!self.busy.load(Relaxed), "consumers are running");
            self.moved.lock().unwrap().extend_from_slice(next);
            Ok(())
        }
    }

    async fn exported(jobs: &Jobs, fake: &Arc<Fake>, advance: bool) -> Arc<Job> {
        let c = Arc::new(ClusterState { config: Default::default(), source: Box::new(fake.clone()), google: None, registry: None, latest: Default::default(), error: Default::default() });
        let req = ReadRequest { topics: vec!["t".into()], group: Some("g".into()), from: crate::model::Start::Committed, limit: 10 };
        let job = jobs.export(c, req, "g".into(), FileFormat::Jsonl, advance).unwrap().unwrap();
        while job.running() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        job
    }

    #[tokio::test]
    async fn the_group_moves_only_when_the_browser_has_the_file() {
        let (jobs, fake) = (Jobs::new("test-advance"), Arc::new(Fake::default()));
        let job = exported(&jobs, &fake, true).await;
        assert!(job.file().is_some_and(|f| f.exists()) && fake.moved.lock().unwrap().is_empty());
        // A failure deletes the file, which the browser has, and the group can still be moved.
        let path = job.file().unwrap();
        fake.busy.store(true, Relaxed);
        job.saved();
        assert!(!path.exists() && job.view()["details"]["advanceError"] == "consumers are running");
        fake.busy.store(false, Relaxed);
        job.saved();
        job.saved();
        assert_eq!(*fake.moved.lock().unwrap(), [("t".to_string(), 0, 3)]);
        assert_eq!(job.view()["details"]["advanced"], "g");
        assert!(job.view()["details"]["advanceError"].is_null());

        exported(&jobs, &fake, false).await.saved();
        assert_eq!(fake.moved.lock().unwrap().len(), 1);
        let _ = fs::remove_dir_all(&jobs.folder);
    }

    #[tokio::test]
    async fn old_zip_files_make_room() {
        let (jobs, fake) = (Jobs::new("test-room"), Arc::new(Fake::default()));
        let mut made = Vec::new();
        for _ in 0..3 {
            made.push(exported(&jobs, &fake, false).await);
        }
        let size = made[0].view()["details"]["bytes"].as_u64().unwrap();
        let there = |made: &[Arc<Job>]| made.iter().map(|j| j.file().is_some_and(|f| f.exists())).collect::<Vec<_>>();
        make_room(&jobs.all, size * 3);
        assert_eq!(there(&made), [true, true, true]);
        make_room(&jobs.all, size * 2);
        assert_eq!(there(&made), [false, true, true]);
        make_room(&jobs.all, 1);
        assert_eq!(there(&made), [false, false, true]);
        assert_eq!(fs::read_dir(&jobs.folder).unwrap().count(), 1);
        let _ = fs::remove_dir_all(&jobs.folder);
    }
}
