//! Disk-backed job bodies, in-memory scheduling indexes, and append-only mutations.
//! Locations in the index address payload bytes in the current journal generation.
use crate::{
    api::{self, Context, attr, defaults, number, text},
    error::{Error, Result},
};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    os::unix::fs::FileExt as Positional,
    path::{Path, PathBuf},
};
use uuid::Uuid;

const MAGIC: &[u8; 8] = b"WQLOG002";
const HEADER: usize = 20;
const MAX_FRAME: usize = 16 * 1024 * 1024;
const COMPACT_AT: u64 = 8 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
struct JobState {
    queue: u64,
    id: String,
    sent: i64,
    ready: i64,
    expires: i64,
    count: i64,
    first: i64,
    receipt: Option<String>,
}
#[derive(Serialize, Deserialize)]
enum Record {
    Queue(u64, String, Value),
    Drop(u64),
    Purge(u64),
    Put(u64, JobState),
    Lease(u64, i64, i64, i64, String),
    Move(u64, u64, i64, i64),
    Visibility(u64, i64),
    Delete(u64),
}
#[derive(Clone, Copy)]
struct Location {
    offset: u64,
    len: u32,
    crc: u32,
}
struct Entry {
    state: JobState,
    body: Location,
}
struct Queue {
    name: String,
    attrs: std::sync::Arc<Value>,
    ready: BTreeSet<(i64, u64)>,
}
#[derive(Default)]
struct Index {
    queues: HashMap<u64, Queue>,
    names: BTreeMap<String, u64>,
    jobs: HashMap<u64, Entry>,
    receipts: HashMap<String, u64>,
    expiry: BTreeSet<(i64, u64)>,
    next: u64,
    live_bytes: u64,
}
impl Index {
    fn allocate(&mut self) -> u64 {
        self.next += 1;
        self.next
    }
    fn remove(&mut self, seq: u64) -> Option<Entry> {
        let entry = self.jobs.remove(&seq)?;
        let s = &entry.state;
        self.queues
            .get_mut(&s.queue)
            .expect("queue")
            .ready
            .remove(&(s.ready, seq));
        if let Some(h) = &s.receipt {
            self.receipts.remove(h);
        }
        self.expiry.remove(&(s.expires, seq));
        self.live_bytes -= entry.body.len as u64;
        Some(entry)
    }
    fn insert(&mut self, seq: u64, entry: Entry) {
        let s = &entry.state;
        self.queues
            .get_mut(&s.queue)
            .expect("queue")
            .ready
            .insert((s.ready, seq));
        self.expiry.insert((s.expires, seq));
        if let Some(h) = &s.receipt {
            self.receipts.insert(h.clone(), seq);
        }
        self.live_bytes += entry.body.len as u64;
        self.jobs.insert(seq, entry);
    }
    fn apply(&mut self, event: Record, body: Location) {
        match event {
            Record::Queue(id, name, attrs) => {
                self.next = self.next.max(id);
                if let Some(q) = self.queues.get_mut(&id) {
                    let retention = attr(&attrs, "MessageRetentionPeriod");
                    let changed = retention != attr(&q.attrs, "MessageRetentionPeriod");
                    q.attrs = attrs.into();
                    if changed {
                        for &(_, seq) in &q.ready {
                            let s = &mut self.jobs.get_mut(&seq).unwrap().state;
                            self.expiry.remove(&(s.expires, seq));
                            s.expires = s.sent + retention * 1000;
                            self.expiry.insert((s.expires, seq));
                        }
                    }
                } else {
                    self.names.insert(name.clone(), id);
                    self.queues.insert(
                        id,
                        Queue {
                            name,
                            attrs: attrs.into(),
                            ready: BTreeSet::new(),
                        },
                    );
                }
            }
            Record::Drop(id) | Record::Purge(id) => {
                while let Some(&(_, seq)) = self.queues[&id].ready.first() {
                    self.remove(seq);
                }
                if matches!(event, Record::Drop(_)) {
                    let q = self.queues.remove(&id).unwrap();
                    self.names.remove(&q.name);
                }
            }
            Record::Put(seq, state) => {
                self.next = self.next.max(seq);
                self.insert(seq, Entry { state, body });
            }
            Record::Delete(seq) => {
                self.remove(seq);
            }
            Record::Move(seq, q, ready, expires) => {
                let mut e = self.remove(seq).expect("message");
                let s = &mut e.state;
                s.queue = q;
                s.ready = ready;
                s.expires = expires;
                s.count = 0;
                s.first = 0;
                s.receipt = None;
                self.insert(seq, e);
            }
            Record::Lease(seq, ready, count, first, receipt) => {
                let s = &mut self.jobs.get_mut(&seq).expect("message").state;
                let schedule = &mut self.queues.get_mut(&s.queue).unwrap().ready;
                schedule.remove(&(s.ready, seq));
                schedule.insert((ready, seq));
                if let Some(old) = s.receipt.replace(receipt.clone()) {
                    self.receipts.remove(&old);
                }
                self.receipts.insert(receipt, seq);
                s.ready = ready;
                s.count = count;
                s.first = first;
            }
            Record::Visibility(seq, ready) => {
                let s = &mut self.jobs.get_mut(&seq).expect("message").state;
                let schedule = &mut self.queues.get_mut(&s.queue).unwrap().ready;
                schedule.remove(&(s.ready, seq));
                schedule.insert((ready, seq));
                s.ready = ready;
            }
        }
    }
}

fn frame(mut dest: impl Write, offset: u64, record: &Record, body: &[u8]) -> Result<Location> {
    let meta = serde_json::to_vec(record).map_err(Error::internal)?;
    let mut head = [0u8; HEADER];
    head[..4].copy_from_slice(&(meta.len() as u32).to_le_bytes());
    head[4..8].copy_from_slice(&(body.len() as u32).to_le_bytes());
    let mut crc = crc32fast::Hasher::new();
    crc.update(&head[..8]);
    crc.update(&meta);
    head[8..12].copy_from_slice(&crc.finalize().to_le_bytes());
    let crc = crc32fast::hash(body);
    head[12..16].copy_from_slice(&crc.to_le_bytes());
    let header_crc = crc32fast::hash(&head[..16]);
    head[16..].copy_from_slice(&header_crc.to_le_bytes());
    dest.write_all(&head)?;
    dest.write_all(&meta)?;
    dest.write_all(body)?;
    Ok(Location {
        offset: offset + (HEADER + meta.len()) as u64,
        len: body.len() as u32,
        crc,
    })
}

pub struct Journal {
    dir: PathBuf,
    file: File,
    sync_file: std::sync::Arc<File>,
    _lock: File,
    index: Index,
    end: u64,
    pending: Vec<u8>,
}
impl Journal {
    pub fn open(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("writer.lock"))?;
        lock.try_lock_exclusive()
            .map_err(|_| Error::invalid("Data directory already in use"))?;
        if dir.join("queue.sqlite3").exists() {
            return Err(Error::invalid("This directory contains a SQLite queue"));
        }
        let path = dir.join("queue.journal");
        let file = match OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
        {
            Ok(mut f) => {
                f.write_all(MAGIC)?;
                f.sync_all()?;
                File::open(dir)?.sync_all()?;
                f
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                OpenOptions::new().read(true).write(true).open(path)?
            }
            Err(e) => return Err(e.into()),
        };
        let mut store = Self {
            dir: dir.into(),
            sync_file: std::sync::Arc::new(file.try_clone()?),
            file,
            _lock: lock,
            index: Index::default(),
            end: 0,
            pending: Vec::new(),
        };
        store.recover()?;
        // A power loss before rename leaves the old journal authoritative.
        // Reclaim the uninstalled copy after validating the active generation.
        match fs::remove_file(dir.join("queue.compacting")) {
            Ok(()) => File::open(dir)?.sync_all()?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(store)
    }
    fn recover(&mut self) -> Result<()> {
        self.file.rewind()?;
        let length = self.file.metadata()?.len();
        let mut rd = BufReader::new(&self.file);
        let mut magic = [0; 8];
        rd.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err(Error::invalid("Unrecognized journal version"));
        }
        let mut idx = Index::default();
        let mut offset = 8;
        while length - offset >= HEADER as u64 {
            let mut head = [0; HEADER];
            rd.read_exact(&mut head)?;
            let word = |i: usize| u32::from_le_bytes(head[i..i + 4].try_into().unwrap());
            if crc32fast::hash(&head[..16]) != word(16) {
                return Err(Error::internal("Journal header checksum mismatch"));
            }
            let (ml, bl) = (word(0) as usize, word(4) as usize);
            if ml + bl > MAX_FRAME {
                return Err(Error::invalid("Invalid journal frame size"));
            }
            if length - offset < (HEADER + ml + bl) as u64 {
                break;
            }
            let mut meta = vec![0; ml];
            rd.read_exact(&mut meta)?;
            let mut crc = crc32fast::Hasher::new();
            crc.update(&head[..8]);
            crc.update(&meta);
            let mut body = vec![0; bl];
            rd.read_exact(&mut body)?;
            if crc.finalize() != word(8) || crc32fast::hash(&body) != word(12) {
                return Err(Error::invalid("Journal checksum mismatch"));
            }
            let rec = serde_json::from_slice(&meta).map_err(Error::internal)?;
            let pos = Location {
                offset: offset + (HEADER + ml) as u64,
                len: bl as u32,
                crc: word(12),
            };
            idx.apply(rec, pos);
            offset = pos.offset + bl as u64;
        }
        if offset < length {
            self.file.set_len(offset)?;
            self.file.sync_data()?;
        }
        self.file.seek(SeekFrom::Start(offset))?;
        self.end = offset;
        self.index = idx;
        self.pending.clear();
        Ok(())
    }
    fn record(&mut self, r: Record, body: &[u8]) -> Result<()> {
        let offset = self.end + self.pending.len() as u64;
        let pos = frame(&mut self.pending, offset, &r, body)?;
        self.index.apply(r, pos);
        Ok(())
    }
    fn read(&self, p: Location) -> Result<Vec<u8>> {
        let mut b = vec![0; p.len as usize];
        if p.offset >= self.end {
            let i = (p.offset - self.end) as usize;
            b.copy_from_slice(&self.pending[i..i + p.len as usize]);
        } else {
            self.file.read_exact_at(&mut b, p.offset)?;
        }
        if crc32fast::hash(&b) != p.crc {
            return Err(Error::internal("Job body checksum mismatch"));
        }
        Ok(b)
    }
    pub fn append_pending(&mut self) -> Result<Option<std::sync::Arc<File>>> {
        if self.pending.is_empty() {
            return Ok(None);
        }
        timed!(APPEND, self.file.write_all(&self.pending))?;
        self.end += self.pending.len() as u64;
        self.pending.clear();
        Ok(Some(self.sync_file.clone()))
    }
    fn flush(&mut self) -> Result<()> {
        if let Some(f) = self.append_pending()? {
            f.sync_data()?;
        }
        Ok(())
    }
    pub fn rollback(&mut self) -> Result<()> {
        self.file.set_len(self.end)?;
        self.file.sync_data()?;
        self.recover()
    }
    pub fn maintain(&mut self, now: i64) -> Result<()> {
        // Expiry is derived from wall time. Record removals, so a retention change
        // or a later replay cannot resurrect messages that have already expired.
        while let Some(&(time, seq)) = self.index.expiry.first() {
            if time > now {
                break;
            }
            self.record(Record::Delete(seq), &[])?;
        }
        self.flush()?;
        if self.end > COMPACT_AT
            && self.end
                > 4 * (self.index.live_bytes
                    + self.index.jobs.len() as u64 * 192
                    + self.index.queues.len() as u64 * 256)
        {
            timed!(COMPACT, self.compact())?;
        }
        Ok(())
    }
    fn compact(&mut self) -> Result<()> {
        let tmp = self.dir.join("queue.compacting");
        let mut next = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&tmp)?;
        let mut locations = Vec::with_capacity(self.index.jobs.len());
        {
            let mut out = BufWriter::new(&mut next);
            out.write_all(MAGIC)?;
            let mut off = 8;
            for (id, q) in &self.index.queues {
                off = frame(
                    &mut out,
                    off,
                    &Record::Queue(*id, q.name.clone(), (*q.attrs).clone()),
                    &[],
                )?
                .offset;
            }
            for (&id, e) in &self.index.jobs {
                let b = self.read(e.body)?;
                let p = frame(&mut out, off, &Record::Put(id, e.state.clone()), &b)?;
                off = p.offset + p.len as u64;
                locations.push((id, p));
            }
            out.flush()?;
        }
        next.sync_all()?;
        #[cfg(test)]
        interrupt_compaction("synced");
        let end = next.stream_position()?;
        let sync_file = std::sync::Arc::new(next.try_clone()?);
        fs::rename(tmp, self.dir.join("queue.journal"))?;
        #[cfg(test)]
        interrupt_compaction("renamed");
        self.file = next;
        self.sync_file = sync_file;
        self.end = end;
        for (id, p) in locations {
            self.index.jobs.get_mut(&id).unwrap().body = p;
        }
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
    #[cfg(test)]
    pub fn run(&mut self, ctx: &Context, op: &str, p: &Value, now: i64) -> Result<Value> {
        let mut work = api::Work::prepare(op, p);
        let response = self.execute(ctx, op, p, now, &mut work)?;
        work.finish(p, response)
    }

    pub fn execute(
        &mut self,
        ctx: &Context,
        op: &str,
        p: &Value,
        now: i64,
        work: &mut api::Work,
    ) -> Result<Value> {
        if op == "_maintenance" {
            return Ok(json!({}));
        }
        if op == "ListQueues" {
            let prefix = p["QueueNamePrefix"].as_str().unwrap_or("");
            let after = p["NextToken"].as_str().unwrap_or("");
            let max = number(p.get("MaxResults"), 1000, 1, 1000, "MaxResults")? as usize;
            let names = self
                .index
                .names
                .keys()
                .filter(|n| n.as_str() > after && n.starts_with(prefix))
                .take(max + 1)
                .collect::<Vec<_>>();
            let mut out =
                json!({"QueueUrls":names.iter().take(max).map(|n|ctx.url(n)).collect::<Vec<_>>()});
            if names.len() > max {
                out["NextToken"] = json!(names[max - 1]);
            }
            return Ok(out);
        }
        let name = api::queue_name(op, p)?;
        let missing = || {
            Error::bad(
                "AWS.SimpleQueueService.NonExistentQueue",
                "Queue does not exist",
            )
        };
        if op == "CreateQueue" {
            if p.get("tags").is_some() {
                return Err(Error::invalid("Queue tags unsupported"));
            }
            let mut attrs = defaults();
            ctx.apply_attrs(&mut attrs, &p["Attributes"], name, |n| {
                self.index.names.get(n).map(|_| ()).ok_or_else(missing)
            })?;
            if let Some(q) = self.index.names.get(name) {
                if *self.index.queues[q].attrs != attrs {
                    return Err(Error::bad(
                        "QueueAlreadyExists",
                        "Queue exists with different attributes",
                    ));
                }
            } else {
                let id = self.index.allocate();
                self.record(Record::Queue(id, name.to_owned(), attrs), &[])?;
            }
            return Ok(json!({"QueueUrl":ctx.url(name)}));
        }
        let q = *self.index.names.get(name).ok_or_else(missing)?;
        let a = self.index.queues[&q].attrs.clone();
        match op {
            "GetQueueUrl" => Ok(json!({"QueueUrl":ctx.url(name)})),
            "DeleteQueue" | "PurgeQueue" => {
                self.record(
                    if op == "DeleteQueue" {
                        Record::Drop(q)
                    } else {
                        Record::Purge(q)
                    },
                    &[],
                )?;
                Ok(json!({}))
            }
            "SetQueueAttributes" => {
                let mut attrs = (*a).clone();
                ctx.apply_attrs(&mut attrs, &p["Attributes"], name, |n| {
                    self.index.names.get(n).map(|_| ()).ok_or_else(missing)
                })?;
                self.record(Record::Queue(q, name.into(), attrs), &[])?;
                Ok(json!({}))
            }
            "GetQueueAttributes" => {
                let names = p["AttributeNames"].as_array();
                let mut attrs = (*a).clone();
                attrs["QueueArn"] = json!(ctx.arn(name));
                let mut ready = 0;
                let mut leased = 0;
                let mut delayed = 0;
                for (_, seq) in &self.index.queues[&q].ready {
                    let s = &self.index.jobs[seq].state;
                    if s.expires <= now {
                        continue;
                    }
                    if s.ready <= now {
                        ready += 1;
                    } else if s.receipt.is_some() {
                        leased += 1;
                    } else {
                        delayed += 1;
                    }
                }
                for (k, n) in [
                    ("ApproximateNumberOfMessages", ready),
                    ("ApproximateNumberOfMessagesNotVisible", leased),
                    ("ApproximateNumberOfMessagesDelayed", delayed),
                ] {
                    attrs[k] = json!(n.to_string());
                }
                attrs
                    .as_object_mut()
                    .unwrap()
                    .retain(|k, _| names.is_some_and(|ns| ns.iter().any(|n| n == "All" || n == k)));
                Ok(json!({"Attributes":attrs}))
            }
            "ReceiveMessage" => timed!(RECEIVE, self.receive(q, &a, p, now, work)),
            "SendMessage" => timed!(SEND, self.single(q, &a, op, p, now, work)),
            "DeleteMessage" => timed!(DELETE, self.single(q, &a, op, p, now, work)),
            "ChangeMessageVisibility" => self.single(q, &a, op, p, now, work),
            "SendMessageBatch" | "DeleteMessageBatch" | "ChangeMessageVisibilityBatch" => {
                let entries = api::batch_entries(op, p)?;
                let mut ok = Vec::new();
                let mut failed = Vec::new();
                for e in entries {
                    match self.single(q,&a,op.trim_end_matches("Batch"),e,now,work){
                        Ok(mut v)=>{v["Id"]=e["Id"].clone();ok.push(v);}
                        Err(err) if err.status==400=>failed.push(json!({"Id":e["Id"],"Code":err.code,"Message":err.message,"SenderFault":true})),
                        Err(err)=>return Err(err)
                    }
                }
                Ok(json!({"Successful":ok,"Failed":failed}))
            }
            _ => Err(Error::bad(
                "UnsupportedOperation",
                "Unsupported SQS operation",
            )),
        }
    }
    fn single(
        &mut self,
        q: u64,
        a: &Value,
        op: &str,
        p: &Value,
        now: i64,
        work: &mut api::Work,
    ) -> Result<Value> {
        if op == "SendMessage" {
            let (payload, delay) = work.take_send(p, a)?;
            let id = Uuid::new_v4().to_string();
            let mut out = json!({"MessageId":id,"MD5OfMessageBody":payload.digest});
            if let Some(md5) = payload.attribute_digest {
                out["MD5OfMessageAttributes"] = json!(md5);
            }
            let state = JobState {
                queue: q,
                id,
                sent: now,
                ready: now + 1000 * delay,
                expires: now + 1000 * attr(a, "MessageRetentionPeriod"),
                count: 0,
                first: 0,
                receipt: None,
            };
            let seq = self.index.allocate();
            self.record(Record::Put(seq, state), &payload.bytes)?;
            return Ok(out);
        }
        let h = text(p, "ReceiptHandle")?;
        let seq = self.index.receipts.get(h).copied().filter(|id| {
            let s = &self.index.jobs[id].state;
            s.queue == q && s.ready > now && s.expires > now
        });
        if op == "DeleteMessage" {
            if let Some(seq) = seq {
                self.record(Record::Delete(seq), &[])?;
            }
        } else {
            let vis = number(
                Some(&p["VisibilityTimeout"]),
                0,
                0,
                43200,
                "VisibilityTimeout",
            )?;
            let seq = seq.ok_or_else(|| {
                Error::bad("ReceiptHandleIsInvalid", "Receipt is no longer active")
            })?;
            self.record(Record::Visibility(seq, now + 1000 * vis), &[])?;
        }
        Ok(json!({}))
    }
    fn receive(
        &mut self,
        q: u64,
        a: &Value,
        p: &Value,
        now: i64,
        work: &mut api::Work,
    ) -> Result<Value> {
        let max = number(
            p.get("MaxNumberOfMessages"),
            1,
            1,
            10,
            "MaxNumberOfMessages",
        )? as usize;
        let vis = number(
            p.get("VisibilityTimeout"),
            attr(a, "VisibilityTimeout"),
            0,
            43200,
            "VisibilityTimeout",
        )?;
        let wait = number(
            p.get("WaitTimeSeconds"),
            attr(a, "ReceiveMessageWaitTimeSeconds"),
            0,
            20,
            "WaitTimeSeconds",
        )?;
        let dlq = a["RedrivePolicy"]
            .as_str()
            .map(serde_json::from_str::<Value>)
            .transpose()
            .map_err(Error::internal)?;
        let ids: Vec<_> = self.index.queues[&q]
            .ready
            .iter()
            .take_while(|(t, _)| *t <= now)
            .filter(|(_, id)| self.index.jobs[id].state.expires > now)
            .take(max)
            .map(|(_, id)| *id)
            .collect();
        work.deliveries.reserve(ids.len());
        let mut moved = false;
        for id in ids {
            let e = &self.index.jobs[&id];
            let s = &e.state;
            if let Some(pol) = &dlq
                && s.count >= number(pol.get("maxReceiveCount"), 1, 1, 1000, "maxReceiveCount")?
                && let Some(dest) = self.index.names.get(
                    text(pol, "deadLetterTargetArn")?
                        .rsplit(':')
                        .next()
                        .unwrap_or(""),
                )
            {
                let exp =
                    s.sent + 1000 * attr(&self.index.queues[dest].attrs, "MessageRetentionPeriod");
                self.record(Record::Move(id, *dest, now, exp), &[])?;
                moved = true;
                continue;
            }
            let body = serde_json::from_slice(&self.read(e.body)?).map_err(Error::internal)?;
            let h = Uuid::new_v4().to_string();
            let count = s.count + 1;
            let first = if s.count == 0 { now } else { s.first };
            work.deliveries.push(api::Delivery {
                payload: body,
                id: s.id.clone(),
                receipt: h.clone(),
                sent: s.sent,
                count,
                first,
            });
            self.record(Record::Lease(id, now + 1000 * vis, count, first, h), &[])?;
        }
        let empty = work.deliveries.is_empty();
        let mut out = json!({});
        if empty {
            out["Messages"] = Value::Array(Vec::new());
        }
        if moved {
            out["_notify"] = json!(true);
        }
        if empty && wait > 0 {
            out["_wait"] = json!(wait);
            let next = self.index.queues[&q]
                .ready
                .iter()
                .find(|(_, id)| self.index.jobs[id].state.expires > now);
            out["_next"] = json!(next.map(|(t, _)| (t - now).max(1)));
        } else if !empty && vis < 20 {
            out["_recheck"] = json!(true);
        }
        Ok(out)
    }
}
#[cfg(test)]
fn interrupt_compaction(point: &str) {
    if std::env::var("WQ_JOURNAL_CUT").as_deref() == Ok(point) {
        std::process::exit(86);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_interruption_preserves_active_leases() {
        if let Some(path) = std::env::var_os("WQ_JOURNAL_FIXTURE") {
            Journal::open(Path::new(&path)).unwrap().compact().unwrap();
            panic!("expected interruption");
        }
        let ctx = Context {
            base: "http://localhost".into(),
            region: "us-east-1".into(),
        };
        for cut in ["synced", "renamed"] {
            let path = std::env::temp_dir().join(format!("journal-cut-{}", Uuid::new_v4()));
            let mut j = Journal::open(&path).unwrap();
            let url = j
                .run(&ctx, "CreateQueue", &json!({"QueueName":"q"}), 100)
                .unwrap()["QueueUrl"]
                .clone();
            for body in ["completed", "in-flight"] {
                j.run(
                    &ctx,
                    "SendMessage",
                    &json!({"QueueUrl":url,"MessageBody":body}),
                    100,
                )
                .unwrap();
            }
            let args = json!({"QueueUrl":url,"MaxNumberOfMessages":2});
            let jobs = j.run(&ctx, "ReceiveMessage", &args, 110).unwrap()["Messages"].clone();
            j.run(
                &ctx,
                "DeleteMessage",
                &json!({"QueueUrl":url,"ReceiptHandle":jobs[0]["ReceiptHandle"]}),
                120,
            )
            .unwrap();
            j.flush().unwrap();
            drop(j);
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "journal::tests::compact_interruption_preserves_active_leases",
                ])
                .env("WQ_JOURNAL_FIXTURE", &path)
                .env("WQ_JOURNAL_CUT", cut)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(86));
            let mut j = Journal::open(&path).unwrap();
            assert!(!path.join("queue.compacting").exists());
            assert_eq!(
                j.run(&ctx, "ReceiveMessage", &args, 150).unwrap()["Messages"],
                json!([])
            );
            let retry = j.run(&ctx, "ReceiveMessage", &args, 40000).unwrap()["Messages"].clone();
            assert_eq!(retry.as_array().unwrap().len(), 1);
            assert_eq!(retry[0]["Body"], "in-flight");
            drop(j);
            fs::remove_dir_all(path).unwrap();
        }
    }

    #[test]
    fn replay_after_compaction_and_incomplete_append() {
        let path = std::env::temp_dir().join(format!("queue-journal-{}", Uuid::new_v4()));
        let ctx = Context {
            base: "http://localhost".into(),
            region: "us-east-1".into(),
        };
        let mut j = Journal::open(&path).unwrap();
        assert!(Journal::open(&path).is_err());
        #[cfg(feature = "sqlite")]
        assert!(crate::db::Db::open(&path, false).is_err());
        let q = j
            .run(&ctx, "CreateQueue", &json!({"QueueName":"q"}), 1000)
            .unwrap()["QueueUrl"]
            .clone();
        let send = json!({"QueueUrl":q,"MessageBody":"pinned"});
        j.run(&ctx, "SendMessage", &send, 1000).unwrap();
        let receive = json!({"QueueUrl":q});
        let first = j.run(&ctx, "ReceiveMessage", &receive, 1010).unwrap()["Messages"][0].clone();
        j.flush().unwrap();
        j.compact().unwrap();
        j.run(&ctx, "SendMessage", &send, 1020).unwrap();
        j.file.write_all(&j.pending[..j.pending.len() - 1]).unwrap();
        drop(j);
        let mut j = Journal::open(&path).unwrap();
        assert_eq!(
            j.run(&ctx, "ReceiveMessage", &receive, 1030).unwrap()["Messages"],
            json!([])
        );
        let retry = j.run(&ctx, "ReceiveMessage", &receive, 40000).unwrap()["Messages"][0].clone();
        assert_eq!(first["MessageId"], retry["MessageId"]);
        assert_ne!(first["ReceiptHandle"], retry["ReceiptHandle"]);
        for handle in [
            first["ReceiptHandle"].clone(),
            retry["ReceiptHandle"].clone(),
        ] {
            j.run(
                &ctx,
                "DeleteMessage",
                &json!({"QueueUrl":q,"ReceiptHandle":handle}),
                40001,
            )
            .unwrap();
        }
        j.flush().unwrap();
        drop(j);
        let mut j = Journal::open(&path).unwrap();
        assert_eq!(
            j.run(&ctx, "ReceiveMessage", &receive, 100000).unwrap()["Messages"],
            json!([])
        );
        drop(j);
        fs::remove_dir_all(path).unwrap();
    }
}
