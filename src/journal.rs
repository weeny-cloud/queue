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

#[path = "journal_fifo.rs"]
mod fifo;
#[path = "journal_redrive.rs"]
mod redrive;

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fifo: Option<fifo::Message>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fair_group: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct AttemptLease {
    seq: u64,
    ready: i64,
    count: i64,
    first: i64,
    receipt: String,
}

#[derive(Serialize, Deserialize)]
enum Record {
    Queue(u64, String, Value),
    Retention(u64, String, Value, i64),
    Drop(u64),
    Purge(u64),
    Put(u64, JobState),
    FairPut(u64, JobState),
    Lease(u64, i64, i64, i64, String),
    Move(u64, u64, i64, i64),
    Visibility(u64, i64),
    Delete(u64),
    HighWater(u64),
    Dedup(u64, (String, String), fifo::Confirmation),
    FifoPut(u64, JobState, (String, String), fifo::Confirmation),
    Attempt(u64, String, fifo::Attempt),
    ReceiveAttempt(u64, String, i64, Vec<AttemptLease>),
    Relocate(u64, u64, JobState),
    MoveTask(u64, redrive::Task),
    Replay(u64, redrive::Task, u64, u64, JobState),
}
impl Record {
    fn standard_put(seq: u64, state: JobState) -> Self {
        // Older binaries must refuse grouped Standard records on replay rather
        // than discard tenant metadata while compacting them.
        if state.fair_group.is_some() {
            Self::FairPut(seq, state)
        } else {
            Self::Put(seq, state)
        }
    }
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
    tag_bytes: u64,
    ready: BTreeSet<(i64, u64)>,
    fifo: Option<fifo::QueueState>,
    fair: Option<FairQueue>,
}
// Index partitions only after a queue first receives a tenant-labelled message.
#[derive(Default)]
struct FairQueue {
    groups: BTreeMap<String, BTreeSet<(i64, u64)>>,
    ungrouped: BTreeSet<(i64, u64)>,
    leases: BTreeSet<(i64, u64)>,
}

impl FairQueue {
    fn insert(&mut self, seq: u64, state: &JobState) {
        let position = (state.ready, seq);
        if let Some(group) = &state.fair_group {
            self.groups
                .entry(group.clone())
                .or_default()
                .insert(position);
        } else {
            self.ungrouped.insert(position);
        }
        if state.receipt.is_some() {
            self.leases.insert(position);
        }
    }

    fn remove(&mut self, seq: u64, state: &JobState) {
        let position = (state.ready, seq);
        if let Some(group) = &state.fair_group {
            let entries = self.groups.get_mut(group).expect("indexed tenant");
            entries.remove(&position);
            if entries.is_empty() {
                self.groups.remove(group);
            }
        } else {
            self.ungrouped.remove(&position);
        }
        if state.receipt.is_some() {
            self.leases.remove(&position);
        }
    }
}

#[derive(Default)]
struct Index {
    queues: HashMap<u64, Queue>,
    names: BTreeMap<String, u64>,
    jobs: HashMap<u64, Entry>,
    receipts: HashMap<String, u64>,
    expiry: BTreeSet<(i64, u64)>,
    moves: BTreeMap<u64, std::collections::VecDeque<redrive::Task>>,
    next: u64,
    live_bytes: u64,
}
impl Index {
    fn receive_standard(&self, q: u64, max: usize, now: i64) -> Vec<u64> {
        let queue = &self.queues[&q];
        let ready = queue
            .ready
            .range(..=(now, u64::MAX))
            .filter(|(_, seq)| self.jobs[seq].state.expires > now);
        let Some(fair) = &queue.fair else {
            return ready.take(max).map(|(_, seq)| *seq).collect();
        };
        if fair.groups.is_empty() {
            return ready.take(max).map(|(_, seq)| *seq).collect();
        }
        let mut leases = HashMap::<&str, usize>::new();
        let mut total = 0;
        for (_, seq) in fair.leases.range((
            std::ops::Bound::Excluded((now, u64::MAX)),
            std::ops::Bound::Unbounded,
        )) {
            let state = &self.jobs[seq].state;
            if state.expires > now {
                total += 1;
                if let Some(group) = &state.fair_group {
                    *leases.entry(group).or_default() += 1;
                }
            }
        }
        leases.retain(|_, count| *count >= 30 && *count > total / 10);
        if leases.is_empty() {
            return ready.take(max).map(|(_, seq)| *seq).collect();
        }
        let mut candidates = std::collections::BinaryHeap::with_capacity(max + 1);
        for (weight, entries) in
            std::iter::once((0, &fair.ungrouped)).chain(fair.groups.iter().map(
                |(group, entries)| (leases.get(group.as_str()).copied().unwrap_or(0), entries),
            ))
        {
            for &(time, seq) in entries
                .range(..=(now, u64::MAX))
                .filter(|(_, seq)| self.jobs[seq].state.expires > now)
                .take(max)
            {
                candidates.push((weight, time, seq));
                if candidates.len() > max {
                    candidates.pop();
                }
            }
        }
        candidates
            .into_sorted_vec()
            .into_iter()
            .map(|(_, _, seq)| seq)
            .collect()
    }

    fn allocate(&mut self) -> u64 {
        self.next += 1;
        self.next
    }
    fn remove(&mut self, seq: u64) -> Option<Entry> {
        let entry = self.jobs.remove(&seq)?;
        let s = &entry.state;
        let queue = self.queues.get_mut(&s.queue).expect("queue");
        queue.ready.remove(&(s.ready, seq));
        if let Some(fair) = &mut queue.fair {
            fair.remove(seq, s);
        }
        if let Some(h) = &s.receipt {
            self.receipts.remove(h);
        }
        if let Some(fifo) = &mut queue.fifo {
            fifo.update(s, seq, &self.jobs, false);
        }
        self.expiry.remove(&(s.expires, seq));
        self.live_bytes -= entry.body.len as u64;
        Some(entry)
    }
    fn insert(&mut self, seq: u64, entry: Entry) {
        let s = &entry.state;
        let queue = self.queues.get_mut(&s.queue).expect("queue");
        if s.fair_group.is_some() && queue.fair.is_none() {
            let mut fair = FairQueue::default();
            for &(_, existing) in &queue.ready {
                fair.insert(existing, &self.jobs[&existing].state);
            }
            queue.fair = Some(fair);
        }
        queue.ready.insert((s.ready, seq));
        if let Some(fair) = &mut queue.fair {
            fair.insert(seq, s);
        }
        if let Some(fifo) = &mut queue.fifo {
            fifo.update(s, seq, &self.jobs, true);
        }
        self.expiry.insert((s.expires, seq));
        if let Some(h) = &s.receipt {
            self.receipts.insert(h.clone(), seq);
        }
        self.live_bytes += entry.body.len as u64;
        self.jobs.insert(seq, entry);
    }
    fn apply(&mut self, event: Record, body: Location) {
        match event {
            Record::Retention(q, name, attrs, time) => {
                let retention_ms = 1000 * attr(&attrs, "MessageRetentionPeriod");
                let expired: Vec<_> = self.queues[&q]
                    .ready
                    .iter()
                    .filter_map(|&(_, seq)| {
                        let job = &self.jobs[&seq].state;
                        (job.expires <= time || job.sent + retention_ms <= time).then_some(seq)
                    })
                    .collect();
                for seq in expired {
                    self.remove(seq);
                }
                self.apply(Record::Queue(q, name, attrs), body);
            }
            Record::Queue(id, name, attrs) => {
                let tag_bytes = attrs
                    .get(api::TAG_METADATA)
                    .map_or(0, |tags| tags.to_string().len() as u64);
                self.next = self.next.max(id);
                if let Some(q) = self.queues.get_mut(&id) {
                    let retention = attr(&attrs, "MessageRetentionPeriod");
                    let changed = retention != attr(&q.attrs, "MessageRetentionPeriod");
                    let delay = attr(&attrs, "DelaySeconds");
                    let reschedule = q.fifo.is_some() && delay != attr(&q.attrs, "DelaySeconds");
                    q.attrs = attrs.into();
                    q.tag_bytes = tag_bytes;
                    if changed {
                        for &(_, seq) in &q.ready {
                            let s = &mut self.jobs.get_mut(&seq).unwrap().state;
                            self.expiry.remove(&(s.expires, seq));
                            s.expires = s.sent + retention * 1000;
                            self.expiry.insert((s.expires, seq));
                        }
                    }
                    if reschedule {
                        let updates: Vec<_> = q
                            .ready
                            .iter()
                            .filter_map(|(_, seq)| {
                                let state = &self.jobs[seq].state;
                                (state.count == 0).then_some((*seq, state.sent + 1000 * delay))
                            })
                            .collect();
                        for (seq, ready) in updates {
                            self.apply(Record::Visibility(seq, ready), body);
                        }
                    }
                } else {
                    self.names.insert(name.clone(), id);
                    self.queues.insert(
                        id,
                        Queue {
                            name,
                            fifo: api::is_fifo(&attrs).then(fifo::QueueState::default),
                            attrs: attrs.into(),
                            tag_bytes,
                            ready: BTreeSet::new(),
                            fair: None,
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
                    self.moves.remove(&id);
                }
            }
            Record::FifoPut(seq, state, key, ack) => {
                self.apply(Record::Dedup(state.queue, key, ack), body);
                self.apply(Record::Put(seq, state), body);
            }
            Record::Put(seq, state) | Record::FairPut(seq, state) => {
                self.next = self.next.max(seq);
                self.insert(seq, Entry { state, body });
            }
            Record::Delete(seq) => {
                self.remove(seq);
            }
            Record::Move(seq, q, ready, expires) => {
                let mut e = self.remove(seq).expect("message");
                let s = &mut e.state;
                s.origin = Some(s.queue);
                s.queue = q;
                s.ready = ready;
                s.expires = expires;
                s.count = 0;
                s.first = 0;
                s.receipt = None;
                self.insert(seq, e);
            }
            Record::Relocate(old, seq, state) => {
                let e = self.remove(old).expect("message to move");
                self.next = self.next.max(seq);
                self.insert(
                    seq,
                    Entry {
                        state,
                        body: e.body,
                    },
                );
            }
            Record::MoveTask(q, task) => task.save(self.moves.entry(q).or_default()),
            Record::Replay(q, task, old, seq, state) => {
                self.apply(Record::Relocate(old, seq, state), body);
                self.apply(Record::MoveTask(q, task), body);
            }
            Record::HighWater(next) => self.next = self.next.max(next),
            Record::Dedup(q, key, value) => {
                self.queues
                    .get_mut(&q)
                    .unwrap()
                    .fifo
                    .as_mut()
                    .unwrap()
                    .dedup
                    .insert(key, value);
            }
            Record::Attempt(q, token, value) => {
                self.queues
                    .get_mut(&q)
                    .unwrap()
                    .fifo
                    .as_mut()
                    .unwrap()
                    .attempts
                    .insert(token, value);
            }
            Record::ReceiveAttempt(q, token, expires, leases) => {
                let mut jobs = Vec::with_capacity(leases.len());
                for lease in leases {
                    jobs.push((lease.seq, lease.receipt.clone(), lease.ready));
                    self.apply(
                        Record::Lease(
                            lease.seq,
                            lease.ready,
                            lease.count,
                            lease.first,
                            lease.receipt,
                        ),
                        body,
                    );
                }
                self.apply(
                    Record::Attempt(q, token, fifo::Attempt { expires, jobs }),
                    body,
                );
            }
            Record::Lease(seq, ready, count, first, receipt) => {
                let state = &self.jobs[&seq].state;
                if state.fifo.is_some() || self.queues[&state.queue].fair.is_some() {
                    let mut entry = self.remove(seq).expect("leased message");
                    entry.state.receipt = Some(receipt);
                    entry.state.ready = ready;
                    entry.state.count = count;
                    entry.state.first = first;
                    self.insert(seq, entry);
                    return;
                }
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
                let state = &self.jobs[&seq].state;
                if state.fifo.is_some() || self.queues[&state.queue].fair.is_some() {
                    let mut entry = self.remove(seq).expect("visible message");
                    entry.state.ready = ready;
                    self.insert(seq, entry);
                    return;
                }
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
    #[cfg(feature = "cluster")]
    request_nonce: Option<(u128, u64)>,
    legacy_request: bool,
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
        if dir.join("raft.identity").exists() {
            return Err(Error::invalid("This is a cluster data directory"));
        }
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
            #[cfg(feature = "cluster")]
            request_nonce: None,
            legacy_request: false,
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
    pub fn maintain(&mut self, now: i64) -> Result<bool> {
        self.expire(now)?;
        let live_retry_bytes: u64 = self
            .index
            .queues
            .values_mut()
            .filter_map(|queue| queue.fifo.as_mut())
            .map(|fifo| fifo.prune_retry_state(now))
            .sum();
        let moved = self.advance_moves(now)?;
        self.flush()?;
        if self.end > COMPACT_AT {
            let queue_metadata: u64 = self.index.queues.values().map(|q| 256 + q.tag_bytes).sum();
            if self.end
                > 4 * (self.index.live_bytes
                    + self.index.jobs.len() as u64 * 192
                    + queue_metadata
                    + live_retry_bytes)
            {
                timed!(COMPACT, self.compact())?;
            }
        }
        Ok(moved)
    }
    fn expire(&mut self, now: i64) -> Result<()> {
        // Store expiry so a retention change after restart cannot resurrect a job.
        while let Some(&(time, seq)) = self.index.expiry.first() {
            if time > now {
                break;
            }
            self.record(Record::Delete(seq), &[])?;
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
            let mut off = frame(&mut out, 8, &Record::HighWater(self.index.next), &[])?.offset;
            for (id, q) in &self.index.queues {
                off = frame(
                    &mut out,
                    off,
                    &Record::Queue(*id, q.name.clone(), (*q.attrs).clone()),
                    &[],
                )?
                .offset;
                if let Some(fifo) = &q.fifo {
                    for (key, value) in &fifo.dedup {
                        off = frame(
                            &mut out,
                            off,
                            &Record::Dedup(*id, key.clone(), value.clone()),
                            &[],
                        )?
                        .offset;
                    }
                    for (token, attempt) in &fifo.attempts {
                        off = frame(
                            &mut out,
                            off,
                            &Record::Attempt(*id, token.clone(), attempt.clone()),
                            &[],
                        )?
                        .offset;
                    }
                }
            }
            for (&q, tasks) in &self.index.moves {
                for task in tasks.iter().rev() {
                    off = frame(&mut out, off, &Record::MoveTask(q, task.clone()), &[])?.offset;
                }
            }
            for (&id, e) in &self.index.jobs {
                let b = self.read(e.body)?;
                let p = frame(
                    &mut out,
                    off,
                    &Record::standard_put(id, e.state.clone()),
                    &b,
                )?;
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
    fn new_id(&mut self) -> String {
        #[cfg(feature = "cluster")]
        if let Some((nonce, offset)) = self.request_nonce.as_mut() {
            use sha2::{Digest, Sha256};
            *offset += 1;
            let mut hash = Sha256::new();
            hash.update(nonce.to_be_bytes());
            hash.update(offset.to_be_bytes());
            let digest = hash.finalize();
            let mut bytes: [u8; 16] = digest[..16].try_into().unwrap();
            bytes[6] = (bytes[6] & 15) | 0x40;
            bytes[8] = (bytes[8] & 63) | 0x80;
            return Uuid::from_bytes(bytes).to_string();
        }
        Uuid::new_v4().to_string()
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn apply_request(
        &mut self,
        ctx: &Context,
        request: &crate::cluster::Request,
        now: i64,
    ) -> Result<Value> {
        self.legacy_request = !request.aws_parity;
        self.request_nonce = Some((request.nonce, 0));
        let answer = if request.op == "_maintenance" {
            self.maintain(now).map(|moved| {
                if moved {
                    json!({"_notify":true})
                } else {
                    json!({})
                }
            })
        } else {
            self.run_with_batch_validation(
                ctx,
                &request.op,
                &request.args,
                now,
                request.reject_empty_fifo_batch,
            )
        };
        self.request_nonce = None;
        self.legacy_request = false;
        self.append_pending()?;
        answer
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn export(&mut self, mut out: impl Write) -> Result<()> {
        self.compact()?;
        let mut source = File::open(self.dir.join("queue.journal"))?;
        std::io::copy(&mut source, &mut out)?;
        Ok(())
    }
    pub fn run(&mut self, ctx: &Context, op: &str, p: &Value, now: i64) -> Result<Value> {
        self.run_with_batch_validation(ctx, op, p, now, true)
    }

    fn run_with_batch_validation(
        &mut self,
        ctx: &Context,
        op: &str,
        p: &Value,
        now: i64,
        reject_empty_fifo_batch: bool,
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
        if matches!(
            op,
            "StartMessageMoveTask" | "ListMessageMoveTasks" | "CancelMessageMoveTask"
        ) {
            return self.redrive(ctx, op, p, now);
        }
        let name = api::queue_name(op, p)?;
        let missing = || {
            Error::bad(
                "AWS.SimpleQueueService.NonExistentQueue",
                "Queue does not exist",
            )
        };
        if op == "CreateQueue" {
            if self.legacy_request && p.get("tags").is_some() {
                return Err(Error::invalid("Queue tags unsupported"));
            }
            let mut attrs = defaults();
            let common = fifo::queue_attrs(&mut attrs, &p["Attributes"], name, true)?;
            if name.ends_with(".fifo") && !api::is_fifo(&attrs) {
                return Err(Error::invalid(
                    "Set FifoQueue=true when creating a .fifo queue",
                ));
            }
            self.apply_attributes(ctx, &mut attrs, &common, name)?;
            if let Some(tags) = p.get("tags") {
                api::put_tags(&mut attrs, tags)?;
            }
            if let Some(q) = self.index.names.get(name) {
                if !api::same_queue_attributes(
                    &self.index.queues[q].attrs,
                    &attrs,
                    p.get("tags").is_some(),
                ) {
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
                let common = fifo::queue_attrs(&mut attrs, &p["Attributes"], name, false)?;
                self.apply_attributes(ctx, &mut attrs, &common, name)?;
                let record = if attr(&attrs, "MessageRetentionPeriod")
                    != attr(&a, "MessageRetentionPeriod")
                {
                    Record::Retention(q, name.into(), attrs, now)
                } else {
                    Record::Queue(q, name.into(), attrs)
                };
                self.record(record, &[])?;
                Ok(json!({}))
            }
            "ListQueueTags" if !self.legacy_request => Ok(api::tags_response(&a)),
            "TagQueue" | "UntagQueue" if !self.legacy_request => {
                let mut attrs = (*a).clone();
                if op == "TagQueue" {
                    api::put_tags(&mut attrs, &p["Tags"])?;
                } else {
                    api::remove_tags(&mut attrs, &p["TagKeys"])?;
                }
                self.record(Record::Queue(q, name.to_owned(), attrs), &[])?;
                Ok(json!({}))
            }
            "GetQueueAttributes" => {
                let names = p["AttributeNames"].as_array();
                let mut attrs = (*a).clone();
                attrs.as_object_mut().unwrap().remove(api::TAG_METADATA);
                attrs["QueueArn"] = json!(ctx.arn(name));
                if names.is_some_and(|names| {
                    names.iter().any(|name| {
                        name == "All"
                            || name
                                .as_str()
                                .is_some_and(|key| key.starts_with("Approximate"))
                    })
                }) {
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
                }
                attrs
                    .as_object_mut()
                    .unwrap()
                    .retain(|k, _| names.is_some_and(|ns| ns.iter().any(|n| n == "All" || n == k)));
                Ok(json!({"Attributes":attrs}))
            }
            "ReceiveMessage" => timed!(RECEIVE, self.receive(q, &a, p, now)),
            "SendMessage" => timed!(SEND, self.single(q, &a, op, p, now)),
            "DeleteMessage" => timed!(DELETE, self.single(q, &a, op, p, now)),
            "ChangeMessageVisibility" => self.single(q, &a, op, p, now),
            "SendMessageBatch" | "DeleteMessageBatch" | "ChangeMessageVisibilityBatch" => {
                api::run_batch(
                    op,
                    p,
                    reject_empty_fifo_batch && api::is_fifo(&a),
                    |operation, entry| self.single(q, &a, operation, entry, now),
                )
            }
            _ => Err(Error::bad(
                "UnsupportedOperation",
                "Unsupported SQS operation",
            )),
        }
    }
    fn apply_attributes(
        &self,
        ctx: &Context,
        attrs: &mut Value,
        common: &Value,
        name: &str,
    ) -> Result<()> {
        ctx.apply_attrs(attrs, common, name, |target| {
            let id = self
                .index
                .names
                .get(target)
                .ok_or_else(|| Error::invalid("Dead-letter queue does not exist"))?;
            if self.index.queues[id].fifo.is_some() != name.ends_with(".fifo") {
                return Err(Error::invalid("Dead-letter queue must have the same type"));
            }
            Ok(())
        })
    }
    fn single(&mut self, q: u64, a: &Value, op: &str, p: &Value, now: i64) -> Result<Value> {
        if op == "SendMessage" {
            if self.legacy_request && !api::is_fifo(a) && p.get("MessageGroupId").is_some() {
                return Err(Error::bad(
                    "UnsupportedOperation",
                    "Fair-queue group IDs and message system attributes are unsupported",
                ));
            }
            let group = api::fair_group(p, a)?;
            let (payload, md5, delay) = api::prepare_message(p, a)?;
            let fifo = self.index.queues[&q].fifo.as_ref();
            let meta = fifo
                .map(|_| fifo::message(p, a, p["MessageBody"].as_str().expect("prepared body")))
                .transpose()?;
            let dedup_key = meta.as_ref().map(|m| {
                let scope = if a["DeduplicationScope"] == "messageGroup" {
                    m.group.clone()
                } else {
                    String::new()
                };
                (scope, m.dedup.clone())
            });
            let saved = dedup_key
                .as_ref()
                .and_then(|k| fifo.and_then(|fifo| fifo.dedup.get(k)))
                .filter(|ack| ack.expires > now);
            let (id, seq, duplicate) = match saved {
                Some(ack) => (ack.id.clone(), ack.seq, true),
                None => (self.new_id(), self.index.allocate(), false),
            };
            let mut out = json!({"MessageId":id,"MD5OfMessageBody":payload.digest});
            if let Some(md5) = md5 {
                out["MD5OfMessageAttributes"] = json!(md5);
            }
            if dedup_key.is_some() {
                out["SequenceNumber"] = json!(seq.to_string());
            }
            if !duplicate {
                let state = JobState {
                    queue: q,
                    id,
                    sent: now,
                    ready: now + 1000 * delay,
                    expires: now + 1000 * attr(a, "MessageRetentionPeriod"),
                    count: 0,
                    first: 0,
                    receipt: None,
                    fifo: meta,
                    origin: None,
                    fair_group: group.map(str::to_owned),
                };
                let put = match dedup_key {
                    Some(key) => {
                        let ack = fifo::Confirmation {
                            expires: now + fifo::DEDUP_WINDOW,
                            seq,
                            id: state.id.clone(),
                        };
                        Record::FifoPut(seq, state, key, ack)
                    }
                    None => Record::standard_put(seq, state),
                };
                self.record(put, &serde_json::to_vec(&payload).map_err(Error::internal)?)?;
            }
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
    fn receive(&mut self, q: u64, a: &Value, p: &Value, now: i64) -> Result<Value> {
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
        let is_fifo = self.index.queues[&q].fifo.is_some();
        if is_fifo {
            self.expire(now)?;
        }
        let attempt = match p.get("ReceiveRequestAttemptId") {
            None => None,
            Some(_) if is_fifo => Some(api::fifo_token(p, "ReceiveRequestAttemptId")?),
            Some(_) => {
                return Err(Error::invalid(
                    "ReceiveRequestAttemptId requires a FIFO queue",
                ));
            }
        };
        if let Some(token) = attempt
            && let Some(previous) = self.index.queues[&q]
                .fifo
                .as_ref()
                .unwrap()
                .attempts
                .get(token)
            && previous.expires > now
        {
            return self.retry_receive(q, p, token, previous.clone(), vis, now);
        }
        let ids: Vec<_> = if let Some(fifo) = &self.index.queues[&q].fifo {
            fifo.receive(&self.index.jobs, max, now)
        } else {
            self.index.receive_standard(q, max, now)
        };
        let mut jobs = Vec::with_capacity(ids.len());
        let mut leased = Vec::new();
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
                let dest = *dest;
                let mut state = s.clone();
                state.queue = dest;
                state.origin = Some(q);
                state.ready = now;
                state.count = 0;
                state.first = 0;
                state.receipt = None;
                if let Some(meta) = state.fifo.as_mut() {
                    state.sent = now;
                    state.expires = now
                        + 1000 * attr(&self.index.queues[&dest].attrs, "MessageRetentionPeriod");
                    meta.dedup = state.id.clone();
                } else {
                    state.expires = exp;
                }
                let seq = self.index.allocate();
                self.record(Record::Relocate(id, seq, state), &[])?;
                moved = true;
                continue;
            }
            let count = s.count + 1;
            let first = if s.count == 0 { now } else { s.first };
            let h = self.new_id();
            let ready = now + 1000 * vis;
            jobs.push(self.deliver(p, id, &h, count, first)?);
            if attempt.is_some() {
                leased.push(AttemptLease {
                    seq: id,
                    ready,
                    count,
                    first,
                    receipt: h,
                });
            } else {
                self.record(Record::Lease(id, ready, count, first, h), &[])?;
            }
        }
        let empty = jobs.is_empty();
        if let Some(token) = attempt
            && !empty
        {
            self.record(
                Record::ReceiveAttempt(q, token.to_owned(), now + fifo::DEDUP_WINDOW, leased),
                &[],
            )?;
        }
        let mut out = json!({});
        out["Messages"] = Value::Array(jobs);
        if moved {
            out["_notify"] = json!(true);
        }
        if empty && wait > 0 {
            out["_wait"] = json!(wait);
            let queue = &self.index.queues[&q];
            let next = match &queue.fifo {
                Some(fifo) => fifo.next(),
                None => queue
                    .ready
                    .iter()
                    .find(|(_, id)| self.index.jobs[id].state.expires > now)
                    .map(|(t, _)| *t),
            };
            out["_next"] = json!(next.map(|t| (t - now).max(1)));
        } else if !empty && vis < 20 {
            out["_recheck"] = json!(true);
        }
        Ok(out)
    }
    fn deliver(&self, p: &Value, seq: u64, receipt: &str, count: i64, first: i64) -> Result<Value> {
        let entry = &self.index.jobs[&seq];
        let s = &entry.state;
        let body = serde_json::from_slice(&self.read(entry.body)?).map_err(Error::internal)?;
        let mut response = api::delivery(p, body, &s.id, receipt, s.sent, count, first)?;
        api::add_group_attribute(p, &mut response, s.fair_group.as_deref());
        if let Some(meta) = &s.fifo {
            fifo::add_attributes(p, &mut response, meta, seq);
        }
        Ok(response)
    }

    fn retry_receive(
        &mut self,
        q: u64,
        p: &Value,
        token: &str,
        attempt: fifo::Attempt,
        vis: i64,
        now: i64,
    ) -> Result<Value> {
        if attempt.jobs.iter().any(|(seq, receipt, ready)| {
            self.index.jobs.get(seq).is_none_or(|job| {
                let s = &job.state;
                s.queue != q
                    || s.receipt.as_ref() != Some(receipt)
                    || s.ready != *ready
                    || s.ready <= now
            })
        }) {
            return Err(Error::invalid(
                "The receive attempt's messages are no longer unchanged and in flight",
            ));
        }
        let mut messages = Vec::with_capacity(attempt.jobs.len());
        let mut leases = Vec::with_capacity(attempt.jobs.len());
        for (seq, receipt, _) in attempt.jobs {
            let job = &self.index.jobs[&seq].state;
            messages.push(self.deliver(p, seq, &receipt, job.count, job.first)?);
            leases.push(AttemptLease {
                seq,
                ready: now + 1000 * vis,
                count: job.count,
                first: job.first,
                receipt,
            });
        }
        self.record(
            Record::ReceiveAttempt(q, token.to_owned(), attempt.expires, leases),
            &[],
        )?;
        Ok(json!({"Messages":messages}))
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

    // Other tests spawn interruption fixtures. On Linux a fork can briefly
    // inherit an open writer lock before exec, even after the test closes it.
    // Exercise immediate reopen in an exact-test process with no other tests.
    fn isolate_reopen(test: &str) -> bool {
        if std::env::var("WQ_JOURNAL_REOPEN_TEST").as_deref() == Ok(test) {
            return false;
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("journal::tests::{test}")])
            .env("WQ_JOURNAL_REOPEN_TEST", test)
            .status()
            .unwrap();
        assert!(status.success());
        true
    }

    #[test]
    fn increasing_retention_after_restart_preserves_only_live_messages() {
        if isolate_reopen("increasing_retention_after_restart_preserves_only_live_messages") {
            return;
        }
        let path = std::env::temp_dir().join(format!("queue-retention-{}", Uuid::new_v4()));
        let ctx = Context {
            base: "http://localhost".into(),
            region: "us-east-1".into(),
        };
        let mut journal = Journal::open(&path).unwrap();
        let url = journal
            .run(
                &ctx,
                "CreateQueue",
                &json!({
                    "QueueName":"test","Attributes":{"MessageRetentionPeriod":"60"}
                }),
                0,
            )
            .unwrap()["QueueUrl"]
            .clone();
        for (body, sent) in [("expired", 0), ("live", 30_000)] {
            journal
                .run(
                    &ctx,
                    "SendMessage",
                    &json!({"QueueUrl":url,"MessageBody":body}),
                    sent,
                )
                .unwrap();
        }
        journal.flush().unwrap();
        drop(journal);

        let mut journal = Journal::open(&path).unwrap();
        journal
            .run(
                &ctx,
                "SetQueueAttributes",
                &json!({"QueueUrl":url,"Attributes":{"MessageRetentionPeriod":"600"}}),
                69_000,
            )
            .unwrap();
        journal.flush().unwrap();
        drop(journal);
        let mut journal = Journal::open(&path).unwrap();
        let reply = journal
            .run(
                &ctx,
                "ReceiveMessage",
                &json!({"QueueUrl":url,"MaxNumberOfMessages":10}),
                91_000,
            )
            .unwrap();
        let messages = reply["Messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["Body"], "live");
        drop(journal);
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn fifo_attempt_and_leases_recover_as_one_frame() {
        if isolate_reopen("fifo_attempt_and_leases_recover_as_one_frame") {
            return;
        }
        let path = std::env::temp_dir().join(format!("queue-attempt-{}", Uuid::new_v4()));
        let ctx = Context {
            base: "http://localhost".into(),
            region: "us-east-1".into(),
        };
        let mut journal = Journal::open(&path).unwrap();
        let url = journal
            .run(
                &ctx,
                "CreateQueue",
                &json!({
                    "QueueName":"test.fifo","Attributes":{"FifoQueue":"true"}
                }),
                0,
            )
            .unwrap()["QueueUrl"]
            .clone();
        for body in ["first", "second"] {
            journal.run(&ctx, "SendMessage", &json!({
                "QueueUrl":url,"MessageBody":body,"MessageGroupId":"group","MessageDeduplicationId":body
            }), 0).unwrap();
        }
        journal.flush().unwrap();
        let receive =
            json!({"QueueUrl":url,"ReceiveRequestAttemptId":"same","MaxNumberOfMessages":2});
        journal.run(&ctx, "ReceiveMessage", &receive, 100).unwrap();
        journal
            .file
            .write_all(&journal.pending[..journal.pending.len() - 1])
            .unwrap();
        drop(journal);

        let mut journal = Journal::open(&path).unwrap();
        let initial = journal.run(&ctx, "ReceiveMessage", &receive, 200).unwrap();
        assert_eq!(initial["Messages"][0]["Body"], "first");
        assert_eq!(initial["Messages"][1]["Body"], "second");
        journal.flush().unwrap();
        assert_eq!(
            journal.run(&ctx, "ReceiveMessage", &receive, 300).unwrap(),
            initial
        );
        journal
            .file
            .write_all(&journal.pending[..journal.pending.len() - 1])
            .unwrap();
        drop(journal);

        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(
            journal.run(&ctx, "ReceiveMessage", &receive, 400).unwrap(),
            initial
        );
        journal.flush().unwrap();
        drop(journal);
        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(
            journal.run(&ctx, "ReceiveMessage", &receive, 500).unwrap(),
            initial
        );
        drop(journal);
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn maintenance_keeps_live_retry_metadata_without_rewriting() {
        use std::os::unix::fs::MetadataExt;

        let path = std::env::temp_dir().join(format!("queue-retry-compaction-{}", Uuid::new_v4()));
        let ctx = Context {
            base: "http://localhost".into(),
            region: "us-east-1".into(),
        };
        let mut journal = Journal::open(&path).unwrap();
        journal
            .run(
                &ctx,
                "CreateQueue",
                &json!({
                    "QueueName":"test.fifo","Attributes":{"FifoQueue":"true"}
                }),
                0,
            )
            .unwrap();
        let queue = journal.index.names["test.fifo"];
        let mut seq = 1;
        let group = "g".repeat(128);
        while journal.pending.len() as u64 <= COMPACT_AT {
            journal
                .record(
                    Record::Dedup(
                        queue,
                        (group.clone(), seq.to_string()),
                        fifo::Confirmation {
                            expires: fifo::DEDUP_WINDOW,
                            seq,
                            id: Uuid::new_v4().to_string(),
                        },
                    ),
                    &[],
                )
                .unwrap();
            seq += 1;
        }
        journal.flush().unwrap();
        let before = journal.file.metadata().unwrap().ino();
        for time in [1, 2, 3] {
            journal.maintain(time).unwrap();
            assert_eq!(journal.file.metadata().unwrap().ino(), before);
        }
        journal.maintain(fifo::DEDUP_WINDOW).unwrap();
        assert!(journal.end < COMPACT_AT);
        drop(journal);
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn compact_interruption_preserves_active_leases() {
        if isolate_reopen("compact_interruption_preserves_active_leases") {
            return;
        }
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
        if isolate_reopen("replay_after_compaction_and_incomplete_append") {
            return;
        }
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
        let send = json!({"QueueUrl":q,"MessageBody":"pinned","MessageGroupId":"tenant"});
        j.run(&ctx, "SendMessage", &send, 1000).unwrap();
        let receive = json!({"QueueUrl":q,"MessageSystemAttributeNames":["All"]});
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
        assert_eq!(retry["Attributes"]["MessageGroupId"], "tenant");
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
    #[test]
    fn fifo_dedup_and_redrive_progress_survive_compaction_and_restart() {
        if isolate_reopen("fifo_dedup_and_redrive_progress_survive_compaction_and_restart") {
            return;
        }
        let path = std::env::temp_dir().join(format!("journal-fifo-redrive-{}", Uuid::new_v4()));
        let ctx = Context {
            base: "http://localhost".into(),
            region: "us-east-1".into(),
        };
        let mut journal = Journal::open(&path).unwrap();
        let run = |journal: &mut Journal, op: &str, p: Value, time: i64| {
            journal.run(&ctx, op, &p, time).unwrap()
        };
        let dead = run(
            &mut journal,
            "CreateQueue",
            json!({
                "QueueName":"dead.fifo", "Attributes":{"FifoQueue":"true"}
            }),
            0,
        )["QueueUrl"]
            .clone();
        let arn = ctx.arn("dead.fifo");
        let source = run(&mut journal, "CreateQueue", json!({
            "QueueName":"source.fifo", "Attributes":{
                "FifoQueue":"true", "RedrivePolicy":json!({"deadLetterTargetArn":arn,"maxReceiveCount":1}).to_string(),
            }
        }), 0)["QueueUrl"].clone();
        let send = |body: &str| {
            json!({
                "QueueUrl":source,"MessageBody":body,"MessageGroupId":"group",
                "MessageDeduplicationId":body,
            })
        };
        let first = run(&mut journal, "SendMessage", send("first"), 100);
        run(&mut journal, "SendMessage", send("second"), 100);
        let args = json!({"QueueUrl":source,"MaxNumberOfMessages":10,"VisibilityTimeout":0});
        assert_eq!(
            run(&mut journal, "ReceiveMessage", args.clone(), 200)["Messages"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            run(&mut journal, "ReceiveMessage", args, 201)["Messages"],
            json!([])
        );
        let task = run(
            &mut journal,
            "StartMessageMoveTask",
            json!({"SourceArn":arn,"MaxNumberOfMessagesPerSecond":1}),
            300,
        );
        assert!(journal.maintain(1300).unwrap());
        journal.compact().unwrap();
        drop(journal);

        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(run(&mut journal, "SendMessage", send("first"), 1400), first);
        let progress = run(
            &mut journal,
            "ListMessageMoveTasks",
            json!({"SourceArn":arn}),
            1400,
        );
        assert_eq!(
            progress["Results"][0]["ApproximateNumberOfMessagesMoved"],
            1
        );
        assert_eq!(progress["Results"][0]["TaskHandle"], task["TaskHandle"]);
        assert!(journal.maintain(2300).unwrap());
        let msgs = run(&mut journal, "ReceiveMessage", json!({
            "QueueUrl":source, "MaxNumberOfMessages":10,"MessageSystemAttributeNames":["ApproximateReceiveCount"],
        }), 2400)["Messages"].clone();
        assert_eq!(msgs.as_array().unwrap().len(), 2);
        assert_eq!(msgs[0]["Body"], "first");
        assert_eq!(msgs[1]["Body"], "second");
        assert_eq!(msgs[0]["Attributes"]["ApproximateReceiveCount"], "1");
        assert_eq!(
            run(
                &mut journal,
                "ReceiveMessage",
                json!({"QueueUrl":dead}),
                2400
            )["Messages"],
            json!([])
        );
        drop(journal);
        fs::remove_dir_all(path).unwrap();
    }
}
