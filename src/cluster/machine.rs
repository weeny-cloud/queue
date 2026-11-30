use super::{Entry, Node, StoreError, Types, storage_error};
use crate::{Waiters, api::Context, journal::Journal};
use anyhow::{Context as _, ensure};
use fs2::FileExt;
use openraft::{
    EntryPayload, LogId, RaftSnapshotBuilder, Snapshot, SnapshotMeta, StoredMembership,
    storage::RaftStateMachine,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const SNAP_MAGIC: [u8; 8] = *b"WQRAFT01";
const SNAPSHOT: &str = "raft.snapshot";

#[derive(Clone)]
pub(super) struct Machine(Arc<Mutex<State>>);

struct State {
    dir: PathBuf,
    _lock: File,
    journal: Option<Journal>,
    ctx: Context,
    wake: Waiters,
    applied: Option<LogId<u64>>,
    membership: StoredMembership<u64, Node>,
    time: i64,
}

#[derive(Serialize, Deserialize)]
struct Header {
    meta: SnapshotMeta<u64, Node>,
    time: i64,
}

fn open_header(input: &mut File) -> anyhow::Result<Header> {
    input.rewind()?;
    let mut magic = [0; 8];
    input.read_exact(&mut magic)?;
    ensure!(magic == SNAP_MAGIC, "unrecognized Raft snapshot format");
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes)?;
    let payload = u64::from_be_bytes(bytes);
    input.read_exact(&mut bytes)?;
    let header = u64::from_be_bytes(bytes);
    ensure!(
        header <= 64 * 1024 && input.metadata()?.len().checked_sub(24 + header) == Some(payload),
        "invalid Raft snapshot size"
    );
    let mut text = vec![0; header as usize];
    input.read_exact(&mut text)?;
    Ok(serde_json::from_slice(&text)?)
}

fn projection(dir: &Path, snapshot: Option<&mut File>) -> anyhow::Result<Journal> {
    let path = dir.join("projection");
    match fs::remove_dir_all(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let length = if let Some(snapshot) = snapshot {
        let expected = snapshot.metadata()?.len() - snapshot.stream_position()?;
        fs::create_dir(&path)?;
        let mut output = File::create(path.join("queue.journal"))?;
        ensure!(
            std::io::copy(snapshot, &mut output)? == expected,
            "short Raft snapshot"
        );
        Some(expected)
    } else {
        None
    };
    let journal = Journal::open(&path).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    if let Some(length) = length {
        ensure!(
            fs::metadata(path.join("queue.journal"))?.len() == length,
            "incomplete Raft snapshot journal"
        );
    }
    Ok(journal)
}

impl Machine {
    pub fn open(dir: &Path, identity: &str, ctx: Context, wake: Waiters) -> anyhow::Result<Self> {
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("writer.lock"))?;
        lock.try_lock_exclusive()
            .context("lock cluster data directory")?;
        ensure!(
            !dir.join("queue.journal").exists() && !dir.join("queue.sqlite3").exists(),
            "Cluster mode requires a separate data directory"
        );
        let identity_path = dir.join("raft.identity");
        // Older voters would replay newer operations with different results.
        let previous_identity = format!("{identity}\nsqs-parity-v1");
        let current_identity = format!("{identity}\nsqs-parity-v2");
        let upgrade_identity = match fs::read_to_string(&identity_path) {
            Ok(saved) => {
                ensure!(
                    saved == identity || saved == previous_identity || saved == current_identity,
                    "Cluster identity or topology differs from its data directory"
                );
                saved != current_identity
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
            Err(e) => return Err(e.into()),
        };
        if upgrade_identity {
            let mut temp = File::create(dir.join("raft.identity.pending"))?;
            temp.write_all(current_identity.as_bytes())?;
            temp.sync_all()?;
            fs::rename(dir.join("raft.identity.pending"), identity_path)?;
            File::open(dir)?.sync_all()?;
        }
        let mut snapshot = match File::open(dir.join(SNAPSHOT)) {
            Ok(file) => Some(file),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        let header = snapshot.as_mut().map(open_header).transpose()?;
        let journal = projection(dir, snapshot.as_mut())?;
        Ok(Self(Arc::new(Mutex::new(State {
            dir: dir.to_owned(),
            _lock: lock,
            journal: Some(journal),
            ctx,
            wake,
            applied: header.as_ref().and_then(|h| h.meta.last_log_id),
            membership: header
                .as_ref()
                .map(|h| h.meta.last_membership.clone())
                .unwrap_or_default(),
            time: header.map_or(0, |h| h.time),
        }))))
    }

    async fn io<T: Send + 'static>(
        &self,
        write: bool,
        f: impl FnOnce(&mut State) -> anyhow::Result<T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let state = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut state = state.lock().expect("Raft state machine");
            f(&mut state)
        })
        .await
        .map_err(|e| storage_error(write, e))?
        .map_err(|e| storage_error(write, e))
    }
}

impl RaftSnapshotBuilder<Types> for Machine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<Types>, StoreError> {
        let (meta, file) = self
            .io(true, |state| {
                let meta = SnapshotMeta {
                    last_log_id: state.applied,
                    last_membership: state.membership.clone(),
                    snapshot_id: Uuid::new_v4().to_string(),
                };
                let header = serde_json::to_vec(&Header {
                    meta: meta.clone(),
                    time: state.time,
                })?;
                let path = state.dir.join("raft.snapshot.pending");
                let mut file = File::create(&path)?;
                file.write_all(&SNAP_MAGIC)?;
                file.write_all(&0u64.to_be_bytes())?;
                file.write_all(&(header.len() as u64).to_be_bytes())?;
                file.write_all(&header)?;
                let start = file.stream_position()?;
                state
                    .journal
                    .as_mut()
                    .expect("opened journal")
                    .export(&mut file)
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                let length = file.stream_position()? - start;
                file.seek(SeekFrom::Start(8))?;
                file.write_all(&length.to_be_bytes())?;
                file.sync_all()?;
                let snapshot = state.dir.join(SNAPSHOT);
                fs::rename(path, &snapshot)?;
                File::open(&state.dir)?.sync_all()?;
                Ok((meta, File::open(snapshot)?))
            })
            .await?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(tokio::fs::File::from_std(file)),
        })
    }
}

impl RaftStateMachine<Types> for Machine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, Node>), StoreError> {
        self.io(false, |state| Ok((state.applied, state.membership.clone())))
            .await
    }

    async fn apply<I>(
        &mut self,
        entries: I,
    ) -> Result<Vec<crate::error::Result<serde_json::Value>>, StoreError>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        self.io(true, move |state| {
            let mut out = Vec::with_capacity(entries.len());
            for entry in entries {
                let result = match entry.payload {
                    EntryPayload::Normal(request) => {
                        state.time = state.time.max(request.time);
                        let result = state
                            .journal
                            .as_mut()
                            .expect("opened journal")
                            .apply_request(&state.ctx, &request, state.time);
                        if let Ok(ref answer) = result {
                            state.wake.committed(&request.op, &request.args, answer);
                        }
                        if let Err(ref error) = result {
                            ensure!(
                                error.status < 500,
                                "apply journal entry {}: {error:?}",
                                entry.log_id
                            );
                        }
                        result
                    }
                    EntryPayload::Membership(members) => {
                        state.membership = StoredMembership::new(Some(entry.log_id), members);
                        Ok(json!({}))
                    }
                    EntryPayload::Blank => Ok(json!({})),
                };
                state.applied = Some(entry.log_id);
                out.push(result);
            }
            Ok(out)
        })
        .await
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<tokio::fs::File>, StoreError> {
        let file = self
            .io(true, |state| {
                let path = state.dir.join(format!("raft.receive-{}", Uuid::new_v4()));
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(&path)?;
                // An unlinked file is collected on interruption or replacement.
                fs::remove_file(path)?;
                Ok(file)
            })
            .await?;
        Ok(Box::new(tokio::fs::File::from_std(file)))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, Node>,
        file: Box<tokio::fs::File>,
    ) -> Result<(), StoreError> {
        let mut file = file.into_std().await;
        let meta = meta.clone();
        self.io(true, move |state| {
            let header = open_header(&mut file)?;
            ensure!(header.meta == meta, "snapshot metadata mismatch");
            let path = state.dir.join("raft.snapshot.pending");
            file.rewind()?;
            let mut dst = File::create(&path)?;
            ensure!(
                std::io::copy(&mut file, &mut dst)? == file.metadata()?.len(),
                "short Raft snapshot copy"
            );
            dst.sync_all()?;
            open_header(&mut file)?;
            state.journal.take();
            state.journal = Some(projection(&state.dir, Some(&mut file))?);
            fs::rename(path, state.dir.join(SNAPSHOT))?;
            File::open(&state.dir)?.sync_all()?;
            state.applied = meta.last_log_id;
            state.membership = meta.last_membership;
            state.time = header.time;
            state.wake.wake_all();
            Ok(())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<Types>>, StoreError> {
        let snapshot = self
            .io(false, |state| {
                let mut file = match File::open(state.dir.join(SNAPSHOT)) {
                    Ok(file) => file,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    Err(e) => return Err(e.into()),
                };
                let header = open_header(&mut file)?;
                file.rewind()?;
                Ok(Some((header.meta, file)))
            })
            .await?;
        Ok(snapshot.map(|(meta, file)| Snapshot {
            meta,
            snapshot: Box::new(tokio::fs::File::from_std(file)),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::CommittedLeaderId;

    fn record(index: u64, op: &str, args: serde_json::Value, current: bool) -> Entry {
        let mut request = json!({"op":op,"args":args,"time":100,"nonce":index,"aws_parity":true});
        if current {
            request["reject_empty_fifo_batch"] = json!(true);
        }
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(serde_json::from_value(request).unwrap()),
        }
    }

    #[tokio::test]
    async fn upgrades_and_replays_acknowledged_fifo_batch_entries() {
        let dir = std::env::temp_dir().join(format!("queue-raft-batch-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("raft.identity"), "test\nsqs-parity-v1").unwrap();
        let mut machine = Machine::open(
            &dir,
            "test",
            Context {
                base: "http://localhost".into(),
                region: "us-east-1".into(),
            },
            Waiters::default(),
        )
        .unwrap();
        assert_eq!(
            fs::read_to_string(dir.join("raft.identity")).unwrap(),
            "test\nsqs-parity-v2"
        );
        let queue = "http://localhost/000000000000/test.fifo";
        let batch = |body: &str| {
            json!({"QueueUrl":queue,"Entries":[
                {"Id":"good","MessageBody":body,"MessageDeduplicationId":body,"MessageGroupId":"group"},
                {"Id":"empty","MessageBody":"","MessageDeduplicationId":"empty","MessageGroupId":"group"}
            ]})
        };
        let responses = machine
            .apply([
                record(
                    1,
                    "CreateQueue",
                    json!({"QueueName":"test.fifo","Attributes":{"FifoQueue":"true"}}),
                    false,
                ),
                record(2, "SendMessageBatch", batch("acknowledged"), false),
                record(3, "SendMessageBatch", batch("rejected"), true),
                record(
                    4,
                    "ReceiveMessage",
                    json!({"QueueUrl":queue,"MaxNumberOfMessages":10}),
                    false,
                ),
            ])
            .await
            .unwrap();
        assert_eq!(
            responses[1].as_ref().unwrap()["Successful"][0]["Id"],
            "good"
        );
        assert_eq!(responses[2].as_ref().unwrap_err().status, 400);
        let messages = responses[3].as_ref().unwrap()["Messages"]
            .as_array()
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["Body"], "acknowledged");
        drop(machine);
        fs::remove_dir_all(dir).unwrap();
    }
}
