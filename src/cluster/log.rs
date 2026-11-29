use super::{Entry, StoreError, Types, storage_error};
use openraft::{
    LogId, LogState, RaftLogReader, Vote,
    storage::{LogFlushed, RaftLogStorage},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    ops::{Bound, RangeBounds},
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Clone)]
pub(super) struct Log(Arc<Mutex<Connection>>);

impl Log {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let db = Connection::open(path)?;
        db.execute_batch(
            "
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value BLOB NOT NULL);
        ",
        )?;
        Ok(Self(Arc::new(Mutex::new(db))))
    }

    async fn io<T: Send + 'static>(
        &self,
        write: bool,
        f: impl FnOnce(&mut Connection) -> anyhow::Result<T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut db = db.lock().expect("Raft log connection");
            f(&mut db)
        })
        .await
        .map_err(|e| storage_error(write, e))?
        .map_err(|e| storage_error(write, e))
    }

    async fn set(
        &self,
        key: &'static str,
        value: impl Serialize + Send + 'static,
    ) -> Result<(), StoreError> {
        self.io(true, move |db| put(db, key, &value)).await
    }

    async fn get<T: DeserializeOwned + Send + 'static>(
        &self,
        key: &'static str,
    ) -> Result<Option<T>, StoreError> {
        self.io(false, move |db| get(db, key)).await
    }
}

fn put(db: &Connection, key: &str, value: &impl Serialize) -> anyhow::Result<()> {
    db.execute(
        "INSERT OR REPLACE INTO meta VALUES (?1, ?2)",
        params![key, serde_json::to_vec(value)?],
    )?;
    Ok(())
}

fn get<T: DeserializeOwned>(db: &Connection, key: &str) -> anyhow::Result<Option<T>> {
    let value: Option<Vec<u8>> = db
        .query_row("SELECT value FROM meta WHERE key=?1", [key], |row| {
            row.get(0)
        })
        .optional()?;
    Ok(value
        .map(|json| serde_json::from_slice(&json))
        .transpose()?)
}

fn logs(db: &Connection, lo: u64, hi: u64) -> anyhow::Result<Vec<Entry>> {
    if lo > hi || lo > i64::MAX as u64 {
        return Ok(Vec::new());
    }
    let mut stmt =
        db.prepare_cached("SELECT entry FROM log WHERE idx BETWEEN ?1 AND ?2 ORDER BY idx")?;
    let mut rows = stmt.query(params![lo, hi.min(i64::MAX as u64)])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        entries.push(serde_json::from_slice(&row.get::<_, Vec<u8>>(0)?)?);
    }
    Ok(entries)
}

impl RaftLogReader<Types> for Log {
    async fn try_get_log_entries<R>(&mut self, range: R) -> Result<Vec<Entry>, StoreError>
    where
        R: RangeBounds<u64> + Clone + std::fmt::Debug + Send,
    {
        let lo = match range.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(n) => *n,
            Bound::Excluded(n) => n.saturating_add(1),
        };
        let hi = match range.end_bound() {
            Bound::Unbounded => u64::MAX,
            Bound::Included(n) => *n,
            Bound::Excluded(0) => return Ok(Vec::new()),
            Bound::Excluded(n) => n - 1,
        };
        self.io(false, move |db| logs(db, lo, hi)).await
    }
}

impl RaftLogStorage<Types> for Log {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<Types>, StoreError> {
        self.io(false, |db| {
            let last_purged_log_id: Option<LogId<u64>> = get(db, "purged")?;
            let bytes: Option<Vec<u8>> = db
                .query_row("SELECT entry FROM log ORDER BY idx DESC LIMIT 1", [], |r| {
                    r.get(0)
                })
                .optional()?;
            let last_log_id = bytes
                .map(|bytes| serde_json::from_slice::<Entry>(&bytes).map(|e| e.log_id))
                .transpose()?
                .or(last_purged_log_id);
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StoreError> {
        self.set("vote", *vote).await
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StoreError> {
        self.get("vote").await
    }

    async fn save_committed(&mut self, commit: Option<LogId<u64>>) -> Result<(), StoreError> {
        self.set("committed", commit).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, StoreError> {
        Ok(self.get::<Option<LogId<u64>>>("committed").await?.flatten())
    }

    async fn append<I>(&mut self, entries: I, callback: LogFlushed<Types>) -> Result<(), StoreError>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        let result = self
            .io(true, move |db| {
                let tx = db.transaction()?;
                insert(&tx, entries)?;
                tx.commit()?;
                Ok(())
            })
            .await;
        callback.log_io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|e| std::io::Error::other(e.to_string())),
        );
        result
    }

    async fn truncate(&mut self, id: LogId<u64>) -> Result<(), StoreError> {
        self.io(true, move |db| {
            db.execute("DELETE FROM log WHERE idx >= ?1", [id.index])?;
            Ok(())
        })
        .await
    }

    async fn purge(&mut self, id: LogId<u64>) -> Result<(), StoreError> {
        self.io(true, move |db| {
            let tx = db.transaction()?;
            tx.execute("DELETE FROM log WHERE idx <= ?1", [id.index])?;
            put(&tx, "purged", &id)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

fn insert(tx: &Transaction<'_>, entries: Vec<Entry>) -> anyhow::Result<()> {
    let mut stmt = tx.prepare_cached("INSERT INTO log VALUES (?1,?2)")?;
    for entry in entries {
        stmt.execute(params![entry.log_id.index, serde_json::to_vec(&entry)?])?;
    }
    Ok(())
}
