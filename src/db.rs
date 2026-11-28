use crate::error::{Error, Result};
use crate::payload::Segments;
use fs2::FileExt;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::path::Path;

pub struct Db {
    pub conn: Connection,
    pub segments: Option<Segments>,
    _lock: std::fs::File,
}
impl Db {
    pub fn open(dir: &Path, use_segments: bool) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let lock = std::fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("writer.lock"))?;
        lock.try_lock_exclusive()
            .map_err(|_| Error::invalid("Data directory already in use"))?;
        if dir.join("queue.journal").exists() {
            return Err(Error::invalid("This directory contains a journal queue"));
        }
        let conn = Connection::open(dir.join("queue.sqlite3"))?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA cache_size=-8192; PRAGMA busy_timeout=5000;")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS format(version INTEGER NOT NULL, engine INTEGER NOT NULL);",
        )?;
        let existing = conn
            .query_row("SELECT version,engine FROM format", [], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?))
            })
            .optional()?;
        match existing {
            None => {
                conn.execute("INSERT INTO format VALUES(2,?1)", [use_segments])?;
            }
            Some((2, e)) if e == use_segments => {}
            _ => {
                return Err(Error::invalid(
                    "Unsupported data format or different storage engine",
                ));
            }
        }
        conn.execute_batch("CREATE TABLE IF NOT EXISTS queues(id INTEGER PRIMARY KEY AUTOINCREMENT,name TEXT NOT NULL UNIQUE, attrs TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS messages(seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,q INTEGER NOT NULL REFERENCES queues(id) ON DELETE CASCADE, sent INTEGER NOT NULL, ready INTEGER NOT NULL, expires INTEGER NOT NULL, deliveries INTEGER NOT NULL DEFAULT 0, first_received INTEGER, receipt TEXT, seg INTEGER, pos INTEGER, len INTEGER);
    CREATE TABLE IF NOT EXISTS bodies(seq INTEGER PRIMARY KEY REFERENCES messages(seq) ON DELETE CASCADE, payload BLOB NOT NULL);
    CREATE INDEX IF NOT EXISTS ready_jobs ON messages(q,ready,seq);
    CREATE INDEX IF NOT EXISTS receipts ON messages(q,receipt) WHERE receipt IS NOT NULL;
    CREATE INDEX IF NOT EXISTS expirations ON messages(expires);
    CREATE INDEX IF NOT EXISTS extents ON messages(seg) WHERE seg IS NOT NULL;")?;
        let segments = if use_segments {
            Some(Segments::open(dir.join("segments"))?)
        } else {
            None
        };
        Ok(Self {
            conn,
            segments,
            _lock: lock,
        })
    }
    pub fn maintain(&mut self, now: i64) -> Result<()> {
        self.conn.execute("DELETE FROM messages WHERE seq IN (SELECT seq FROM messages WHERE expires<=?1 ORDER BY expires LIMIT 1024)",[now])?;
        let Some(s) = &mut self.segments else {
            return Ok(());
        };
        // At most one sealed segment per maintenance tick. Switch references in a
        // transaction, then unlink the old file only after that transaction commits.
        for (id, size) in s.files()? {
            let (count, live): (i64, u64) = self.conn.query_row(
                "SELECT count(*),coalesce(sum(len+8),0) FROM messages WHERE seg=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if count > 0 && live * 4 >= size {
                continue;
            }
            if count > 0 {
                let tx = self.conn.transaction()?;
                let items = tx
                    .prepare("SELECT seq,pos,len FROM messages WHERE seg=?")?
                    .query_map([id], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, u64>(1)?,
                            r.get::<_, u32>(2)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for (seq, pos, len) in items {
                    let b = s.read(id, pos, len)?;
                    let (new, offset, _) = s.append(&b)?;
                    tx.execute(
                        "UPDATE messages SET seg=?,pos=? WHERE seq=?",
                        params![new, offset, seq],
                    )?;
                }
                s.flush()?;
                #[cfg(test)]
                cut_compaction("copied");
                tx.commit()?;
                #[cfg(test)]
                cut_compaction("committed");
            }
            s.remove(id)?;
            break;
        }
        Ok(())
    }
}
pub fn defaults() -> Value {
    json!({"VisibilityTimeout":"30","DelaySeconds":"0","MessageRetentionPeriod":"345600","ReceiveMessageWaitTimeSeconds":"0","MaximumMessageSize":"1048576"})
}
pub fn number(v: Option<&Value>, default: i64, min: i64, max: i64, name: &str) -> Result<i64> {
    let n = match v {
        None => default,
        Some(v) => v
            .as_i64()
            .or_else(|| v.as_str()?.parse().ok())
            .ok_or_else(|| Error::invalid(format!("Invalid {name}")))?,
    };
    if !(min..=max).contains(&n) {
        return Err(Error::invalid(format!("{name} outside {min}..{max}")));
    }
    Ok(n)
}
pub fn text<'a>(p: &'a Value, k: &str) -> Result<&'a str> {
    p[k].as_str()
        .ok_or_else(|| Error::bad("MissingParameter", format!("Missing {k}")))
}
pub fn queue(conn: &Connection, name: &str) -> Result<(i64, Value)> {
    let row = conn
        .query_row("SELECT id,attrs FROM queues WHERE name=?", [name], |r| {
            Ok((r.get(0)?, r.get::<_, String>(1)?))
        })
        .optional()?
        .ok_or_else(|| {
            Error::bad(
                "AWS.SimpleQueueService.NonExistentQueue",
                "Queue does not exist",
            )
        })?;
    Ok((
        row.0,
        serde_json::from_str(&row.1).map_err(Error::internal)?,
    ))
}

#[cfg(test)]
fn cut_compaction(phase: &str) {
    if std::env::var("WQ_TEST_COMPACTION_CUT").as_deref() == Ok(phase) {
        std::process::exit(86);
    }
}
