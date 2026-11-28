mod api;
mod auth;
mod db;
mod error;
mod payload;
#[cfg(test)]
mod storage_tests;

use anyhow::{Context as _, Result, bail};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::post,
};
use clap::{Parser, Subcommand};
use error::Error;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Mutex, Weak},
};
use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{Notify, mpsc, oneshot};

#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Serve AWS JSON protocol requests from SQS clients.
    Serve {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:9324")]
        listen: SocketAddr,
        #[arg(long)]
        public_url: Option<String>,
        #[arg(long, default_value = "us-east-1")]
        region: String,
        #[arg(long, env = "WEENY_QUEUE_ACCESS_KEY")]
        access_key: Option<String>,
        #[arg(long, env = "WEENY_QUEUE_SECRET_KEY", hide_env_values = true)]
        secret_key: Option<String>,
        #[arg(long, requires = "tls_key")]
        tls_cert: Option<PathBuf>,
        #[arg(long, requires = "tls_cert")]
        tls_key: Option<PathBuf>,
        /// Development benchmark candidate. Available only in experimental builds.
        #[cfg(feature = "bench-segments")]
        #[arg(long)]
        segments: bool,
    },
}
struct Job {
    op: String,
    p: Value,
    reply: oneshot::Sender<error::Result<Value>>,
}
/// Only wake consumers of the queue whose durable state just changed.
#[derive(Default, Clone)]
struct Waiters(Arc<Mutex<HashMap<String, Weak<QueueWaiters>>>>);

#[derive(Default)]
struct QueueWaiters {
    changed: Notify,
    parked: Mutex<VecDeque<Weak<Mutex<Option<Job>>>>>,
}

impl QueueWaiters {
    fn park(&self, job: Job) -> Arc<Mutex<Option<Job>>> {
        let slot = Arc::new(Mutex::new(Some(job)));
        let mut queue = self.parked.lock().expect("parked receives");
        queue.retain(|entry| entry.strong_count() > 0);
        queue.push_back(Arc::downgrade(&slot));
        slot
    }

    fn claim(&self) -> Option<Job> {
        let mut queue = self.parked.lock().expect("parked receives");
        while let Some(entry) = queue.pop_front() {
            let Some(slot) = entry.upgrade() else {
                continue;
            };
            if let Some(job) = slot.lock().expect("receive ownership").take()
                && !job.reply.is_closed()
            {
                return Some(job);
            }
        }
        None
    }
}
impl Waiters {
    fn key(p: &Value) -> &str {
        p["QueueUrl"]
            .as_str()
            .unwrap_or("")
            .rsplit('/')
            .next()
            .unwrap_or("")
    }
    fn register(&self, p: &Value) -> Arc<QueueWaiters> {
        let mut map = self.0.lock().expect("waiter registry");
        if let Some(w) = map.get(Self::key(p)).and_then(Weak::upgrade) {
            return w;
        }
        if map.len() >= 512 {
            map.retain(|_, w| w.strong_count() > 0);
        }
        let w = Arc::new(QueueWaiters::default());
        map.insert(Self::key(p).to_owned(), Arc::downgrade(&w));
        w
    }
    fn claim(&self, p: &Value) -> Option<Job> {
        self.0
            .lock()
            .expect("waiter registry")
            .get(Self::key(p))?
            .upgrade()?
            .claim()
    }
    fn committed(&self, j: &Job, response: &Value) {
        let map = self.0.lock().expect("waiter registry");
        if response.get("_notify").is_some() {
            for w in map.values().filter_map(Weak::upgrade) {
                w.changed.notify_waiters();
            }
        }
        if let Some(w) = map.get(Self::key(&j.p)).and_then(Weak::upgrade) {
            if response.get("_recheck").is_some() {
                w.changed.notify_waiters();
            }
            match j.op.as_str() {
                "SendMessage" | "ChangeMessageVisibility" => w.changed.notify_one(),
                "SendMessageBatch" | "ChangeMessageVisibilityBatch" => {
                    if let Some(items) = response["Successful"].as_array() {
                        for _ in items {
                            w.changed.notify_one();
                        }
                    }
                }
                "DeleteQueue" | "SetQueueAttributes" => w.changed.notify_waiters(),
                _ => {}
            }
        }
    }
}
#[derive(Clone)]
struct Server {
    tx: mpsc::Sender<Job>,
    wake: Waiters,
    auth: Option<Arc<auth::Credentials>>,
}
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn writer(mut db: db::Db, ctx: api::Context, mut rx: mpsc::Receiver<Job>, wake: Waiters) {
    let mut last = std::time::Instant::now();
    while let Some(first) = rx.blocking_recv() {
        let mut batch = vec![first];
        while batch.len() < 64 {
            match rx.try_recv() {
                Ok(j) => batch.push(j),
                Err(_) => break,
            }
        }
        let mut results = vec![];

        let commit = (|| -> error::Result<()> {
            let mut tx = db.conn.transaction()?;
            let mut index = 0;
            while index < batch.len() {
                let j = &batch[index];
                index += 1;
                if j.op == "_maintenance" {
                    results.push(Ok(json!({})));
                    continue;
                }
                let sp = tx.savepoint()?;
                let answer = ctx.run(&sp, &mut db.segments, &j.op, &j.p, now());
                match &answer {
                    Ok(_) => {
                        sp.commit()?;
                    }
                    Err(err) if err.status >= 500 => {
                        return Err(Error::internal(&err.message));
                    }
                    Err(_) => {
                        sp.finish()?;
                    }
                }
                // The producer and an already waiting worker can share a durable
                // commit. The ordinary ReceiveMessage path owns lease semantics.
                if answer.is_ok()
                    && j.op == "SendMessage"
                    && let Some(receiver) = wake.claim(&j.p)
                {
                    batch.push(receiver);
                }
                results.push(answer);
            }
            if let Some(s) = &mut db.segments {
                s.flush()?;
            }
            tx.commit()?;
            Ok(())
        })();
        match commit {
            Ok(()) => {
                for (j, r) in batch.into_iter().zip(results) {
                    if let Ok(response) = &r {
                        wake.committed(&j, response);
                    }
                    let _ = j.reply.send(r);
                }
            }
            Err(err) => {
                for j in batch {
                    let _ = j.reply.send(Err(Error::internal(&err.message)));
                }
            }
        }
        if last.elapsed() > Duration::from_secs(1) {
            if let Err(e) = db.maintain(now()) {
                eprintln!("maintenance: {}", e.message);
            }
            last = std::time::Instant::now();
        }
    }
}
async fn handle(State(state): State<Server>, uri: Uri, h: HeaderMap, body: Bytes) -> Response {
    let result = async {
        if let Some(auth) = &state.auth {
            auth.verify(&h, &uri, &body)?;
        }
        let op = h
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("AmazonSQS."))
            .filter(|v| !v.starts_with('_'))
            .ok_or_else(|| {
                Error::bad("UnknownOperationException", "Expected an AmazonSQS action")
            })?;
        let p: Value = serde_json::from_slice(&body)
            .map_err(|_| Error::bad("InvalidRequest", "Expected JSON"))?;
        if !p.is_object() {
            return Err(Error::invalid("Expected a JSON object"));
        }
        let wake = if op == "ReceiveMessage" {
            state.wake.register(&p)
        } else {
            Arc::new(QueueWaiters::default())
        };
        let mut deadline = None;
        loop {
            let notification = wake.changed.notified();
            tokio::pin!(notification);
            notification.as_mut().enable();
            let (tx, rx) = oneshot::channel();
            state
                .tx
                .send(Job {
                    op: op.into(),
                    p: p.clone(),
                    reply: tx,
                })
                .await
                .map_err(Error::internal)?;
            let mut value = rx.await.map_err(Error::internal)??;
            let out = value.as_object_mut().expect("operations return an object");
            out.remove("_notify");
            out.remove("_recheck");
            let wait = out.remove("_wait").and_then(|v| v.as_u64());
            let delay = out.remove("_next").and_then(|v| v.as_u64());
            let Some(wait) = wait else { return Ok(value) };
            let end = *deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + Duration::from_secs(wait));
            if tokio::time::Instant::now() >= end {
                return Ok(value);
            }
            let timer = delay
                .map(|d| end.min(tokio::time::Instant::now() + Duration::from_millis(d)))
                .unwrap_or(end);
            let (reply, mut direct) = oneshot::channel();
            let slot = wake.park(Job {
                op: op.to_owned(),
                p: p.clone(),
                reply,
            });
            let delivered = tokio::select! {
                response = &mut direct => Some(response),
                _ = notification => None,
                _ = tokio::time::sleep_until(timer) => None,
            };
            let response = match delivered {
                Some(response) => response,
                None => {
                    // If the writer won this race, observe its committed lease.
                    if slot.lock().expect("receive ownership").take().is_some() {
                        continue;
                    }
                    direct.await
                }
            };
            let mut value = response.map_err(Error::internal)??;
            if value.get("_wait").is_none() {
                value
                    .as_object_mut()
                    .expect("receive result")
                    .remove("_notify");
                value
                    .as_object_mut()
                    .expect("receive result")
                    .remove("_recheck");
                return Ok(value);
            }
        }
    }
    .await;
    let (status, data) = match result {
        Ok(v) => (StatusCode::OK, v),
        Err(e) => (StatusCode::from_u16(e.status).unwrap(), e.body()),
    };
    (
        status,
        [
            ("content-type", "application/x-amz-json-1.0"),
            ("x-amzn-requestid", &uuid::Uuid::new_v4().to_string()),
        ],
        data.to_string(),
    )
        .into_response()
}

#[tokio::main]
async fn main() -> Result<()> {
    let Command::Serve {
        data_dir,
        listen,
        public_url,
        region,
        access_key,
        secret_key,
        tls_cert,
        tls_key,
        #[cfg(feature = "bench-segments")]
        segments,
    } = Cli::parse().command;
    #[cfg(not(feature = "bench-segments"))]
    let segments = false;
    let auth = match (access_key, secret_key) {
        (Some(key), Some(secret)) if !key.is_empty() && !secret.is_empty() => {
            Some(Arc::new(auth::Credentials {
                key,
                secret,
                region: region.clone(),
            }))
        }
        (None, None) if listen.ip().is_loopback() => None,
        _ => bail!(
            "Set WEENY_QUEUE_ACCESS_KEY and WEENY_QUEUE_SECRET_KEY or bind to loopback for local development"
        ),
    };
    let scheme = if tls_cert.is_some() { "https" } else { "http" };
    let base = public_url
        .unwrap_or_else(|| format!("{scheme}://{listen}"))
        .trim_end_matches('/')
        .to_owned();
    let ctx = api::Context { base, region };
    let db = db::Db::open(&data_dir, segments).map_err(|e| anyhow::anyhow!("{}", e.message))?;
    let (tx, rx) = mpsc::channel(512);
    let wake = Waiters::default();
    let changed = wake.clone();
    std::thread::Builder::new()
        .name("queue-writer".into())
        .spawn(move || writer(db, ctx, rx, changed))?;
    let mt = tx.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let (reply, _) = oneshot::channel();
            if mt
                .send(Job {
                    op: "_maintenance".into(),
                    p: Value::Null,
                    reply,
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let app = Router::new()
        .fallback(post(handle))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
        .with_state(Server { tx, wake, auth });
    if let (Some(cert), Some(key)) = (tls_cert, tls_key) {
        rustls::crypto::ring::default_provider()
            .install_default()
            .ok();
        let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key).await?;
        axum_server::bind_rustls(listen, tls)
            .serve(app.into_make_service())
            .await?;
    } else {
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .context("bind queue listener")?;
        axum::serve(listener, app).await?;
    }
    Ok(())
}
