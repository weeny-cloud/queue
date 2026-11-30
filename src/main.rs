#[cfg(feature = "bench-trace")]
#[path = "../bench/profile/stages.rs"]
mod stages;

// The standard release evaluates only the original expression.
macro_rules! timed {
    ($metric:ident, $expression:expr) => {{
        #[cfg(feature = "bench-trace")]
        let started = std::time::Instant::now();
        let result = $expression;
        #[cfg(feature = "bench-trace")]
        crate::stages::$metric.observe(started);
        result
    }};
}
mod api;
mod auth;
#[cfg(feature = "cluster")]
mod cluster;
mod commit;
#[cfg(feature = "sqlite")]
mod db;
mod error;
mod journal;
mod payload;
#[cfg(feature = "sqlite")]
mod segments;
#[cfg(feature = "sqlite")]
mod sqlite_api;
#[cfg(all(test, feature = "sqlite"))]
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
        /// Use the experimental append-only journal in a separate data directory.
        #[arg(long)]
        journal: bool,
        #[cfg(feature = "cluster")]
        #[command(flatten)]
        cluster: cluster::Options,
        /// Development benchmark candidate. Available only in experimental builds.
        #[cfg(feature = "bench-segments")]
        #[arg(long)]
        segments: bool,
    },
}
struct Job {
    #[cfg(feature = "bench-trace")]
    queued: Option<std::time::Instant>,
    op: String,
    p: Arc<Value>,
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
    fn wake_all(&self) {
        for w in self
            .0
            .lock()
            .expect("waiter registry")
            .values()
            .filter_map(Weak::upgrade)
        {
            w.changed.notify_waiters();
        }
    }
    fn committed(&self, op: &str, p: &Value, response: &Value) {
        if (op == "_maintenance" && response.get("_notify").is_none())
            || (matches!(op, "DeleteMessage" | "DeleteMessageBatch")
                && !Self::key(p).ends_with(".fifo"))
        {
            return;
        }
        let map = self.0.lock().expect("waiter registry");
        if response.get("_notify").is_some() {
            for w in map.values().filter_map(Weak::upgrade) {
                w.changed.notify_waiters();
            }
        }
        if let Some(w) = map.get(Self::key(p)).and_then(Weak::upgrade) {
            if response.get("_recheck").is_some() {
                w.changed.notify_waiters();
            }
            match op {
                "SendMessage" | "ChangeMessageVisibility" => w.changed.notify_one(),
                "SendMessageBatch" | "ChangeMessageVisibilityBatch" => {
                    if let Some(items) = response["Successful"].as_array() {
                        for _ in items {
                            w.changed.notify_one();
                        }
                    }
                }
                "DeleteQueue" | "SetQueueAttributes" | "DeleteMessage" | "DeleteMessageBatch" => {
                    w.changed.notify_waiters()
                }
                _ => {}
            }
        }
    }
}
#[derive(Clone)]
struct Server {
    tx: Option<mpsc::Sender<Job>>,
    #[cfg(feature = "cluster")]
    cluster: Option<cluster::Cluster>,
    wake: Waiters,
    auth: Option<Arc<auth::Credentials>>,
}
impl Server {
    async fn call(&self, op: &str, p: Arc<Value>) -> error::Result<Value> {
        #[cfg(feature = "cluster")]
        if let Some(cluster) = &self.cluster {
            return cluster.call(op, p).await;
        }
        let (reply, rx) = oneshot::channel();
        self.tx
            .as_ref()
            .expect("local queue writer")
            .send(Job {
                #[cfg(feature = "bench-trace")]
                queued: Some(std::time::Instant::now()),
                op: op.into(),
                p,
                reply,
            })
            .await
            .map_err(Error::internal)?;
        rx.await.map_err(Error::internal)?
    }
}
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

enum Engine {
    #[cfg(feature = "sqlite")]
    Sqlite(db::Db),
    Journal(Box<journal::Journal>),
}

/// Append claimed long polls to the same commit as their producer. Each
/// storage engine supplies its own atomic operation and durability barrier.
fn execute_batch(
    batch: &mut Vec<Job>,
    wake: &Waiters,
    results: &mut Vec<error::Result<Value>>,
    mut run: impl FnMut(&Job) -> error::Result<Value>,
) -> error::Result<()> {
    let mut i = 0;
    while i < batch.len() {
        let j = &batch[i];
        #[cfg(feature = "bench-trace")]
        if let Some(t) = j.queued {
            stages::DISPATCH_WAIT.observe(t);
        }
        i += 1;
        let answer = if j.op == "_maintenance" {
            Ok(json!({}))
        } else {
            run(j)
        };
        if let Err(e) = &answer
            && e.status >= 500
        {
            return Err(Error::internal(&e.message));
        }
        if answer.is_ok()
            && j.op == "SendMessage"
            && let Some(receiver) = wake.claim(&j.p)
        {
            batch.push(receiver);
        }
        results.push(answer);
    }
    Ok(())
}

fn writer(mut db: Engine, ctx: api::Context, mut rx: mpsc::Receiver<Job>, wake: Waiters) {
    let sync = matches!(db, Engine::Journal(_)).then(|| commit::Committer::start(wake.clone()));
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

        let mut sync_file = None;
        let commit = (|| -> error::Result<()> {
            match &mut db {
                #[cfg(feature = "sqlite")]
                Engine::Sqlite(db) => {
                    let mut tx = db.conn.transaction()?;
                    execute_batch(&mut batch, &wake, &mut results, |j| {
                        let sp = tx.savepoint()?;
                        let answer = ctx.run(&sp, &mut db.segments, &j.op, &j.p, now());
                        if answer.is_ok() {
                            sp.commit()?;
                        } else {
                            sp.finish()?;
                        }
                        answer
                    })?;
                    if let Some(s) = &mut db.segments {
                        s.flush()?;
                    }
                    tx.commit()?;
                }
                Engine::Journal(db) => {
                    let result = execute_batch(&mut batch, &wake, &mut results, |j| {
                        db.run(&ctx, &j.op, &j.p, now())
                    })
                    .and_then(|()| {
                        sync_file = db.append_pending()?;
                        Ok(())
                    });
                    if result.is_err() {
                        sync.as_ref().unwrap().fence();
                    }
                    if result.is_err()
                        && let Err(e) = db.rollback()
                    {
                        eprintln!("Journal rollback failed: {}", e.message);
                        std::process::exit(1);
                    }
                    result?;
                }
            }
            Ok(())
        })();
        match commit {
            Ok(()) => {
                let replies = commit::Replies(batch, results);
                if let Some(sync) = &sync {
                    sync.complete(sync_file, replies);
                } else {
                    replies.send(&wake);
                }
            }
            Err(err) => {
                for j in batch {
                    let _ = j.reply.send(Err(Error::internal(&err.message)));
                }
            }
        }
        if last.elapsed() > Duration::from_secs(1) {
            if let Some(sync) = &sync {
                sync.fence();
            }
            let maintenance = match &mut db {
                #[cfg(feature = "sqlite")]
                Engine::Sqlite(d) => d.maintain(now()).map(|()| false),
                Engine::Journal(d) => d.maintain(now()),
            };
            if let Ok(true) = maintenance {
                wake.wake_all();
            }
            if let Err(e) = maintenance {
                eprintln!("maintenance: {}", e.message);
                if matches!(db, Engine::Journal(_)) {
                    std::process::exit(1);
                }
            }
            last = std::time::Instant::now();
        }
    }
}
async fn handle(State(state): State<Server>, uri: Uri, h: HeaderMap, body: Bytes) -> Response {
    let result = async {
        if let Some(auth) = &state.auth {
            timed!(SIGN, auth.verify(&h, &uri, &body))?;
        }
        let op = h
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("AmazonSQS."))
            .filter(|v| !v.starts_with('_'))
            .ok_or_else(|| {
                Error::bad("UnknownOperationException", "Expected an AmazonSQS action")
            })?;
        let p: Value = timed!(DECODE, serde_json::from_slice(&body))
            .map_err(|_| Error::bad("InvalidRequest", "Expected JSON"))?;
        if !p.is_object() {
            return Err(Error::invalid("Expected a JSON object"));
        }
        let p = Arc::new(p);
        if op != "ReceiveMessage" {
            return state.call(op, p).await;
        }
        let wake = state.wake.register(&p);
        let mut deadline = None;
        loop {
            let notification = wake.changed.notified();
            tokio::pin!(notification);
            notification.as_mut().enable();
            let mut value = state.call(op, p.clone()).await?;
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
                #[cfg(feature = "bench-trace")]
                queued: None,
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
    let (status, data, query_error) = match result {
        Ok(v) => (StatusCode::OK, v, None),
        Err(e) => (
            StatusCode::from_u16(e.status).unwrap(),
            e.body(),
            e.query_error(),
        ),
    };
    let mut response = (
        status,
        [
            ("content-type", "application/x-amz-json-1.0"),
            ("x-amzn-requestid", &uuid::Uuid::new_v4().to_string()),
        ],
        timed!(
            ENCODE,
            serde_json::to_vec(&data).expect("serialize JSON value")
        ),
    )
        .into_response();
    if let Some(query_error) = query_error {
        response.headers_mut().insert(
            "x-amzn-query-error",
            query_error.parse().expect("valid static AWS Query error"),
        );
    }
    response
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
        journal,
        #[cfg(feature = "cluster")]
        cluster,
        #[cfg(feature = "bench-segments")]
        segments,
    } = Cli::parse().command;
    #[cfg(not(feature = "bench-segments"))]
    let segments = false;
    let auth = match (access_key, secret_key) {
        (Some(key), Some(secret)) if !key.is_empty() && !secret.is_empty() => Some(Arc::new(
            auth::Credentials::new(key, secret, region.clone()),
        )),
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
    if journal && segments {
        bail!("Select only one storage engine");
    }
    let tls = if let (Some(cert), Some(key)) = (tls_cert, tls_key) {
        rustls::crypto::ring::default_provider()
            .install_default()
            .ok();
        Some(axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key).await?)
    } else {
        None
    };
    let wake = Waiters::default();
    #[cfg(feature = "cluster")]
    let (tx, cluster) = if cluster::enabled(&cluster) {
        if segments {
            bail!("Cluster mode uses only the replicated journal");
        }
        let cluster =
            cluster::Cluster::start(cluster, &data_dir, ctx, wake.clone(), tls.clone()).await?;
        (None, Some(cluster))
    } else {
        (
            Some(start_local(&data_dir, journal, segments, ctx, &wake)?),
            None,
        )
    };
    #[cfg(not(feature = "cluster"))]
    let tx = Some(start_local(&data_dir, journal, segments, ctx, &wake)?);
    let app = Router::new()
        .fallback(post(handle))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
        .with_state(Server {
            tx,
            wake,
            auth,
            #[cfg(feature = "cluster")]
            cluster,
        });
    if let Some(tls) = tls {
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

fn start_local(
    data_dir: &std::path::Path,
    journal: bool,
    segments: bool,
    ctx: api::Context,
    wake: &Waiters,
) -> Result<mpsc::Sender<Job>> {
    #[cfg(not(feature = "sqlite"))]
    let _ = (journal, segments);
    if data_dir.join("raft.identity").exists() {
        bail!("This is a cluster data directory");
    }
    let open_journal = || journal::Journal::open(data_dir).map(|j| Engine::Journal(Box::new(j)));
    #[cfg(feature = "sqlite")]
    let db = if journal {
        open_journal()
    } else {
        db::Db::open(data_dir, segments).map(Engine::Sqlite)
    };
    #[cfg(not(feature = "sqlite"))]
    let db = open_journal();
    let db = db.map_err(|e| anyhow::anyhow!("{}", e.message))?;
    #[cfg(feature = "bench-trace")]
    stages::install()?;
    let (tx, rx) = mpsc::channel(512);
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
                    #[cfg(feature = "bench-trace")]
                    queued: None,
                    op: "_maintenance".into(),
                    p: Arc::new(Value::Null),
                    reply,
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });
    Ok(tx)
}
