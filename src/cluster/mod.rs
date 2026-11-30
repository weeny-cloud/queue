#![allow(
    clippy::result_large_err,
    reason = "The OpenRaft storage and transport traits fix their error types"
)]

mod log;
mod machine;
mod network;

use crate::{Waiters, api::Context, error::Error, now};
use anyhow::{Context as _, ensure};
use axum_server::tls_rustls::RustlsConfig;
use clap::Args;
use openraft::{
    AnyError, BasicNode, Config, Raft, SnapshotPolicy, StorageError, StorageIOError,
    error::{ClientWriteError, RaftError},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, net::SocketAddr, path::Path, sync::Arc, time::Duration};
use uuid::Uuid;

type Node = BasicNode;
type StoreError = StorageError<u64>;
type Entry = openraft::Entry<Types>;
type WriteError = RaftError<u64, ClientWriteError<u64, Node>>;

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Request {
    pub(crate) op: String,
    pub(crate) args: Value,
    time: i64,
    pub(crate) nonce: u128,
    #[serde(default)]
    pub(crate) aws_parity: bool,
    #[serde(default)]
    pub(crate) reject_empty_fifo_batch: bool,
}

openraft::declare_raft_types!(
    Types:
        D = Request,
        R = crate::error::Result<Value>,
        SnapshotData = tokio::fs::File,
);

#[derive(Args)]
pub(crate) struct Options {
    /// Enable a cluster under this fixed node ID.
    #[arg(long, requires_all = ["cluster_listen", "cluster_peer", "cluster_secret", "public_url"], conflicts_with = "journal")]
    cluster_node: Option<u64>,
    /// Separate listener for authenticated Raft peers.
    #[arg(long, requires = "cluster_node")]
    cluster_listen: Option<SocketAddr>,
    /// Exactly three ID=URL entries, including this node.
    #[arg(long, requires = "cluster_node")]
    cluster_peer: Vec<String>,
    /// Shared key for private peer RPC traffic.
    #[arg(
        long,
        env = "WEENY_QUEUE_CLUSTER_SECRET",
        hide_env_values = true,
        requires = "cluster_node"
    )]
    cluster_secret: Option<String>,
}

#[derive(Clone)]
pub(crate) struct Cluster {
    raft: Raft<Types>,
    network: network::Network,
    id: u64,
    pending: Arc<tokio::sync::Semaphore>,
}

pub(crate) fn enabled(options: &Options) -> bool {
    options.cluster_node.is_some()
}

impl Cluster {
    pub(crate) async fn start(
        options: Options,
        dir: &Path,
        ctx: Context,
        wake: Waiters,
        tls: Option<RustlsConfig>,
    ) -> anyhow::Result<Self> {
        let id = options.cluster_node.expect("cluster enabled");
        let secret = options.cluster_secret.expect("required cluster secret");
        ensure!(
            secret.len() >= 32 && secret.bytes().all(|b| b.is_ascii_graphic()),
            "Cluster secret needs at least 32 printable non-space bytes"
        );
        let mut peers = BTreeMap::new();
        for peer in options.cluster_peer {
            let (node, addr) = peer
                .split_once('=')
                .context("Expected a cluster peer as ID=URL")?;
            let node: u64 = node.parse()?;
            let parsed = reqwest::Url::parse(addr).context("Invalid cluster peer URL")?;
            ensure!(
                parsed.scheme() == if tls.is_some() { "https" } else { "http" }
                    && parsed.host_str().is_some()
                    && parsed.port().is_some()
                    && parsed.path() == "/"
                    && parsed.query().is_none()
                    && parsed.fragment().is_none()
                    && parsed.username().is_empty()
                    && parsed.password().is_none(),
                "Cluster peers require an explicit address and port using the listener's HTTP or HTTPS scheme"
            );
            ensure!(
                node > 0
                    && peers
                        .insert(node, Node::new(addr.trim_end_matches('/')))
                        .is_none(),
                "Cluster node IDs must be distinct and positive"
            );
        }
        ensure!(
            peers.len() == 3 && peers.contains_key(&id),
            "Configure exactly three peers, including this node"
        );
        ensure!(
            peers
                .values()
                .map(|node| &node.addr)
                .collect::<std::collections::HashSet<_>>()
                .len()
                == 3,
            "Cluster peer addresses must be distinct"
        );
        let identity = serde_json::to_string(&(id, &peers, &ctx.base, &ctx.region))?;
        let machine = machine::Machine::open(dir, &identity, ctx, wake)?;
        let log = log::Log::open(&dir.join("raft-log.sqlite3"))?;
        std::fs::File::open(dir)?.sync_all()?;
        let config = Config {
            heartbeat_interval: 150,
            election_timeout_min: 600,
            election_timeout_max: 1200,
            max_payload_entries: 8,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(4096),
            max_in_snapshot_log_to_keep: 256,
            snapshot_max_chunk_size: 256 * 1024,
            ..Config::default()
        }
        .validate()?;
        let network = network::Network::new(secret)?;
        let raft = Raft::new(id, Arc::new(config), network.clone(), log, machine).await?;
        let cluster = Self {
            raft,
            network,
            id,
            pending: Arc::new(tokio::sync::Semaphore::new(256)),
        };
        cluster
            .network
            .serve(cluster.clone(), options.cluster_listen.unwrap(), tls)
            .await?;
        if peers
            .first_key_value()
            .is_some_and(|(first, _)| *first == id)
            && !cluster.raft.is_initialized().await?
        {
            cluster.raft.initialize(peers).await?;
        }
        let tick = cluster.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if tick.raft.current_leader().await == Some(tick.id) {
                    let _ = tick.local(tick.request("_maintenance", Value::Null)).await;
                }
            }
        });
        Ok(cluster)
    }

    fn request(&self, op: &str, args: Value) -> Request {
        Request {
            op: op.to_owned(),
            args,
            time: now(),
            nonce: Uuid::new_v4().as_u128(),
            aws_parity: true,
            reject_empty_fifo_batch: op == "SendMessageBatch",
        }
    }

    async fn local(&self, mut request: Request) -> Result<crate::error::Result<Value>, WriteError> {
        let Ok(_slot) = self.pending.try_acquire() else {
            return Ok(Err(Error::unavailable()));
        };
        {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow();
            if metrics.current_leader == Some(self.id)
                && metrics
                    .millis_since_quorum_ack
                    .is_some_and(|age| age > 1200)
            {
                return Ok(Err(Error::unavailable()));
            }
        }
        // Clocks and IDs are resolved once on the leader. The state machine
        // consumes the same time and nonce when any replica applies this log.
        request.time = now();
        match tokio::time::timeout(Duration::from_secs(4), self.raft.client_write(request)).await {
            Ok(answer) => answer.map(|response| response.data),
            Err(_) => Ok(Err(Error::unavailable())),
        }
    }

    pub(crate) async fn call(&self, op: &str, args: Arc<Value>) -> crate::error::Result<Value> {
        tokio::time::timeout(Duration::from_secs(4), async {
            match self.local(self.request(op, (*args).clone())).await {
                Ok(answer) => Ok(answer),
                Err(error) => {
                    // Forward only an explicit rejection from a follower. A timed-out
                    // or interrupted proposal might already have committed.
                    let leader = error
                        .forward_to_leader()
                        .and_then(|f| f.leader_node.as_ref())
                        .ok_or_else(Error::unavailable)?;
                    self.network
                        .forward(leader, self.request(op, (*args).clone()))
                        .await
                }
            }
        })
        .await
        .map_err(|_| Error::unavailable())??
    }
}

fn storage_error(write: bool, error: impl std::fmt::Display) -> StoreError {
    let source = AnyError::error(std::io::Error::other(error.to_string()));
    if write {
        StorageIOError::write(source)
    } else {
        StorageIOError::read(source)
    }
    .into()
}
