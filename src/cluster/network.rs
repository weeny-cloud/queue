use super::{Cluster, Node, Request, Types, WriteError};
use crate::error::Error;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request as HttpRequest, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use axum_server::tls_rustls::RustlsConfig;
use hmac::{Hmac, Mac};
use openraft::{
    RaftNetwork, RaftNetworkFactory,
    error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::Sha256;
use std::{net::SocketAddr, sync::Arc, time::Duration};

#[derive(Clone)]
pub(super) struct Network {
    secret: Arc<str>,
    client: reqwest::Client,
}

pub(super) struct Peer {
    network: Network,
    id: u64,
    node: Node,
}
type RpcError<E> = RPCError<u64, Node, RaftError<u64, E>>;

impl Network {
    pub fn new(secret: String) -> anyhow::Result<Self> {
        Ok(Self {
            secret: secret.into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(4))
                .build()?,
        })
    }

    pub async fn serve(
        &self,
        cluster: Cluster,
        address: SocketAddr,
        tls: Option<RustlsConfig>,
    ) -> anyhow::Result<()> {
        let app = Router::new()
            .route("/raft/append", post(append))
            .route("/raft/vote", post(vote))
            .route("/raft/snapshot", post(snapshot))
            .route("/raft/forward", post(forward))
            .route("/raft/state", get(state))
            .layer(DefaultBodyLimit::max(68 * 1024 * 1024))
            .layer(middleware::from_fn_with_state(
                self.secret.clone(),
                authorize,
            ))
            .with_state(cluster);
        let listener = tokio::net::TcpListener::bind(address).await?;
        if let Some(tls) = tls {
            let server = axum_server::from_tcp_rustls(listener.into_std()?, tls)?;
            tokio::spawn(server.serve(app.into_make_service()));
        } else {
            tokio::spawn(async move { axum::serve(listener, app).await });
        }
        Ok(())
    }

    async fn call<T: DeserializeOwned>(
        &self,
        node: &Node,
        route: &str,
        request: impl Serialize,
        timeout: Duration,
    ) -> reqwest::Result<T> {
        self.client
            .post(format!("{}/raft/{route}", node.addr))
            .timeout(timeout)
            .bearer_auth(&*self.secret)
            .json(&request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
    }

    pub async fn forward(
        &self,
        node: &Node,
        request: Request,
    ) -> crate::error::Result<crate::error::Result<Value>> {
        let result: Result<crate::error::Result<Value>, WriteError> = self
            .call(node, "forward", request, Duration::from_secs(4))
            .await
            .map_err(|_| Error::unavailable())?;
        result.map_err(|_| Error::unavailable())
    }
}

async fn authorize(State(secret): State<Arc<str>>, request: HttpRequest, next: Next) -> Response {
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "));
    let mut expected = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    expected.update(b"Weeny Queue Raft peer");
    let valid = token.is_some_and(|token| {
        let mut received = Hmac::<Sha256>::new_from_slice(token.as_bytes()).unwrap();
        received.update(b"Weeny Queue Raft peer");
        received
            .verify_slice(&expected.finalize().into_bytes())
            .is_ok()
    });
    if valid {
        next.run(request).await
    } else {
        StatusCode::UNAUTHORIZED.into_response()
    }
}

async fn append(
    State(c): State<Cluster>,
    Json(request): Json<AppendEntriesRequest<Types>>,
) -> Json<Result<AppendEntriesResponse<u64>, RaftError<u64>>> {
    Json(c.raft.append_entries(request).await)
}

async fn vote(
    State(c): State<Cluster>,
    Json(request): Json<VoteRequest<u64>>,
) -> Json<Result<VoteResponse<u64>, RaftError<u64>>> {
    Json(c.raft.vote(request).await)
}

async fn snapshot(
    State(c): State<Cluster>,
    Json(request): Json<InstallSnapshotRequest<Types>>,
) -> Json<Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>> {
    Json(c.raft.install_snapshot(request).await)
}

async fn forward(
    State(c): State<Cluster>,
    Json(request): Json<Request>,
) -> Json<Result<crate::error::Result<Value>, WriteError>> {
    Json(c.local(request).await)
}

async fn state(State(c): State<Cluster>) -> Json<Value> {
    let metrics = c.raft.metrics();
    let metrics = metrics.borrow();
    Json(
        json!({"node":c.id,"leader":metrics.current_leader,"applied":metrics.last_applied,"snapshot":metrics.snapshot}),
    )
}

impl RaftNetworkFactory<Types> for Network {
    type Network = Peer;

    async fn new_client(&mut self, id: u64, node: &Node) -> Peer {
        Peer {
            network: self.clone(),
            id,
            node: node.clone(),
        }
    }
}

impl Peer {
    async fn request<T, E>(
        &self,
        route: &str,
        request: impl Serialize,
        option: RPCOption,
    ) -> Result<T, RpcError<E>>
    where
        T: DeserializeOwned,
        E: DeserializeOwned + std::error::Error,
    {
        let result: Result<T, RaftError<u64, E>> = self
            .network
            .call(&self.node, route, request, option.hard_ttl())
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        result.map_err(|e| RPCError::RemoteError(RemoteError::new(self.id, e)))
    }
}

impl RaftNetwork<Types> for Peer {
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RpcError<openraft::error::Infallible>> {
        self.request("append", request, option).await
    }

    async fn vote(
        &mut self,
        request: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RpcError<openraft::error::Infallible>> {
        self.request("vote", request, option).await
    }

    async fn install_snapshot(
        &mut self,
        request: InstallSnapshotRequest<Types>,
        option: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, RpcError<InstallSnapshotError>> {
        self.request("snapshot", request, option).await
    }
}
