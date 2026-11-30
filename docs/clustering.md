# Run a three-node Weeny Queue cluster

Build the journal and cluster support into the same binary on each Linux host.

```sh
cargo build --release --locked --no-default-features --features cluster
```

Allocate three hosts with independent disks. Give each node a fresh, dedicated data directory and use the same three peer URLs, region, public SQS URL, and credentials on each machine. The smallest node ID bootstraps the cluster on its first start. Client requests can enter at any member. A follower forwards them to the current leader.

Set `WEENY_QUEUE_ACCESS_KEY` and `WEENY_QUEUE_SECRET_KEY` for the SQS API. Set `WEENY_QUEUE_CLUSTER_SECRET` to a separate shared secret of at least 32 printable characters. Restrict the peer port to the cluster members. Run the example on each node with its own numeric `NODE_ID`.

```sh
./target/release/weeny-queue serve \
  --data-dir /var/lib/weeny-queue-cluster \
  --listen 0.0.0.0:9324 \
  --public-url https://queue.example.com \
  --cluster-node "$NODE_ID" --cluster-listen 0.0.0.0:9334 \
  --cluster-peer 1=http://10.0.0.11:9334 \
  --cluster-peer 2=http://10.0.0.12:9334 \
  --cluster-peer 3=http://10.0.0.13:9334
```

The example assumes a private, trusted network for the peer connections and an HTTPS load balancer in front of the client ports. The balancer should remove unreachable members and preserve the signed Host header. To enable TLS at the broker too, use `--tls-cert` and `--tls-key`, advertise `https://` peer URLs, and give each broker a certificate whose names cover its advertised hostname and whose chain the other brokers trust. Keep the hosts' clocks synchronized. Peer state and the leader ID are available from `GET /raft/state` on the peer listener with the shared secret as a bearer token.

Each confirmed mutation is committed by OpenRaft after a durable majority stores the operation and the leader applies it. This covers messages, deletes, lease changes, queue settings, FIFO deduplication and replay tasks. With one member down, the remaining two can elect a leader and continue. A replica keeps a durable Raft log in a local SQLite WAL with FULL synchronization and rebuilds its journal projection from a durable snapshot and committed entries. The standalone journal build stays SQLite-free.

Stop all voters and back up their data directories before upgrading. Restart all voters on the new binary before resuming traffic. This applies to the releases that change replay semantics, including queue tags, Standard message groups, and FIFO batch validation. The upgraded data directories record the replay format so an older voter refuses to open them. To roll back, restore the pre-upgrade directories for the whole cluster.

During an election or quorum loss a gateway can return HTTP 503. A timed-out send can still commit. Use a FIFO deduplication ID on retries where duplicate enqueue matters. Workers may see a message again after its lease expires and should handle side effects idempotently.

This alpha has fixed membership. Restart a node with its own retained directory. Treat permanently lost media as a failed voter. The two healthy members can continue, and replacing a voter or changing peer addresses requires an operator migration workflow beyond the fixed-membership CLI. Start a fresh cluster on dedicated storage and move workloads through the SQS interface if you need a new topology. Each cluster's peer addresses and public URL are bound to its data directories.

Run `python3 tests/cluster.py target/release/weeny-queue` on a disposable test machine to exercise leader loss during writes, FIFO retry across failover, a lagging peer fetching a snapshot, loss of quorum, and restart of all members. The test uses three processes with separate directories on one machine. Use independent hosts for production fault isolation and clustered performance measurements.
