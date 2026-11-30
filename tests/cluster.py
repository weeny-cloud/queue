"""Exercise authenticated peer replication, leader failure and a snapshot catch-up."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

SECRET = "disposable-local-raft-fixture-secret"
BINARY = Path(sys.argv[1]).resolve()


def request(port, path, data=None, headers=None):
    req = Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers or {})
    with urlopen(req, timeout=7) as response:
        return json.load(response)


def ports():
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(6)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in listeners]


def until(predicate, label, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := predicate():
            return value
        time.sleep(.05)
    raise AssertionError(f"timed out waiting for {label}")


class Fixture:
    def __init__(self, directory):
        self.directory = Path(directory)
        assigned = ports()
        self.data = dict(enumerate(assigned[:3], 1))
        self.peer = dict(enumerate(assigned[3:], 1))
        self.processes = {}
        self.headers = {"Authorization": f"Bearer {SECRET}"}

    def start(self, node):
        peers = [arg for i, port in self.peer.items()
                 for arg in ("--cluster-peer", f"{i}=http://127.0.0.1:{port}")]
        command = [str(BINARY), "serve", "--data-dir", str(self.directory / f"node{node}"),
                   "--listen", f"127.0.0.1:{self.data[node]}",
                   "--public-url", f"http://127.0.0.1:{self.data[1]}",
                   "--cluster-node", str(node), "--cluster-listen", f"127.0.0.1:{self.peer[node]}",
                   *peers]
        env = dict(os.environ, WEENY_QUEUE_CLUSTER_SECRET=SECRET)
        with (self.directory / f"node{node}.log").open("ab") as log:
            self.processes[node] = subprocess.Popen(command, env=env, stdout=log, stderr=log)

    def stop(self, node):
        proc = self.processes.pop(node)
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)

    def state(self, node):
        try:
            return request(self.peer[node], "/raft/state", headers=self.headers)
        except (OSError, HTTPError):
            proc = self.processes[node]
            if proc.poll() is not None:
                raise RuntimeError(f"node {node} exited with {proc.returncode}")
            return {}

    def leader(self, nodes):
        def agreed():
            observed = [self.state(node).get("leader") for node in nodes]
            return observed[0] if observed[0] in nodes and len(set(observed)) == 1 else None
        return until(agreed, f"leader among {nodes}")

    def sqs(self, node, op, **kwargs):
        return request(self.data[node], "/", json.dumps(kwargs).encode(),
                       {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS." + op})

    def run(self):
        for node in (2, 3, 1):
            self.start(node)
        leader = self.leader([1, 2, 3])
        follower = next(node for node in self.processes if node != leader)
        try:
            request(self.peer[leader], "/raft/state")
        except HTTPError as response:
            assert response.code == 401
        else:
            raise AssertionError("cluster accepted an unauthenticated peer request")
        # Client requests on a follower exercise a real forwarded SQS operation.
        queue = self.sqs(follower, "CreateQueue", QueueName="jobs")["QueueUrl"]
        q = {"QueueUrl": queue}
        self.sqs(leader, "SendMessage", MessageBody="deleted", **q)
        removed = self.sqs(leader, "ReceiveMessage", **q)["Messages"][0]
        self.sqs(follower, "DeleteMessage", ReceiptHandle=removed["ReceiptHandle"], **q)
        self.sqs(leader, "SendMessage", MessageBody="leased", **q)
        leased = self.sqs(follower, "ReceiveMessage", VisibilityTimeout=120, **q)["Messages"][0]

        fifo = self.sqs(follower, "CreateQueue", QueueName="orders.fifo",
                        Attributes={"FifoQueue": "true"})["QueueUrl"]
        sender = {"QueueUrl": fifo, "MessageBody": "order", "MessageGroupId": "one",
                  "MessageDeduplicationId": "order"}
        sent = self.sqs(leader, "SendMessage", **sender)
        receive = {"QueueUrl": fifo, "ReceiveRequestAttemptId": "try-once",
                   "VisibilityTimeout": 120}
        order = self.sqs(follower, "ReceiveMessage", **receive)["Messages"][0]

        dead = self.sqs(follower, "CreateQueue", QueueName="dead")["QueueUrl"]
        arn = self.sqs(follower, "GetQueueAttributes", QueueUrl=dead,
                       AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        src = self.sqs(leader, "CreateQueue", QueueName="replay", Attributes={
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": 1}),
        })["QueueUrl"]
        for body in ("first", "second"):
            self.sqs(follower, "SendMessage", QueueUrl=src, MessageBody=body)
        self.sqs(leader, "ReceiveMessage", QueueUrl=src, VisibilityTimeout=0, MaxNumberOfMessages=10)
        assert self.sqs(leader, "ReceiveMessage", QueueUrl=src, MaxNumberOfMessages=10)["Messages"] == []
        self.sqs(follower, "StartMessageMoveTask", SourceArn=arn, MaxNumberOfMessagesPerSecond=1)

        # Keep publishing across the leader kill and record every successful send.
        begin = threading.Event()
        def traffic():
            confirmed = set()
            for i in range(150):
                body = f"live-{i}"
                try:
                    self.sqs(follower, "SendMessage", MessageBody=body, **q)
                    confirmed.add(body)
                except HTTPError as e:
                    assert e.code == 503, e
                if i == 4:
                    begin.set()
                time.sleep(.02)
            return confirmed

        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(traffic)
            assert begin.wait(10)
            self.stop(leader)
            live_nodes = list(self.processes)
            new_leader = self.leader(live_nodes)
            confirmed = pending.result(timeout=40)
        assert len(confirmed) > 5 and "live-149" in confirmed
        assert self.sqs(new_leader, "SendMessage", **sender) == sent
        assert self.sqs(new_leader, "ReceiveMessage", **receive)["Messages"] == [order]
        self.sqs(new_leader, "DeleteMessage", QueueUrl=fifo, ReceiptHandle=order["ReceiptHandle"])
        assert self.sqs(new_leader, "ReceiveMessage", QueueUrl=fifo)["Messages"] == []

        def replay_done():
            tasks = self.sqs(new_leader, "ListMessageMoveTasks", SourceArn=arn)["Results"]
            return tasks and tasks[0]["Status"] == "COMPLETED" and tasks[0]["ApproximateNumberOfMessagesMoved"] == 2

        until(replay_done, "redrive completing after failover")
        replayed = self.sqs(new_leader, "ReceiveMessage", QueueUrl=src, MaxNumberOfMessages=10)["Messages"]
        assert [job["Body"] for job in replayed] == ["first", "second"]

        found = set()
        while jobs := self.sqs(new_leader, "ReceiveMessage", MaxNumberOfMessages=10, **q)["Messages"]:
            for msg in jobs:
                assert msg["Body"].startswith("live-") and msg["Body"] not in found, msg
                found.add(msg["Body"])
                self.sqs(new_leader, "DeleteMessage", ReceiptHandle=msg["ReceiptHandle"], **q)
        assert confirmed <= found, confirmed - found
        attrs = self.sqs(new_leader, "GetQueueAttributes", AttributeNames=["All"], **q)["Attributes"]
        assert attrs["ApproximateNumberOfMessagesNotVisible"] == "1", attrs
        self.sqs(new_leader, "DeleteMessage", ReceiptHandle=leased["ReceiptHandle"], **q)
        assert self.sqs(new_leader, "ReceiveMessage", **q)["Messages"] == []

        tagged = self.sqs(new_leader, "CreateQueue", QueueName="tagged",
                          tags={"owner": "test"})["QueueUrl"]
        self.sqs(new_leader, "SendMessage", QueueUrl=tagged, MessageBody="grouped",
                 MessageGroupId="tenant")

        # Drive enough log entries to compact and make the stopped follower
        # install a snapshot. Keep one visible job to verify full replay on restart.
        with ThreadPoolExecutor(max_workers=8) as pool:
            def read(_):
                return self.sqs(new_leader, "GetQueueUrl", QueueName="jobs")["QueueUrl"]
            assert set(pool.map(read, range(4200))) == {queue}
        until(lambda: self.state(new_leader).get("snapshot"), "leader snapshot", 30)
        self.sqs(new_leader, "SendMessage", MessageBody="after-snapshot", **q)
        self.start(leader)
        until(lambda: self.state(leader).get("snapshot"), "follower snapshot catch-up", 30)
        leader = self.leader([1, 2, 3])

        for node in list(self.processes):
            if node != leader:
                self.stop(node)
        try:
            self.sqs(leader, "SendMessage", MessageBody="minority", **q)
        except HTTPError as e:
            assert e.code == 503, e
        else:
            raise AssertionError("a minority node acknowledged a send")

        # After a total process restart durable Raft metadata and journals
        # reconstruct client state. A timed-out send's outcome is ambiguous.
        self.stop(leader)
        for node in (2, 3, 1):
            self.start(node)
        leader = self.leader([1, 2, 3])
        bodies = {job["Body"] for job in self.sqs(leader, "ReceiveMessage", MaxNumberOfMessages=10, **q)["Messages"]}
        assert "after-snapshot" in bodies and bodies <= {"after-snapshot", "minority"}, bodies
        assert self.sqs(leader, "ListQueueTags", QueueUrl=tagged)["Tags"] == {"owner": "test"}
        grouped = self.sqs(leader, "ReceiveMessage", QueueUrl=tagged,
                           MessageSystemAttributeNames=["MessageGroupId"])["Messages"][0]
        assert grouped["Body"] == "grouped" and grouped["Attributes"]["MessageGroupId"] == "tenant"
        print(f"PASS three-node failover retained {len(confirmed)} confirmed sends, preserved deletes and active leases")
        print("PASS durable FIFO retries and replay across failover, snapshot catch-up and no-quorum rejection")


with tempfile.TemporaryDirectory(prefix="weeny-cluster-") as directory:
    fixture = Fixture(directory)
    try:
        fixture.run()
    except Exception:
        for log in sorted(fixture.directory.glob("*.log")):
            print(log.name, log.read_text(), file=sys.stderr)
        raise
    finally:
        for node in list(fixture.processes):
            fixture.stop(node)
