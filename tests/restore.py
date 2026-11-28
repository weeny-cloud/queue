"""Restore a stopped queue into a fresh directory, retaining leases and deletes."""
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import boto3
from botocore.config import Config

with tempfile.TemporaryDirectory() as tmp, socket.socket() as reservation:
    root = Path(tmp)
    reservation.bind(("127.0.0.1", 0))
    port = reservation.getsockname()[1]
    reservation.close()
    url = f"http://127.0.0.1:{port}"
    client = boto3.client("sqs", endpoint_url=url, region_name="us-east-1",
                          aws_access_key_id="bench", aws_secret_access_key="bench-secret",
                          config=Config(retries={"total_max_attempts": 1}))

    def start(directory):
        proc = subprocess.Popen(
            [sys.argv[1], "serve", *sys.argv[2:], "--data-dir", str(directory), "--listen", f"127.0.0.1:{port}"],
            env={**os.environ, "WEENY_QUEUE_ACCESS_KEY": "bench", "WEENY_QUEUE_SECRET_KEY": "bench-secret"})
        for _ in range(100):
            try:
                client.list_queues()
                return proc
            except Exception:
                if proc.poll() is not None:
                    raise
                time.sleep(.05)
        proc.terminate()
        proc.wait()
        raise RuntimeError("queue startup timed out")

    proc = start(root / "original")
    try:
        queue = client.create_queue(QueueName="backup")["QueueUrl"]
        for body in ("finished", "leased", "ready"):
            client.send_message(QueueUrl=queue, MessageBody=body)
        jobs = client.receive_message(QueueUrl=queue, MaxNumberOfMessages=2, VisibilityTimeout=300)["Messages"]
        assert {m["Body"] for m in jobs} == {"finished", "leased"}
        finished = next(m for m in jobs if m["Body"] == "finished")
        lease = next(m for m in jobs if m["Body"] == "leased")
        client.delete_message(QueueUrl=queue, ReceiptHandle=finished["ReceiptHandle"])
    finally:
        proc.terminate()
        proc.wait(timeout=10)
    shutil.copytree(root / "original", root / "restore")
    proc = start(root / "restore")
    try:
        available = client.receive_message(QueueUrl=queue, MaxNumberOfMessages=10)["Messages"]
        assert [m["Body"] for m in available] == ["ready"]
        client.change_message_visibility(QueueUrl=queue, ReceiptHandle=lease["ReceiptHandle"], VisibilityTimeout=0)
        retried = client.receive_message(QueueUrl=queue, MaxNumberOfMessages=10)["Messages"]
        assert [m["Body"] for m in retried] == ["leased"]
        assert retried[0]["ReceiptHandle"] != lease["ReceiptHandle"]
        print("PASS stopped-directory restore retained a confirmed delete, pending message and active lease")
    finally:
        proc.terminate()
        proc.wait(timeout=10)
