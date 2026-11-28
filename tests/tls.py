"""Verify the HTTPS entry point using a short-lived fixture CA and stock boto3."""
import os, socket, subprocess, sys, tempfile, time
from pathlib import Path
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

with tempfile.TemporaryDirectory() as tmp:
    root=Path(tmp); key=root/"key.pem"; cert=root/"cert.pem"
    subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
        "-subj","/CN=localhost","-addext","subjectAltName=IP:127.0.0.1",
        "-keyout",str(key),"-out",str(cert)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
    proc=subprocess.Popen([sys.argv[1],"serve","--listen",f"127.0.0.1:{port}","--data-dir",str(root/"data"),
        "--tls-cert",str(cert),"--tls-key",str(key)],env={**os.environ,"WEENY_QUEUE_ACCESS_KEY":"fixture","WEENY_QUEUE_SECRET_KEY":"fixture-secret"})
    try:
        def client(secret):
            return boto3.client("sqs",region_name="us-east-1",verify=str(cert),
                endpoint_url=f"https://127.0.0.1:{port}",aws_access_key_id="fixture",aws_secret_access_key=secret,
                config=Config(retries={"total_max_attempts":1}))
        c=client("fixture-secret")
        for _ in range(100):
            try:c.list_queues();break
            except Exception:
                if proc.poll() is not None:raise
                time.sleep(.05)
        else:raise RuntimeError("TLS listener unavailable")
        try:client("wrong-fixture-key").list_queues()
        except ClientError as e:assert e.response["ResponseMetadata"]["HTTPStatusCode"]==403
        else:raise RuntimeError("invalid signature accepted")
        print("PASS TLS trust validation, positive and negative SigV4 authentication")
    finally:
        proc.terminate();proc.wait(timeout=10)

