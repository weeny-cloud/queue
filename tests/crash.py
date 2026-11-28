"""Interrupt a real broker, then reconcile message bodies against an external ledger.
Use --vm with a running isolated qemu fixture from tests/vm/host.sh.
"""
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time

import boto3
from botocore.config import Config

def main():
    args = argparse.ArgumentParser()
    args.add_argument("--binary", default="target/release/weeny-queue")
    args.add_argument("--journal", action="store_true")
    args.add_argument("--segments", action="store_true")
    args.add_argument("--vm", help="container running the disposable power-cut fixture")
    args.add_argument("--port", type=int)
    args.add_argument("--messages", type=int, default=200)
    args.add_argument("--report")
    opt=args.parse_args()
    with tempfile.TemporaryDirectory() as state:
        if opt.port:
            port=opt.port
        else:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1",0))
                port=sock.getsockname()[1]
        url=f"http://127.0.0.1:{port}"
        client=boto3.client("sqs",endpoint_url=url, region_name="us-east-1", aws_access_key_id="bench",
            aws_secret_access_key="bench-secret", config=Config(connect_timeout=2,read_timeout=4,retries={"total_max_attempts":1},max_pool_connections=24))
        proc=None
        def start():
            nonlocal proc
            if opt.vm:
                subprocess.run(["docker","exec","-d",opt.vm,"/fixture/start"], check=True)
            else:
                proc=subprocess.Popen([opt.binary,"serve","--listen",f"127.0.0.1:{port}","--data-dir",state]+(["--segments"] if opt.segments else ["--journal"] if opt.journal else []))
            end=time.monotonic()+120
            while time.monotonic()<end:
                try:client.list_queues();return
                except Exception:
                    if proc is not None and proc.poll() is not None:raise RuntimeError("broker startup failed")
                    time.sleep(.05)
            raise RuntimeError("restart timeout")
        def stop():
            if opt.vm:
                subprocess.run(["docker","exec",opt.vm,"/fixture/cut"],check=True)
            elif proc is not None and proc.poll() is None:
                proc.kill();proc.wait()
        start()
        try:
            q=client.create_queue(QueueName="recovery",Attributes={"VisibilityTimeout":"2"})["QueueUrl"]
            confirmed=set();deleted=set();uncertain=set();old_handles=set()
            def send(i):
                client.send_message(QueueUrl=q,MessageBody=str(i))
                return str(i)
            with concurrent.futures.ThreadPoolExecutor(12) as ex:
                confirmed.update(ex.map(send,range(opt.messages)))
            # Complete some jobs and leave others in flight, including extended leases.
            for turn in range(4):
                for m in client.receive_message(QueueUrl=q,MaxNumberOfMessages=10)["Messages"]:
                    if turn<2:
                        client.delete_message(QueueUrl=q,ReceiptHandle=m["ReceiptHandle"]);deleted.add(m["Body"])
                    else:
                        client.change_message_visibility(QueueUrl=q,ReceiptHandle=m["ReceiptHandle"],VisibilityTimeout=2)
                        old_handles.add(m["ReceiptHandle"])
            with concurrent.futures.ThreadPoolExecutor(12) as ex:
                fs={ex.submit(send,i):str(i) for i in range(opt.messages,opt.messages+60)}
                time.sleep(.005);stop()
                for f,i in fs.items():
                    try:confirmed.add(f.result())
                    except Exception:uncertain.add(i)
            # Keep the authoritative record outside the broker data directory.
            ledger={"confirmed":sorted(confirmed),"deleted":sorted(deleted),"unconfirmed":sorted(uncertain)}
            checkpoint=Path(state).parent/("ledger-"+Path(state).name+".json")
            try:
                checkpoint.write_text(json.dumps(ledger));t=time.monotonic();start();recovery_ms=(time.monotonic()-t)*1000
                seen=set();duplicate=0
                while True:
                    msgs=client.receive_message(QueueUrl=q,MaxNumberOfMessages=10,WaitTimeSeconds=3).get("Messages",[])
                    if not msgs:break
                    for m in msgs:
                        duplicate+=(m["Body"] in seen);seen.add(m["Body"])
                        assert m["ReceiptHandle"] not in old_handles
                    ans=client.delete_message_batch(QueueUrl=q,Entries=[{"Id":str(i),"ReceiptHandle":m["ReceiptHandle"]} for i,m in enumerate(msgs)])
                    assert not ans.get("Failed")
                missing=confirmed-deleted-seen;reappeared=seen&deleted
                report={"mode":"hard VM power cut" if opt.vm else "SIGKILL","confirmed":len(confirmed),
                    "confirmed_deletes":len(deleted),"ambiguous_sends":len(uncertain),"ambiguous_recovered":len(seen&uncertain),
                    "missing_confirmed":len(missing),"deleted_reappeared":len(reappeared),
                    "duplicate_during_drain":duplicate,"unexpected":len(seen-confirmed-uncertain),"restart_to_ready_ms":round(recovery_ms,2)}
                print(json.dumps(report))
                if opt.report:Path(opt.report).write_text(json.dumps(report,indent=2)+"\n")
                assert not missing and not reappeared and not seen-confirmed-uncertain,report
            finally:checkpoint.unlink(missing_ok=True)
        finally:stop()

if __name__=="__main__":main()

