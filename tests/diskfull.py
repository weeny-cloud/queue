"""Fill a deliberately small fixture filesystem, reclaim its reserve, reconcile."""
import json, os, subprocess, sys, uuid
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
container,port=sys.argv[1:]
client=boto3.client("sqs",region_name="us-east-1",endpoint_url=f"http://127.0.0.1:{port}",
    aws_access_key_id="bench",aws_secret_access_key="bench-secret",config=Config(retries={"total_max_attempts":1}))
q=client.create_queue(QueueName="full")["QueueUrl"]
confirmed=set()
for i in range(100):
    try:
        body=str(uuid.uuid4())+"x"*250000
        client.send_message(QueueUrl=q,MessageBody=body);confirmed.add(body[:36])
    except ClientError as e:
        assert e.response["ResponseMetadata"]["HTTPStatusCode"]==500,e
        break
else:raise RuntimeError("fixture did not reach ENOSPC")
assert confirmed
subprocess.run(["docker","exec",container,"rm","/data/test-reserve"],check=True)
seen=set()
while True:
    m=client.receive_message(QueueUrl=q).get("Messages",[])
    if not m:break
    seen.add(m[0]["Body"][:36]);client.delete_message(QueueUrl=q,ReceiptHandle=m[0]["ReceiptHandle"])
print(json.dumps({"confirmed_before_full":len(confirmed),"missing_confirmed":len(confirmed-seen),"false_success_or_unexpected":len(seen-confirmed)}))
assert confirmed==seen

