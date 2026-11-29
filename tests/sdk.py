"""Black-box checks. Only runs against an explicitly local test endpoint."""
import os
import time
import threading
import uuid
import boto3
from botocore.config import Config

endpoint = os.environ.get("QUEUE_TEST_URL", "http://127.0.0.1:19324")
assert endpoint.startswith(("http://127.0.0.1:", "https://127.0.0.1:"))
client = boto3.client("sqs", endpoint_url=endpoint, region_name="us-east-1",
    aws_access_key_id="bench", aws_secret_access_key="bench-secret",
    config=Config(retries={"total_max_attempts":1}))
name="sdk-"+uuid.uuid4().hex[:8]
qs=[]
def new(name, **attrs):
    url=client.create_queue(QueueName=name, Attributes=attrs)["QueueUrl"]
    qs.append(url)
    return url
def recv(q, **kw):
    return client.receive_message(QueueUrl=q, **kw).get("Messages",[])
def send(q,body,**kw):
    return client.send_message(QueueUrl=q,MessageBody=body,**kw)
try:
    import json
    dead=new(name+"-dead")
    arn=client.get_queue_attributes(QueueUrl=dead,AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    q=new(name,VisibilityTimeout="1",RedrivePolicy=json.dumps({"deadLetterTargetArn":arn,"maxReceiveCount":"2"}))
    assert client.get_queue_url(QueueName=name)["QueueUrl"]==q
    assert q in client.list_queues(QueueNamePrefix=name)["QueueUrls"]
    result={}
    def poll():
        result["msgs"]=recv(q,WaitTimeSeconds=4,MessageAttributeNames=["All"])
    thread=threading.Thread(target=poll);thread.start();time.sleep(.1)
    attrs={"size":{"StringValue":"24","DataType":"Number"}}
    sent=send(q,"hello",MessageAttributes=attrs)
    thread.join();first=result["msgs"][0];assert first["MessageId"]==sent["MessageId"]
    assert first["MD5OfMessageAttributes"]==sent["MD5OfMessageAttributes"]
    client.change_message_visibility(QueueUrl=q,ReceiptHandle=first["ReceiptHandle"],VisibilityTimeout=0)
    second=recv(q)[0];assert first["ReceiptHandle"]!=second["ReceiptHandle"]
    client.delete_message(QueueUrl=q,ReceiptHandle=first["ReceiptHandle"])
    time.sleep(1.05)
    assert not recv(q)
    assert recv(dead)[0]["Body"]=="hello"
    sent=client.send_message_batch(QueueUrl=q,Entries=[{"Id":"good","MessageBody":"ok"},{"Id":"bad","MessageBody":""}])
    assert [s["Id"] for s in sent["Successful"]]==["good"] and sent["Failed"][0]["Id"]=="bad"
    item=recv(q)[0]
    res=client.delete_message_batch(QueueUrl=q,Entries=[{"Id":"del","ReceiptHandle":item["ReceiptHandle"]}]);assert len(res["Successful"])==1
    send(q,"delayed",DelaySeconds=1);assert not recv(q);assert recv(q,WaitTimeSeconds=3)[0]["Body"]=="delayed"
    client.purge_queue(QueueUrl=q);assert recv(q)==[]
    from concurrent.futures import ThreadPoolExecutor
    handoff = new(name + "-handoff", VisibilityTimeout="30")
    with ThreadPoolExecutor(max_workers=24) as pool:
        waiting = [pool.submit(recv, handoff, WaitTimeSeconds=5) for _ in range(24)]
        time.sleep(.2)
        for i in range(24):
            send(handoff, str(i))
        jobs = [task.result()[0] for task in waiting]
    assert {job["Body"] for job in jobs} == {str(i) for i in range(24)}
    assert not recv(handoff)
    for job in jobs:
        client.delete_message(QueueUrl=handoff, ReceiptHandle=job["ReceiptHandle"])
    assert not recv(handoff, WaitTimeSeconds=1)
    send(handoff, "after-timeout")
    assert recv(handoff)[0]["Body"] == "after-timeout"
    retryq = new(name + "-expiry", VisibilityTimeout="1")
    with ThreadPoolExecutor(max_workers=2) as pool:
        waiting = [pool.submit(recv, retryq, WaitTimeSeconds=7) for _ in range(2)]
        time.sleep(.15)
        send(retryq, "redeliver")
        both = [task.result(timeout=4)[0] for task in waiting]
        assert both[0]["MessageId"] == both[1]["MessageId"]
        assert both[0]["ReceiptHandle"] != both[1]["ReceiptHandle"]
    print("PASS concurrent long polls, unique leases, and cancelled waiter cleanup")
    print("PASS boto3 lifecycle, attributes, batch failures, leases, long polling, DLQ and purge")
finally:
    for url in reversed(qs):client.delete_queue(QueueUrl=url)

