"""Black-box checks. Only runs against an explicitly local test endpoint."""
import os
import time
import threading
import sys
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
def check_batch_request_errors():
    from botocore.exceptions import ClientError

    q = new(name + "-batch-validation")
    cases = [
        ([], "EmptyBatchRequest"),
        ([{"Id": str(i), "MessageBody": "stray"} for i in range(11)], "TooManyEntriesInBatchRequest"),
        ([{"Id": "bad.id", "MessageBody": "stray"}], "InvalidBatchEntryId"),
        ([{"Id": "dup", "MessageBody": body} for body in ("a", "b")], "BatchEntryIdsNotDistinct"),
        ([{"Id": "huge", "MessageBody": "x" * 1_048_577}], "BatchRequestTooLong"),
    ]
    for entries, expected in cases:
        try:
            client.send_message_batch(QueueUrl=q, Entries=entries)
        except ClientError as exc:
            assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 400
            assert exc.response["Error"]["Code"] == "AWS.SimpleQueueService." + expected, exc
            assert exc.response["ResponseMetadata"]["HTTPHeaders"]["x-amzn-query-error"] == (
                "AWS.SimpleQueueService." + expected + ";Sender"
            )
        else:
            raise AssertionError(f"malformed batch succeeded: {expected}")
    assert recv(q, MaxNumberOfMessages=10) == []
    mixed = client.send_message_batch(QueueUrl=q, Entries=[
        {"Id": "kept", "MessageBody": "good"},
        {"Id": "empty", "MessageBody": ""},
        {"Id": "control", "MessageBody": "bad\x01"},
    ])
    assert [entry["Id"] for entry in mixed["Successful"]] == ["kept"]
    assert mixed["Failed"][:1] == [{
        "Id": "empty", "Code": "EmptyValue", "SenderFault": True,
        "Message": "No Value Found for SendMessageBatchRequestEntry.2.MessageBody.",
    }]
    assert [(entry["Id"], entry["Code"]) for entry in mixed["Failed"]] == [
        ("empty", "EmptyValue"), ("control", "InvalidMessageContents"),
    ]
    if "--journal" in sys.argv:
        fifo = new(name + "-batch-validation.fifo", FifoQueue="true", ContentBasedDeduplication="true")
        try:
            client.send_message_batch(QueueUrl=fifo, Entries=[
                {"Id": item, "MessageBody": body, "MessageGroupId": "fixture"}
                for item, body in (("kept", "good"), ("empty", ""))
            ])
        except ClientError as exc:
            assert exc.response["Error"] == {
                "Code": "InvalidParameterValue",
                "Message": "No Value Found for SendMessageBatchRequestEntry.2.MessageBody.",
            }
        else:
            raise AssertionError("FIFO batch with an empty body succeeded")
        assert recv(fifo, MaxNumberOfMessages=10) == []
    print("PASS boto3 batch request errors and atomic refusal")


def check_tags_and_fair_queue():
    from botocore.exceptions import ClientError

    queue_name = name + "-fair"
    q = client.create_queue(QueueName=queue_name, tags={"stage": "test", "remove": "me"})["QueueUrl"]
    qs.append(q)
    assert client.create_queue(QueueName=queue_name)["QueueUrl"] == q
    assert client.create_queue(QueueName=queue_name, tags={"stage": "test", "remove": "me"})["QueueUrl"] == q
    try:
        client.create_queue(QueueName=queue_name, tags={"stage": "different"})
    except ClientError as error:
        assert error.response["Error"]["Code"] == "QueueAlreadyExists", error
    else:
        raise AssertionError("create accepted a different tag set")
    client.tag_queue(QueueUrl=q, Tags={"stage": "updated", "owner": "parity"})
    client.untag_queue(QueueUrl=q, TagKeys=["remove"])
    assert client.list_queue_tags(QueueUrl=q)["Tags"] == {"stage": "updated", "owner": "parity"}
    client.tag_queue(QueueUrl=q, Tags={"space": "two\twords", "empty": ""})
    assert client.list_queue_tags(QueueUrl=q)["Tags"]["space"] == "two\twords"
    try:
        client.tag_queue(QueueUrl=q, Tags={"stage": "aws:reserved"})
    except ClientError:
        pass
    else:
        raise AssertionError("reserved tag value was accepted")
    client.untag_queue(QueueUrl=q, TagKeys=["space", "empty", "stage", "owner"])
    assert "Tags" not in client.list_queue_tags(QueueUrl=q)
    assert "_tags" not in client.get_queue_attributes(QueueUrl=q, AttributeNames=["All"])["Attributes"]

    for offset in (0, 10, 20):
        sent = client.send_message_batch(QueueUrl=q, Entries=[
            {"Id": str(i), "MessageBody": f"leased-{i}", "MessageGroupId": "hot"}
            for i in range(offset, offset + 10)])
        assert len(sent["Successful"]) == 10
    leased = []
    for _ in range(3):
        leased.extend(recv(q, MaxNumberOfMessages=10, VisibilityTimeout=30,
                           MessageSystemAttributeNames=["MessageGroupId"]))
    assert len(leased) == 30 and all(m["Attributes"]["MessageGroupId"] == "hot" for m in leased)
    send(q, "hot-backlog", MessageGroupId="hot")
    send(q, "quiet", MessageGroupId="quiet")
    send(q, "ungrouped")
    first = recv(q, MaxNumberOfMessages=2, MessageSystemAttributeNames=["MessageGroupId"])
    assert [m["Body"] for m in first] == ["quiet", "ungrouped"], first
    assert first[0]["Attributes"]["MessageGroupId"] == "quiet"
    assert "MessageGroupId" not in first[1].get("Attributes", {})
    assert recv(q)[0]["Body"] == "hot-backlog"
    print("PASS boto3 queue tags and Standard fair-queue group delivery")


def check_fifo_and_replay():
    import json
    from botocore.exceptions import ClientError

    fifo = new(name + ".fifo", FifoQueue="true", ContentBasedDeduplication="true")
    first = send(fifo, "a1", MessageGroupId="a")
    assert send(fifo, "a1", MessageGroupId="a")["MessageId"] == first["MessageId"]
    send(fifo, "a2", MessageGroupId="a")
    send(fifo, "b1", MessageGroupId="b")
    attempt = dict(MaxNumberOfMessages=2, ReceiveRequestAttemptId="first-a-batch",
                   MessageSystemAttributeNames=["MessageGroupId", "SequenceNumber"])
    batch = recv(fifo, **attempt)
    assert [m["Body"] for m in batch] == ["a1", "a2"]
    assert [m["Attributes"]["MessageGroupId"] for m in batch] == ["a", "a"]
    assert int(batch[0]["Attributes"]["SequenceNumber"]) < int(batch[1]["Attributes"]["SequenceNumber"])
    assert recv(fifo, **attempt) == batch
    other = recv(fifo)
    assert [m["Body"] for m in other] == ["b1"] and recv(fifo) == []
    for item in batch + other:
        client.delete_message(QueueUrl=fifo, ReceiptHandle=item["ReceiptHandle"])
    assert send(fifo, "a1", MessageGroupId="a")["MessageId"] == first["MessageId"]
    assert recv(fifo) == []

    dlq = new(name + "-replay-dlq")
    arn = client.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    source = new(name + "-replay-source", RedrivePolicy=json.dumps({
        "deadLetterTargetArn": arn, "maxReceiveCount": "1",
    }))
    original = send(source, "replay")
    msg = recv(source)[0]
    client.change_message_visibility(QueueUrl=source, ReceiptHandle=msg["ReceiptHandle"], VisibilityTimeout=0)
    assert recv(source) == []
    handle = client.start_message_move_task(SourceArn=arn, MaxNumberOfMessagesPerSecond=1)["TaskHandle"]
    assert client.cancel_message_move_task(TaskHandle=handle)["ApproximateNumberOfMessagesMoved"] == 0
    assert client.list_message_move_tasks(SourceArn=arn)["Results"][0]["Status"] == "CANCELLED"
    client.start_message_move_task(SourceArn=arn)
    recovered = recv(source, WaitTimeSeconds=5)
    assert [m["Body"] for m in recovered] == ["replay"]
    assert recovered[0]["MessageId"] != original["MessageId"]
    assert recv(dlq) == []
    task = client.list_message_move_tasks(SourceArn=arn)["Results"][0]
    assert task["Status"] == "COMPLETED" and task["ApproximateNumberOfMessagesMoved"] == 1
    try:
        client.start_message_move_task(SourceArn=arn, DestinationArn=arn)
    except ClientError as e:
        assert e.response["Error"]["Code"] == "InvalidParameterValue"
    else:
        raise AssertionError("replay accepted a source as its own destination")
    print("PASS boto3 FIFO order, send and receive deduplication, replay and cancellation")

try:
    check_batch_request_errors()
    check_tags_and_fair_queue()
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
    if "--journal" in sys.argv:
        check_fifo_and_replay()
finally:
    for url in reversed(qs):client.delete_queue(QueueUrl=url)

