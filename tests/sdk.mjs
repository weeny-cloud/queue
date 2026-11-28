import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {SQSClient, CreateQueueCommand, SendMessageCommand, ReceiveMessageCommand, DeleteMessageCommand, DeleteQueueCommand} from '@aws-sdk/client-sqs';

const endpoint=process.env.QUEUE_TEST_URL || 'http://127.0.0.1:19324';
assert.equal(new URL(endpoint).hostname,'127.0.0.1');
const client=new SQSClient({endpoint, region:'us-east-1', credentials:{accessKeyId:'bench',secretAccessKey:'bench-secret'}});
const {QueueUrl}=await client.send(new CreateQueueCommand({QueueName:'js-'+randomUUID()}));
try {
 const {MessageId}=await client.send(new SendMessageCommand({QueueUrl, MessageBody:'hello from JavaScript'}));
 const {Messages:[job]}=await client.send(new ReceiveMessageCommand({QueueUrl,WaitTimeSeconds:1}));
 assert.equal(job.MessageId,MessageId);
 await client.send(new DeleteMessageCommand({QueueUrl,ReceiptHandle:job.ReceiptHandle}));
 console.log('PASS JavaScript SDK create, send, receive, delete');
} finally {await client.send(new DeleteQueueCommand({QueueUrl}));client.destroy();}

