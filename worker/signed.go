package worker

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// SignedQueue sends individual bodies and runs workers against one queue.
// Methods may be used concurrently. Each SQS operation gets its own signed
// request. The client returns transport and service errors to the caller.
type SignedQueue struct {
	endpoint    string
	queueURL    string
	region      string
	credentials aws.CredentialsProvider
	transport   http.RoundTripper
	signer      *v4.Signer
}

// Share idle connections across queues using the default transport settings.
// Go's default of two idle connections per host leads to reconnects after bursts.
var signedTransport = sync.OnceValue(func() http.RoundTripper {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return http.DefaultTransport
	}
	tr := base.Clone()
	tr.MaxIdleConnsPerHost = max(256, tr.MaxIdleConnsPerHost)
	if tr.MaxIdleConns > 0 {
		tr.MaxIdleConns = max(tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
	return tr
})

// NewSignedQueue accepts the service endpoint and the QueueUrl returned by SQS.
// A nil transport uses a shared connection pool sized for concurrent workers.
func NewSignedQueue(endpoint, queueURL, region string, credentials aws.CredentialsProvider, transport http.RoundTripper) (*SignedQueue, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
		return nil, fmt.Errorf("invalid SQS endpoint")
	}
	if queueURL == "" || region == "" || credentials == nil {
		return nil, fmt.Errorf("queue URL, region and credentials are required")
	}
	if transport == nil {
		transport = signedTransport()
	}
	return &SignedQueue{endpoint: endpoint, queueURL: queueURL, region: region, credentials: credentials, transport: transport, signer: v4.NewSigner()}, nil
}

func (q *SignedQueue) call(ctx context.Context, op string, input, output any) error {
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, q.endpoint, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS."+op)
	cred, err := q.credentials.Retrieve(ctx)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(data)
	if err = q.signer.SignHTTP(ctx, cred, req, hex.EncodeToString(hash[:]), "sqs", q.region, time.Now()); err != nil {
		return err
	}
	resp, err := q.transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("SQS %s: HTTP %d: %s", op, resp.StatusCode, detail)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if output == nil && len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if output == nil {
		output = &struct{}{}
	}
	return json.Unmarshal(raw, output)
}

func matchesMD5(body string, digest *string) bool {
	if digest == nil {
		return false
	}
	sum := md5.Sum([]byte(body))
	return strings.EqualFold(hex.EncodeToString(sum[:]), *digest)
}

// Send returns the broker's message ID after verifying the body checksum.
func (q *SignedQueue) Send(ctx context.Context, body string) (string, error) {
	return q.send(ctx, body, "", "")
}

// SendFIFO requires a group. Use an empty deduplication ID with a queue
// configured for content-based deduplication.
func (q *SignedQueue) SendFIFO(ctx context.Context, body, group, deduplicationID string) (string, error) {
	if group == "" {
		return "", fmt.Errorf("FIFO send requires a message group ID")
	}
	return q.send(ctx, body, group, deduplicationID)
}

func (q *SignedQueue) send(ctx context.Context, body, group, dedup string) (string, error) {
	in := struct {
		QueueUrl, MessageBody  string
		MessageGroupId         string `json:",omitempty"`
		MessageDeduplicationId string `json:",omitempty"`
	}{q.queueURL, body, group, dedup}

	var out struct {
		MessageId        string
		MD5OfMessageBody *string
	}
	if err := q.call(ctx, "SendMessage", in, &out); err != nil {
		return "", err
	}
	if out.MessageId == "" || !matchesMD5(body, out.MD5OfMessageBody) {
		return "", fmt.Errorf("invalid SendMessage confirmation")
	}
	return out.MessageId, nil
}

// Run uses the same concurrency, handler and per-receipt confirmation rules as Worker.Run.
func (q *SignedQueue) Run(ctx context.Context, concurrency int, handle func(context.Context, types.Message) error, onDeleted func(types.Message)) error {
	w := Worker{Client: signedWorkerClient{q}, QueueURL: q.queueURL, Concurrency: concurrency, Handle: handle, OnDeleted: onDeleted}
	return w.Run(ctx)
}

// This adapter is private to Run and handles exactly the operations Worker issues.
type signedWorkerClient struct{ *SignedQueue }

func (q signedWorkerClient) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	req := struct {
		QueueUrl                             *string
		MaxNumberOfMessages, WaitTimeSeconds int32
	}{in.QueueUrl, in.MaxNumberOfMessages, in.WaitTimeSeconds}
	var out struct{ Messages []types.Message }
	if err := q.call(ctx, "ReceiveMessage", req, &out); err != nil {
		return nil, err
	}
	for _, m := range out.Messages {
		if m.Body == nil || !matchesMD5(*m.Body, m.MD5OfBody) {
			return nil, fmt.Errorf("invalid ReceiveMessage body checksum")
		}
	}
	return &sqs.ReceiveMessageOutput{Messages: out.Messages}, nil
}

func (q signedWorkerClient) DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	req := struct{ QueueUrl, ReceiptHandle *string }{in.QueueUrl, in.ReceiptHandle}
	return &sqs.DeleteMessageOutput{}, q.call(ctx, "DeleteMessage", req, nil)
}

func (q signedWorkerClient) DeleteMessageBatch(ctx context.Context, in *sqs.DeleteMessageBatchInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	req := struct {
		QueueUrl *string
		Entries  []types.DeleteMessageBatchRequestEntry
	}{in.QueueUrl, in.Entries}
	var out sqs.DeleteMessageBatchOutput
	err := q.call(ctx, "DeleteMessageBatch", req, &out)
	return &out, err
}
