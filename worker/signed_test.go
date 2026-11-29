package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func signedFixture(t *testing.T, action string, status int, reply string, check func(map[string]any)) *SignedQueue {
	t.Helper()
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "secret"}, nil
	})
	q, err := NewSignedQueue("https://example.invalid", "https://example.invalid/jobs", "us-east-1", creds, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if r.Header.Get("X-Amz-Target") != "AmazonSQS."+action || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") || r.Header.Get("X-Amz-Date") == "" {
			t.Error("missing signed request headers")
		}
		var in map[string]any
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			return nil, err
		}
		if in["QueueUrl"] != "https://example.invalid/jobs" {
			t.Errorf("unexpected queue: %v", in)
		}
		if check != nil {
			check(in)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(reply))}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func TestSignedSendConfirmsBody(t *testing.T) {
	body := "hello"
	for _, tc := range []struct {
		status int
		reply  string
		ok     bool
	}{
		{200, `{"MessageId":"id","MD5OfMessageBody":"5d41402abc4b2a76b9719d911017c592"}`, true},
		{200, `{"MessageId":"id","MD5OfMessageBody":"wrong"}`, false},
		{200, `{"MD5OfMessageBody":"5d41402abc4b2a76b9719d911017c592"}`, false},
		{403, `{"__type":"AccessDenied"}`, false},
	} {
		q := signedFixture(t, "SendMessage", tc.status, tc.reply, func(in map[string]any) {
			if in["MessageBody"] != body {
				t.Error("message body changed")
			}
		})
		id, err := q.Send(context.Background(), body)
		if (err == nil) != tc.ok || (tc.ok && id != "id") {
			t.Fatalf("id=%q err=%v", id, err)
		}
	}
}

func TestSignedReceiveChecksBodyBeforeHandler(t *testing.T) {
	q := signedFixture(t, "ReceiveMessage", 200, `{"Messages":[{"Body":"bad","MD5OfBody":"unexpected","ReceiptHandle":"r"}]}`, func(in map[string]any) {
		if in["MaxNumberOfMessages"] != float64(2) || in["WaitTimeSeconds"] != float64(20) {
			t.Errorf("receive limits: %v", in)
		}
	})
	r, err := (signedWorkerClient{q}).ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{QueueUrl: &q.queueURL, MaxNumberOfMessages: 2, WaitTimeSeconds: 20})
	if err == nil || r != nil {
		t.Fatal("corrupt delivery accepted")
	}
}

func TestSignedPartialDeleteAcknowledgesConfirmedEntriesOnly(t *testing.T) {
	q := signedFixture(t, "DeleteMessageBatch", 200, `{"Successful":[{"Id":"1"}],"Failed":[{"Id":"0","Code":"x","SenderFault":true}]}`, func(in map[string]any) {
		if len(in["Entries"].([]any)) != 2 {
			t.Error("missing receipt")
		}
	})
	var got []string
	w := Worker{Client: signedWorkerClient{q}, QueueURL: q.queueURL, OnDeleted: func(m types.Message) { got = append(got, *m.ReceiptHandle) }}
	err := w.remove(context.Background(), []types.Message{msg("a"), msg("b")})
	if err == nil || fmt.Sprint(got) != "[b]" {
		t.Fatalf("confirmed %v, err %v", got, err)
	}
}
