package main

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Used only by the profiling workload. RoundTrip ends when response headers arrive.
type httpCount struct {
	calls atomic.Uint64
	ns    atomic.Uint64
}

type httpMeter struct {
	base http.RoundTripper
	ops  sync.Map
}

func (m *httpMeter) RoundTrip(r *http.Request) (*http.Response, error) {
	action := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.")
	counter, ok := m.ops.Load(action)
	if !ok {
		counter, _ = m.ops.LoadOrStore(action, new(httpCount))
	}
	start := time.Now()
	resp, err := m.base.RoundTrip(r)
	c := counter.(*httpCount)
	c.ns.Add(uint64(time.Since(start)))
	c.calls.Add(1)
	return resp, err
}

func (m *httpMeter) save(path string) error {
	snapshot := make(map[string]map[string]uint64)
	m.ops.Range(func(k, v any) bool {
		c := v.(*httpCount)
		snapshot[k.(string)] = map[string]uint64{"calls": c.calls.Load(), "roundtrip_ns": c.ns.Load()}
		return true
	})
	buf, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, buf, 0644)
}
