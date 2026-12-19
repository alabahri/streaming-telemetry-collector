package ingest

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alabahri/streaming-telemetry-collector/internal/buffer"
	"github.com/alabahri/streaming-telemetry-collector/internal/cardinality"
	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
	"github.com/alabahri/streaming-telemetry-collector/internal/sampler"
	"github.com/alabahri/streaming-telemetry-collector/internal/storage"
)

func TestIngestTracesFlushQueryAndBackpressure(t *testing.T) {
	ring := buffer.New[otlp.Span](2)
	ts := sampler.NewTailSampler(sampler.Config{
		DecisionWait:       time.Millisecond,
		LatencyThresholdMs: 500,
		ProbabilisticBps:   0,
		MaxBufferedTraces:  100,
	})
	cg := cardinality.NewGuard(1)
	sink := storage.NewMemorySink()
	srv := NewServer(ring, ts, cg, sink)
	httpSrv := httptest.NewServer(srv.Handler())
	defer httpSrv.Close()

	payload := `{"spans":[
		{"trace_id":"t1","span_id":"s1","service_name":"api","name":"root","status_code":"OK","start_time_ns":0,"end_time_ns":10000000},
		{"trace_id":"t1","span_id":"s2","service_name":"db","name":"query","status_code":"ERROR","start_time_ns":1000000,"end_time_ns":9000000}
	]}`
	req, _ := http.NewRequest(http.MethodPost, httpSrv.URL+"/v1/traces", bytes.NewBufferString(payload))
	req.Header.Set("X-Tenant-ID", "acme")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp.StatusCode)
	}

	// Ring capacity is 2 -> 3rd span must trigger 429 backpressure shedding!
	overflow := `{"spans":[{"trace_id":"t2","span_id":"s3","service_name":"api","name":"x","status_code":"OK","start_time_ns":0,"end_time_ns":1000000}]}`
	req2, _ := http.NewRequest(http.MethodPost, httpSrv.URL+"/v1/traces", bytes.NewBufferString(overflow))
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 when ring buffer full, got %d", resp2.StatusCode)
	}

	if err := srv.FlushOnce(context.Background(), true); err != nil {
		t.Fatal(err)
	}

	// Query retained error trace for tenant acme.
	getReq, _ := http.NewRequest(http.MethodGet, httpSrv.URL+"/v1/traces/t1", nil)
	getReq.Header.Set("X-Tenant-ID", "acme")
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 querying error trace t1, got %d", getResp.StatusCode)
	}

	// Verify Prometheus metrics.
	mResp, err := http.Get(httpSrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer mResp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(mResp.Body)
	if !strings.Contains(buf.String(), "collector_ring_dropped_total 1") {
		t.Fatalf("expected ring drop counter = 1:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), "collector_tail_traces_kept_error_total 1") {
		t.Fatalf("expected error trace kept counter = 1:\n%s", buf.String())
	}
}
