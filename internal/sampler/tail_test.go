package sampler

import (
	"fmt"
	"testing"
	"time"

	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
)

func TestTailSamplerRetainsErrorsSlowAndAtomicTraces(t *testing.T) {
	now := time.Unix(1700000000, 0)
	ts := NewTailSampler(Config{
		DecisionWait:       5 * time.Second,
		LatencyThresholdMs: 500,
		ProbabilisticBps:   0, // Drop healthy fast traces deterministically for this assertion
		MaxBufferedTraces:  100,
	}).WithClock(func() time.Time { return now })

	// Trace with 2 spans where ONLY child span is ERROR -> BOTH spans must be kept atomically!
	ts.Ingest(otlp.Span{TraceID: "err-1", SpanID: "s1", ServiceName: "api", Name: "root", StatusCode: "OK", StartTimeNs: 0, EndTimeNs: 50e6})
	ts.Ingest(otlp.Span{TraceID: "err-1", SpanID: "s2", ServiceName: "db", Name: "query", StatusCode: "ERROR", StartTimeNs: 10e6, EndTimeNs: 40e6})

	// Slow trace (800ms >= 500ms threshold) -> kept!
	ts.Ingest(otlp.Span{TraceID: "slow-1", SpanID: "s3", ServiceName: "api", Name: "export", StatusCode: "OK", StartTimeNs: 0, EndTimeNs: 800e6})

	// Healthy fast trace (30ms) -> dropped!
	ts.Ingest(otlp.Span{TraceID: "fast-1", SpanID: "s4", ServiceName: "api", Name: "health", StatusCode: "OK", StartTimeNs: 0, EndTimeNs: 30e6})

	// Before DecisionWait expires, nothing flushes.
	if got := ts.FlushExpired(); len(got) != 0 {
		t.Fatalf("expected 0 spans before DecisionWait, got %d", len(got))
	}

	now = now.Add(6 * time.Second)
	kept := ts.FlushExpired()
	if len(kept) != 3 {
		t.Fatalf("expected 3 kept spans (2 from err-1 + 1 from slow-1), got %d", len(kept))
	}
	st := ts.Stats()
	if st.TracesKeptError != 1 || st.TracesKeptSlow != 1 || st.TracesDropped != 1 {
		t.Fatalf("unexpected sampler stats: %+v", st)
	}
}

func TestTailSamplerProbabilisticRateAndMemoryCapEviction(t *testing.T) {
	ts := NewTailSampler(Config{
		DecisionWait:       time.Minute,
		LatencyThresholdMs: 5000,
		ProbabilisticBps:   2000, // ~20%
		MaxBufferedTraces:  50,
	})
	keptOverflow := 0
	for i := 0; i < 500; i++ {
		flushed := ts.Ingest(otlp.Span{
			TraceID:     fmt.Sprintf("trace-%d", i),
			SpanID:      "s1",
			ServiceName: "svc",
			Name:        "op",
			StatusCode:  "OK",
			StartTimeNs: 0,
			EndTimeNs:   10e6,
		})
		keptOverflow += len(flushed)
	}
	keptOverflow += len(ts.FlushAll())
	st := ts.Stats()
	if st.EvictedOverflow == 0 {
		t.Fatal("expected overflow evictions when exceeding MaxBufferedTraces=50")
	}
	if keptOverflow < 60 || keptOverflow > 150 {
		t.Fatalf("expected ~20%% (~100) of 500 healthy traces kept, got %d", keptOverflow)
	}
}

func BenchmarkTailSamplerIngest(b *testing.B) {
	ts := NewTailSampler(Config{
		DecisionWait:       time.Minute,
		LatencyThresholdMs: 500,
		ProbabilisticBps:   1000,
		MaxBufferedTraces:  1024,
	})
	sp := otlp.Span{
		TraceID:     "t-fixed",
		SpanID:      "s-1",
		ServiceName: "api",
		Name:        "GET /items",
		StatusCode:  "OK",
		StartTimeNs: 0,
		EndTimeNs:   25e6,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i&255 == 0 {
			ts.FlushAll()
		}
		sp.TraceID = fmt.Sprintf("tr-%d", i&63)
		ts.Ingest(sp)
	}
}
