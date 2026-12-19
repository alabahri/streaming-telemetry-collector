package sampler

import (
	"sync"
	"time"

	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
)

// Config configures deterministic tail-based trace sampling.
type Config struct {
	DecisionWait       time.Duration
	LatencyThresholdMs float64
	// ProbabilisticBps is the sampling rate in basis points (0..10000; 1000 = 10%) for healthy fast traces.
	ProbabilisticBps  uint32
	MaxBufferedTraces int
}

// Stats captures sampler retention telemetry.
type Stats struct {
	TracesEvaluated uint64
	TracesKeptError uint64
	TracesKeptSlow  uint64
	TracesKeptProb  uint64
	TracesDropped   uint64
	EvictedOverflow uint64
	SpansKept       uint64
	SpansDropped    uint64
}

type traceBuffer struct {
	spans      []otlp.Span
	hasError   bool
	minStartNs int64
	maxEndNs   int64
	firstSeen  time.Time
}

// TailSampler groups arriving spans by trace_id and retains/drops entire traces atomically:
// 1) 100% of traces containing any ERROR span.
// 2) 100% of traces whose end-to-end duration exceeds LatencyThresholdMs.
// 3) Deterministic FNV-1a probabilistic sampling for healthy fast traces.
type TailSampler struct {
	mu      sync.Mutex
	cfg     Config
	traces  map[string]*traceBuffer
	order   []string
	stats   Stats
	nowFn   func() time.Time
}

// NewTailSampler constructs a TailSampler with safe defaults.
func NewTailSampler(cfg Config) *TailSampler {
	if cfg.DecisionWait <= 0 {
		cfg.DecisionWait = 5 * time.Second
	}
	if cfg.LatencyThresholdMs <= 0 {
		cfg.LatencyThresholdMs = 500
	}
	if cfg.MaxBufferedTraces <= 0 {
		cfg.MaxBufferedTraces = 10_000
	}
	if cfg.ProbabilisticBps > 10_000 {
		cfg.ProbabilisticBps = 10_000
	}
	return &TailSampler{
		cfg:    cfg,
		traces: make(map[string]*traceBuffer, 256),
		nowFn:  time.Now,
	}
}

// WithClock overrides clock source for deterministic unit tests.
func (ts *TailSampler) WithClock(nowFn func() time.Time) *TailSampler {
	ts.nowFn = nowFn
	return ts
}

// Ingest adds a span into its trace buffer. If MaxBufferedTraces is exceeded,
// the oldest buffered trace is immediately evaluated and flushed to bound memory.
func (ts *TailSampler) Ingest(span otlp.Span) []otlp.Span {
	now := ts.nowFn()
	ts.mu.Lock()
	defer ts.mu.Unlock()

	var flushed []otlp.Span
	tb, exists := ts.traces[span.TraceID]
	if !exists {
		if len(ts.traces) >= ts.cfg.MaxBufferedTraces && len(ts.order) > 0 {
			oldestID := ts.order[0]
			ts.order = ts.order[1:]
			if old, ok := ts.traces[oldestID]; ok {
				delete(ts.traces, oldestID)
				ts.stats.EvictedOverflow++
				flushed = ts.evaluateLocked(oldestID, old)
			}
		}
		tb = &traceBuffer{
			minStartNs: span.StartTimeNs,
			maxEndNs:   span.EndTimeNs,
			firstSeen:  now,
		}
		ts.traces[span.TraceID] = tb
		ts.order = append(ts.order, span.TraceID)
	}
	tb.spans = append(tb.spans, span)
	if span.StatusCode == "ERROR" {
		tb.hasError = true
	}
	if span.StartTimeNs < tb.minStartNs {
		tb.minStartNs = span.StartTimeNs
	}
	if span.EndTimeNs > tb.maxEndNs {
		tb.maxEndNs = span.EndTimeNs
	}
	return flushed
}

// FlushExpired evaluates all traces whose DecisionWait window has elapsed and returns kept spans.
func (ts *TailSampler) FlushExpired() []otlp.Span {
	now := ts.nowFn()
	ts.mu.Lock()
	defer ts.mu.Unlock()

	var kept []otlp.Span
	remaining := ts.order[:0]
	for _, id := range ts.order {
		tb, ok := ts.traces[id]
		if !ok {
			continue
		}
		if now.Sub(tb.firstSeen) >= ts.cfg.DecisionWait {
			delete(ts.traces, id)
			kept = append(kept, ts.evaluateLocked(id, tb)...)
		} else {
			remaining = append(remaining, id)
		}
	}
	ts.order = remaining
	return kept
}

// FlushAll evaluates every currently buffered trace immediately.
func (ts *TailSampler) FlushAll() []otlp.Span {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	var kept []otlp.Span
	for _, id := range ts.order {
		if tb, ok := ts.traces[id]; ok {
			delete(ts.traces, id)
			kept = append(kept, ts.evaluateLocked(id, tb)...)
		}
	}
	ts.order = ts.order[:0]
	return kept
}

func (ts *TailSampler) evaluateLocked(traceID string, tb *traceBuffer) []otlp.Span {
	ts.stats.TracesEvaluated++
	if tb.hasError {
		ts.stats.TracesKeptError++
		ts.stats.SpansKept += uint64(len(tb.spans))
		return tb.spans
	}
	durMs := float64(tb.maxEndNs-tb.minStartNs) / 1e6
	if durMs >= ts.cfg.LatencyThresholdMs {
		ts.stats.TracesKeptSlow++
		ts.stats.SpansKept += uint64(len(tb.spans))
		return tb.spans
	}
	if ts.cfg.ProbabilisticBps > 0 && fnv1a32(traceID)%10_000 < ts.cfg.ProbabilisticBps {
		ts.stats.TracesKeptProb++
		ts.stats.SpansKept += uint64(len(tb.spans))
		return tb.spans
	}
	ts.stats.TracesDropped++
	ts.stats.SpansDropped += uint64(len(tb.spans))
	return nil
}

// Stats returns a thread-safe snapshot of sampling counters.
func (ts *TailSampler) Stats() Stats {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.stats
}

func fnv1a32(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	var h uint32 = offset32
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}
