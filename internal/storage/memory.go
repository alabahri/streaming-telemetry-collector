package storage

import (
	"context"
	"sync"

	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
)

// SpanSink abstracts persistent telemetry storage (in-memory or PostgreSQL CopyFrom).
type SpanSink interface {
	WriteSpans(ctx context.Context, spans []otlp.Span) error
	GetTrace(ctx context.Context, tenantID, traceID string) ([]otlp.Span, error)
}

// MemorySink provides a thread-safe in-memory SpanSink for local execution and tests.
type MemorySink struct {
	mu     sync.RWMutex
	byKey  map[string][]otlp.Span
}

// NewMemorySink constructs an empty MemorySink.
func NewMemorySink() *MemorySink {
	return &MemorySink{byKey: make(map[string][]otlp.Span)}
}

func (m *MemorySink) WriteSpans(_ context.Context, spans []otlp.Span) error {
	m.mu.Lock()
	for _, s := range spans {
		k := s.TenantID + ":" + s.TraceID
		m.byKey[k] = append(m.byKey[k], s)
	}
	m.mu.Unlock()
	return nil
}

func (m *MemorySink) GetTrace(_ context.Context, tenantID, traceID string) ([]otlp.Span, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	src := m.byKey[tenantID+":"+traceID]
	out := make([]otlp.Span, len(src))
	copy(out, src)
	return out, nil
}
