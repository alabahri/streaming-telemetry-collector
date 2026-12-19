package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/alabahri/streaming-telemetry-collector/internal/buffer"
	"github.com/alabahri/streaming-telemetry-collector/internal/cardinality"
	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
	"github.com/alabahri/streaming-telemetry-collector/internal/sampler"
	"github.com/alabahri/streaming-telemetry-collector/internal/storage"
)

// Server exposes OTLP/HTTP JSON ingestion endpoints with bounded ring-buffer backpressure,
// tail-based sampling, cardinality protection, and Prometheus /metrics.
type Server struct {
	ring         *buffer.RingBuffer[otlp.Span]
	sampler      *sampler.TailSampler
	cardGuard    *cardinality.Guard
	sink         storage.SpanSink
	mux          *http.ServeMux
	spansIn      atomic.Uint64
	metricsIn    atomic.Uint64
	rejectedFull atomic.Uint64
}

// NewServer wires the ingestion pipeline and registers HTTP routes.
func NewServer(ring *buffer.RingBuffer[otlp.Span], ts *sampler.TailSampler, cg *cardinality.Guard, sink storage.SpanSink) *Server {
	s := &Server{
		ring:      ring,
		sampler:   ts,
		cardGuard: cg,
		sink:      sink,
		mux:       http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /v1/traces", s.handleIngestTraces)
	s.mux.HandleFunc("POST /v1/metrics", s.handleIngestMetrics)
	s.mux.HandleFunc("GET /v1/traces/{trace_id}", s.handleGetTrace)
	return s
}

// Handler returns the root HTTP handler.
func (s *Server) Handler() http.Handler { return s.mux }

// FlushOnce drains buffered spans through the tail sampler and writes kept spans to the sink.
func (s *Server) FlushOnce(ctx context.Context, flushAll bool) error {
	batch := s.ring.PopBatch(512)
	var kept []otlp.Span
	for _, sp := range batch {
		kept = append(kept, s.sampler.Ingest(sp)...)
	}
	if flushAll {
		kept = append(kept, s.sampler.FlushAll()...)
	} else {
		kept = append(kept, s.sampler.FlushExpired()...)
	}
	if len(kept) > 0 {
		return s.sink.WriteSpans(ctx, kept)
	}
	return nil
}

func (s *Server) handleIngestTraces(w http.ResponseWriter, r *http.Request) {
	tenant := r.Header.Get("X-Tenant-ID")
	if tenant == "" {
		tenant = "default"
	}
	var req otlp.ExportTracesRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid OTLP JSON payload", http.StatusBadRequest)
		return
	}
	accepted := 0
	dropped := 0
	for _, sp := range req.Spans {
		if err := sp.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if sp.TenantID == "" {
			sp.TenantID = tenant
		}
		if sp.StatusCode == "" {
			sp.StatusCode = "OK"
		}
		if s.ring.Push(sp) {
			accepted++
			s.spansIn.Add(1)
		} else {
			dropped++
			s.rejectedFull.Add(1)
		}
	}
	status := http.StatusAccepted
	if dropped > 0 && accepted == 0 {
		status = http.StatusTooManyRequests
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]int{"accepted": accepted, "dropped": dropped})
}

func (s *Server) handleIngestMetrics(w http.ResponseWriter, r *http.Request) {
	var req otlp.ExportMetricsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid OTLP metrics JSON", http.StatusBadRequest)
		return
	}
	overflowed := 0
	for _, m := range req.Metrics {
		_, ov := s.cardGuard.Sanitize(m.Name, m.Labels)
		if ov {
			overflowed++
		}
		s.metricsIn.Add(1)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]int{"accepted": len(req.Metrics), "cardinality_overflow": overflowed})
}

func (s *Server) handleGetTrace(w http.ResponseWriter, r *http.Request) {
	tenant := r.Header.Get("X-Tenant-ID")
	if tenant == "" {
		tenant = "default"
	}
	traceID := r.PathValue("trace_id")
	spans, err := s.sink.GetTrace(r.Context(), tenant, traceID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if len(spans) == 0 {
		http.Error(w, "trace not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"trace_id": traceID, "tenant_id": tenant, "spans": spans})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	dropped, hwm, cur := s.ring.Stats()
	st := s.sampler.Stats()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP collector_spans_ingested_total Total OTLP spans accepted into ring buffer.\n")
	fmt.Fprintf(w, "# TYPE collector_spans_ingested_total counter\n")
	fmt.Fprintf(w, "collector_spans_ingested_total %d\n", s.spansIn.Load())
	fmt.Fprintf(w, "# HELP collector_ring_dropped_total Total spans shed due to backpressure.\n")
	fmt.Fprintf(w, "# TYPE collector_ring_dropped_total counter\n")
	fmt.Fprintf(w, "collector_ring_dropped_total %d\n", dropped)
	fmt.Fprintf(w, "collector_ring_high_watermark %d\n", hwm)
	fmt.Fprintf(w, "collector_ring_current_len %d\n", cur)
	fmt.Fprintf(w, "collector_tail_traces_kept_error_total %d\n", st.TracesKeptError)
	fmt.Fprintf(w, "collector_tail_traces_kept_slow_total %d\n", st.TracesKeptSlow)
	fmt.Fprintf(w, "collector_tail_traces_kept_prob_total %d\n", st.TracesKeptProb)
	fmt.Fprintf(w, "collector_tail_traces_dropped_total %d\n", st.TracesDropped)
	fmt.Fprintf(w, "collector_cardinality_overflow_total %d\n", s.cardGuard.OverflowTotal())
}
