package otlp

import "errors"

// Span represents a simplified OTLP/HTTP trace span.
type Span struct {
	TenantID    string            `json:"tenant_id,omitempty"`
	TraceID     string            `json:"trace_id"`
	SpanID      string            `json:"span_id"`
	ParentID    string            `json:"parent_id,omitempty"`
	ServiceName string            `json:"service_name"`
	Name        string            `json:"name"`
	StatusCode  string            `json:"status_code"` // UNSET | OK | ERROR
	StartTimeNs int64             `json:"start_time_ns"`
	EndTimeNs   int64             `json:"end_time_ns"`
	Attributes  map[string]string `json:"attributes,omitempty"`
}

// DurationMs returns span duration in milliseconds.
func (s Span) DurationMs() float64 {
	if s.EndTimeNs <= s.StartTimeNs {
		return 0
	}
	return float64(s.EndTimeNs-s.StartTimeNs) / 1e6
}

// Validate enforces required OTLP fields.
func (s Span) Validate() error {
	if s.TraceID == "" || s.SpanID == "" {
		return errors.New("trace_id and span_id are required")
	}
	if s.ServiceName == "" || s.Name == "" {
		return errors.New("service_name and name are required")
	}
	if s.StatusCode == "" {
		return nil
	}
	switch s.StatusCode {
	case "UNSET", "OK", "ERROR":
		return nil
	default:
		return errors.New("status_code must be UNSET, OK, or ERROR")
	}
}

// MetricPoint represents a single OTLP/HTTP metric sample.
type MetricPoint struct {
	TenantID string            `json:"tenant_id,omitempty"`
	Name     string            `json:"name"`
	Labels   map[string]string `json:"labels,omitempty"`
	Value    float64           `json:"value"`
	TimeNs   int64             `json:"time_ns"`
}

// ExportTracesRequest is the JSON payload accepted by POST /v1/traces.
type ExportTracesRequest struct {
	Spans []Span `json:"spans"`
}

// ExportMetricsRequest is the JSON payload accepted by POST /v1/metrics.
type ExportMetricsRequest struct {
	Metrics []MetricPoint `json:"metrics"`
}
