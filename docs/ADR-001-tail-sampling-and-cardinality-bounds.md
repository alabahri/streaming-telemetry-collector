# ADR-001: Tail-Based Trace Sampling & Metric Cardinality Bounds

- **Status:** Accepted
- **Date:** 2026-12-19

## Context
Head-based sampling decides whether to keep a trace before the request finishes, routinely discarding rare 500 errors and p99 latency spikes while storing 99% healthy health-check noise. Meanwhile, unbounded metric labels (such as `user_id` or `request_id`) cause time-series databases to OOM catastrophically.

## Decision
1. **Bounded Ring-Buffer Backpressure:** Incoming OTLP spans enter a fixed-capacity generic ring buffer (`RingBuffer[T]`). Under saturation, new spans are shed immediately with `429 Too Many Requests` and tracked via `collector_ring_dropped_total` instead of unbounded heap growth.
2. **Atomic Tail-Based Trace Sampling:** Spans are buffered by `trace_id` inside `DecisionWait` (capped by `MaxBufferedTraces`). When evaluated, the entire trace is kept atomically if *any* span has `status_code == ERROR` or duration exceeds `LatencyThresholdMs`; healthy fast traces use deterministic FNV-1a basis-point sampling.
3. **Hard Metric Cardinality Cap:** `cardinality.Guard` enforces `maxSeriesPerName` unique label signatures per metric and collapses overflow labels to `__overflow__`.
4. **PostgreSQL `pgx.Batch` Pipelined Inserts + `FORCE ROW LEVEL SECURITY`:** Pipelined `INSERT` batches minimize network round-trips while remaining 100% compatible with PostgreSQL `FORCE ROW LEVEL SECURITY` `WITH CHECK` policies (avoiding `COPY` restrictions under RLS).

## Consequences
- **Pros:** 100% retention of incident-critical error and tail-latency traces, bounded collector RAM under traffic spikes, zero TSDB cardinality bombs, strict multi-tenant data isolation.
- **Cons:** Tail sampling requires affinity routing by `trace_id` in multi-collector deployments and introduces `DecisionWait` latency before spans become searchable.
