# streaming-telemetry-collector

[![CI](https://github.com/alabahri/streaming-telemetry-collector/actions/workflows/ci.yml/badge.svg)](https://github.com/alabahri/streaming-telemetry-collector/actions/workflows/ci.yml)
![Go 1.23](https://img.shields.io/badge/Go-1.23-00ADD8?style=flat-square&logo=go&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL_16-pgx_Batch_%2B_RLS-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![License MIT](https://img.shields.io/badge/license-MIT-blue?style=flat-square)

High-throughput **OTLP/HTTP Telemetry Collector** written in **Go 1.23** featuring a **bounded generic ring buffer (`28.77 ns/op`, `0 allocs/op`)**, **atomic tail-based trace sampling** (100% error & slow-trace retention + deterministic FNV-1a probabilistic sampling), a **metric label cardinality guard** (`__overflow__` collapse), and **PostgreSQL 16 `pgx/v5` pipelined `Batch` inserts** protected by **`FORCE ROW LEVEL SECURITY`**.

---

## Architecture

```mermaid
flowchart LR
    APP[Instrumented Services] -->|POST /v1/traces| HTTP[OTLP/HTTP Ingest Server]
    APP -->|POST /v1/metrics| HTTP
    HTTP --> RB[Bounded RingBuffer<T>]
    RB -->|Full: 429 Backpressure Shed| APP
    RB --> TS[Tail-Based Trace Sampler]
    TS -->|100% Error / >=500ms / Hash %| PG[(PostgreSQL 16 pgx.Batch + FORCE RLS)]
    TS -.->|Healthy Fast Drop| DROP[Reclaimed Memory]
    HTTP --> CG[Metric Cardinality Guard]
    CG -->|Series Cap Exceeded| OV[Collapse to __overflow__]
    HTTP --> MET[Prometheus /metrics & /v1/traces/:id]
```

## Key Engineering Highlights

- **Bounded Backpressure Shedding:** Fixed-capacity generic `RingBuffer[T]` rejects overflow with `429 Too Many Requests` and increments `collector_ring_dropped_total`, preventing OOM under sudden burst traffic.
- **Atomic Tail-Based Trace Sampling:** Buffers spans grouped by `trace_id` inside `DecisionWait` (with oldest-trace eviction at `MaxBufferedTraces`). Keeps **100% of error traces** (even when only a nested child span fails), **100% of slow traces** (`>= LatencyThresholdMs`), and samples healthy fast traces deterministically via `FNV-1a(trace_id) % 10000`.
- **TSDB Cardinality Bomb Defense:** Caps unique label combinations per metric name and collapses excess labels to `__overflow__` while tracking `collector_cardinality_overflow_total`.
- **Pipelined Batch Postgres Storage + Tenant Isolation:** Pipelines kept spans via `pgx/v5` `SendBatch` inside tenant-scoped transactions enforced by `ENABLE` + `FORCE ROW LEVEL SECURITY` (avoiding PostgreSQL `COPY` limitations on RLS tables), backed by a composite trace-lookup index and partial `WHERE status_code = 'ERROR'` index.

---

## Verified Benchmarks

Captured inside `golang:1.23-alpine` (`linux/amd64`, `Intel(R) Core(TM) i7-10750H CPU @ 2.60GHz`):

```text
BenchmarkRingPushPop-12        35016825    28.77 ns/op     8 B/op   0 allocs/op
BenchmarkTailSamplerIngest-12   4334798   296.5 ns/op    312 B/op   2 allocs/op
```

Verification: `go vet ./...` clean, **6/6 tests PASS** (plus live `postgres:16-alpine` `pgx.CopyFrom` & non-superuser `telemetry_app` cross-tenant `FORCE RLS` integration job in GitHub Actions CI). Static binary: `13.7 MB`.

---

## HTTP API Reference

| Method & Path | Purpose |
|---|---|
| `POST /v1/traces` | Ingest OTLP/HTTP JSON spans (`X-Tenant-ID` scoped). Returns `202 Accepted` or `429` under saturation. |
| `POST /v1/metrics` | Ingest OTLP/HTTP JSON metrics through the cardinality guard. |
| `GET /v1/traces/{trace_id}` | Query persisted trace spans isolated by `X-Tenant-ID` RLS policy. |
| `GET /metrics` | Prometheus metrics (`collector_spans_ingested_total`, `collector_ring_dropped_total`, `collector_tail_traces_kept_*`, `collector_cardinality_overflow_total`). |
| `GET /healthz` | Liveness probe. |

---

## Quickstart

```bash
go vet ./...
go test -v -count=1 ./...
go test -bench=. -benchmem ./internal/buffer ./internal/sampler
docker compose up --build
```

## Design Decisions

See [ADR-001: Tail-Based Trace Sampling & Metric Cardinality Bounds](docs/ADR-001-tail-sampling-and-cardinality-bounds.md).

## License

MIT — Copyright (c) 2026 Ala Bahri.
