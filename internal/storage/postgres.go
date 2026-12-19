package storage

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresSink persists spans using pipelined pgx/v5 Batch inserts inside
// tenant-scoped transactions enforced by FORCE ROW LEVEL SECURITY.
// (Pipelined INSERT avoids PostgreSQL's COPY FROM limitations under RLS.)
type PostgresSink struct {
	pool *pgxpool.Pool
}

// NewPostgresSink constructs a PostgresSink backed by pool.
func NewPostgresSink(pool *pgxpool.Pool) *PostgresSink {
	return &PostgresSink{pool: pool}
}

// WriteSpans groups spans by tenant_id and pipelines each batch via pgx.Batch.
func (p *PostgresSink) WriteSpans(ctx context.Context, spans []otlp.Span) error {
	if len(spans) == 0 {
		return nil
	}
	byTenant := make(map[string][]otlp.Span)
	for _, s := range spans {
		tenant := s.TenantID
		if tenant == "" {
			tenant = "default"
		}
		byTenant[tenant] = append(byTenant[tenant], s)
	}

	const insertSQL = `
		INSERT INTO telemetry_spans (
			tenant_id, trace_id, span_id, parent_id,
			service_name, name, status_code,
			start_time_ns, end_time_ns, duration_ms, attributes
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)`

	for tenant, batch := range byTenant {
		tx, err := p.pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant_id', $1, true)", tenant); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("set tenant RLS context: %w", err)
		}

		pgBatch := &pgx.Batch{}
		for _, s := range batch {
			attrs := s.Attributes
			if attrs == nil {
				attrs = map[string]string{}
			}
			attrBytes, _ := json.Marshal(attrs)
			status := s.StatusCode
			if status == "" {
				status = "OK"
			}
			pgBatch.Queue(
				insertSQL,
				tenant, s.TraceID, s.SpanID, s.ParentID,
				s.ServiceName, s.Name, status,
				s.StartTimeNs, s.EndTimeNs, s.DurationMs(), string(attrBytes),
			)
		}

		br := tx.SendBatch(ctx, pgBatch)
		for range batch {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				_ = tx.Rollback(ctx)
				return fmt.Errorf("pgx batch insert span: %w", err)
			}
		}
		if err := br.Close(); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("pgx batch close: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// GetTrace returns spans for traceID visible under tenantID's RLS context.
func (p *PostgresSink) GetTrace(ctx context.Context, tenantID, traceID string) ([]otlp.Span, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant_id', $1, true)", tenantID); err != nil {
		return nil, err
	}

	rows, err := tx.Query(ctx,
		`SELECT tenant_id, trace_id, span_id, parent_id, service_name, name, status_code, start_time_ns, end_time_ns, attributes::text
		 FROM telemetry_spans
		 WHERE trace_id = $1
		 ORDER BY start_time_ns ASC`,
		traceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []otlp.Span
	for rows.Next() {
		var s otlp.Span
		var attrJSON string
		if err := rows.Scan(
			&s.TenantID, &s.TraceID, &s.SpanID, &s.ParentID,
			&s.ServiceName, &s.Name, &s.StatusCode,
			&s.StartTimeNs, &s.EndTimeNs, &attrJSON,
		); err != nil {
			return nil, err
		}
		if attrJSON != "" {
			_ = json.Unmarshal([]byte(attrJSON), &s.Attributes)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	_ = tx.Commit(ctx)
	return out, nil
}
