package storage

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPostgresBatchInsertAndRLSIsolation(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live PostgreSQL 16 pgx.Batch & RLS integration test")
	}

	ctx := context.Background()
	adminPool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer adminPool.Close()

	ddlPath := filepath.Join("..", "..", "migrations", "001_telemetry.sql")
	ddl, err := os.ReadFile(ddlPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adminPool.Exec(ctx, string(ddl)); err != nil {
		t.Fatalf("migration failed: %v", err)
	}
	if _, err := adminPool.Exec(ctx, `
		DO $$
		BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_app') THEN
				CREATE ROLE telemetry_app LOGIN PASSWORD 'telemetry_pw' NOBYPASSRLS;
			END IF;
		END $$;
		GRANT USAGE ON SCHEMA public TO telemetry_app;
		GRANT SELECT, INSERT ON telemetry_spans, telemetry_metrics TO telemetry_app;
		GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO telemetry_app;
		TRUNCATE telemetry_spans, telemetry_metrics RESTART IDENTITY;
	`); err != nil {
		t.Fatalf("role setup failed: %v", err)
	}

	parsed, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	parsed.User = url.UserPassword("telemetry_app", "telemetry_pw")
	appPool, err := pgxpool.New(ctx, parsed.String())
	if err != nil {
		t.Fatal(err)
	}
	defer appPool.Close()

	sink := NewPostgresSink(appPool)
	spans := []otlp.Span{
		{TenantID: "tenant-a", TraceID: "tr-shared", SpanID: "s1", ServiceName: "api", Name: "root", StatusCode: "OK", StartTimeNs: 1, EndTimeNs: 100},
		{TenantID: "tenant-a", TraceID: "tr-shared", SpanID: "s2", ServiceName: "db", Name: "sql", StatusCode: "ERROR", StartTimeNs: 10, EndTimeNs: 80},
		{TenantID: "tenant-b", TraceID: "tr-shared", SpanID: "s9", ServiceName: "api", Name: "secret", StatusCode: "OK", StartTimeNs: 1, EndTimeNs: 50},
	}
	if err := sink.WriteSpans(ctx, spans); err != nil {
		t.Fatalf("pgx Batch WriteSpans failed: %v", err)
	}

	gotA, err := sink.GetTrace(ctx, "tenant-a", "tr-shared")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotA) != 2 {
		t.Fatalf("tenant-a expected 2 spans via RLS, got %d", len(gotA))
	}

	gotB, err := sink.GetTrace(ctx, "tenant-b", "tr-shared")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotB) != 1 || gotB[0].SpanID != "s9" {
		t.Fatalf("tenant-b RLS isolation violated: got %+v", gotB)
	}
}
