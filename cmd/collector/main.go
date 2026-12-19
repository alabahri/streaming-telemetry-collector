package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alabahri/streaming-telemetry-collector/internal/buffer"
	"github.com/alabahri/streaming-telemetry-collector/internal/cardinality"
	"github.com/alabahri/streaming-telemetry-collector/internal/ingest"
	"github.com/alabahri/streaming-telemetry-collector/internal/otlp"
	"github.com/alabahri/streaming-telemetry-collector/internal/sampler"
	"github.com/alabahri/streaming-telemetry-collector/internal/storage"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	port := os.Getenv("PORT")
	if port == "" {
		port = "4318"
	}

	var sink storage.SpanSink = storage.NewMemorySink()
	if dbURL := os.Getenv("DATABASE_URL"); dbURL != "" {
		pool, err := pgxpool.New(context.Background(), dbURL)
		if err != nil {
			logger.Error("failed to connect to postgres", "error", err)
			os.Exit(1)
		}
		defer pool.Close()
		sink = storage.NewPostgresSink(pool)
	}

	ring := buffer.New[otlp.Span](8192)
	ts := sampler.NewTailSampler(sampler.Config{
		DecisionWait:       3 * time.Second,
		LatencyThresholdMs: 500,
		ProbabilisticBps:   1000, // 10%
		MaxBufferedTraces:  10_000,
	})
	cg := cardinality.NewGuard(1000)
	srv := ingest.NewServer(ring, ts, cg, sink)

	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(250 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if err := srv.FlushOnce(context.Background(), false); err != nil {
					logger.Error("flush error", "error", err)
				}
			case <-stop:
				return
			}
		}
	}()

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("streaming telemetry collector listening", "port", port)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	close(stop)
	_ = srv.FlushOnce(context.Background(), true)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(ctx)
	logger.Info("collector shutdown complete")
}
