package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1/duragentv1connect"
	"github.com/joycepoint-dev/duragent/kernel/internal/llmrouter"
	"github.com/joycepoint-dev/duragent/kernel/internal/scheduler"
	"github.com/joycepoint-dev/duragent/kernel/internal/server"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

const kernelVersion = "0.3.0-durable-scheduler"

func main() {
	var (
		listenAddr  = flag.String("listen", envOrDefault("DURAGENT_LISTEN", ":8080"), "HTTP/ConnectRPC listen address")
		databaseURL = flag.String("database-url", envOrDefault("DATABASE_URL", "postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable"), "PostgreSQL connection URL")
		migrateOnly = flag.Bool("migrate-only", false, "Run database migrations and exit")
		llmProvider     = flag.String("llm-provider", envOrDefault("DURAGENT_LLM_PROVIDER", "mock"), "LLM provider: mock | openai")
		llmBaseURL      = flag.String("llm-base-url", envOrDefault("DURAGENT_LLM_BASE_URL", ""), "OpenAI-compatible base URL (e.g. https://api.openai.com/v1)")
		llmAPIKey       = flag.String("llm-api-key", envOrDefault("DURAGENT_LLM_API_KEY", ""), "API key for OpenAI-compatible provider")
		reclaimInterval = flag.Duration("reclaim-interval", 500*time.Millisecond, "Interval for reclaiming expired worker leases")
		timerInterval   = flag.Duration("timer-interval", 250*time.Millisecond, "Interval for scanning suspended run timers")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *databaseURL)
	if err != nil {
		logger.Error("failed to initialize postgres pool", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		logger.Error("failed to connect to postgres", "error", err)
		os.Exit(1)
	}

	applied, err := store.Migrate(ctx, pool)
	if err != nil {
		logger.Error("database migration failed", "error", err)
		os.Exit(1)
	}
	logger.Info("database migrations ready", "newly_applied", len(applied))

	if *migrateOnly {
		return
	}

	st := store.New(pool)
	sched := scheduler.New(st, scheduler.Config{
		ReclaimInterval: *reclaimInterval,
		TimerInterval:   *timerInterval,
	}, logger)
	waitSched := sched.Start(ctx)
	defer waitSched()

	llm := llmrouter.NewFromConfig(llmrouter.Config{
		Provider: *llmProvider,
		BaseURL:  *llmBaseURL,
		APIKey:   *llmAPIKey,
	})

	svc := server.NewHandler(kernelVersion, st, llm, logger)
	mux := http.NewServeMux()
	path, handler := duragentv1connect.NewDuragentServiceHandler(svc)
	mux.Handle(path, handler)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"ok","version":%q}`, kernelVersion)
	})

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           h2c.NewHandler(mux, &http2.Server{}),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("duragentd kernel listening",
		"addr", *listenAddr,
		"version", kernelVersion,
		"llm_provider", *llmProvider,
	)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server exited with error", "error", err)
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
