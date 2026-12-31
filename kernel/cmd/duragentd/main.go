package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1/duragentv1connect"
	"github.com/joycepoint-dev/duragent/kernel/internal/llmrouter"
	"github.com/joycepoint-dev/duragent/kernel/internal/sandbox"
	"github.com/joycepoint-dev/duragent/kernel/internal/scheduler"
	"github.com/joycepoint-dev/duragent/kernel/internal/server"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

const kernelVersion = "1.0.0"

type egressPolicyFile struct {
	Secrets map[string]string    `json:"secrets"`
	Rules   []sandbox.EgressRule `json:"rules"`
}

func loadEgressProxy(policyPath string, logger *slog.Logger) *sandbox.EgressProxy {
	if strings.TrimSpace(policyPath) == "" {
		return sandbox.NewEgressProxy(nil, nil)
	}
	raw, err := os.ReadFile(policyPath)
	if err != nil {
		logger.Error("failed to read egress policy file", "path", policyPath, "error", err)
		os.Exit(1)
	}
	var cfg egressPolicyFile
	if err := json.Unmarshal(raw, &cfg); err != nil {
		logger.Error("failed to parse egress policy JSON", "path", policyPath, "error", err)
		os.Exit(1)
	}
	logger.Info("loaded egress credential vault policy", "rules", len(cfg.Rules), "secrets", len(cfg.Secrets))
	return sandbox.NewEgressProxy(cfg.Secrets, cfg.Rules)
}

func parseFallbacks(spec string) map[string]string {
	out := map[string]string{}
	for _, pair := range strings.Split(spec, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if ok && strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

func main() {
	var (
		listenAddr      = flag.String("listen", envOrDefault("DURAGENT_LISTEN", ":8080"), "HTTP/ConnectRPC listen address")
		databaseURL     = flag.String("database-url", envOrDefault("DATABASE_URL", "postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable"), "PostgreSQL connection URL")
		migrateOnly     = flag.Bool("migrate-only", false, "Run database migrations and exit")
		llmProvider     = flag.String("llm-provider", envOrDefault("DURAGENT_LLM_PROVIDER", "mock"), "LLM provider: mock | openai")
		llmBaseURL      = flag.String("llm-base-url", envOrDefault("DURAGENT_LLM_BASE_URL", ""), "OpenAI-compatible base URL(s), comma-separated for multi-backend Prefix-Affinity routing")
		llmAPIKey       = flag.String("llm-api-key", envOrDefault("DURAGENT_LLM_API_KEY", ""), "API key for OpenAI-compatible provider")
		llmFallbacks    = flag.String("llm-fallbacks", envOrDefault("DURAGENT_LLM_FALLBACKS", "gpt-4o=gpt-4o-mini"), "Comma-separated model fallback rules (e.g. gpt-4o=gpt-4o-mini)")
		egressPolicy    = flag.String("egress-policy", envOrDefault("DURAGENT_EGRESS_POLICY", ""), "Path to JSON file defining Egress Credential Vault secrets and allowlist rules")
		corsOrigins     = flag.String("cors-origins", envOrDefault("DURAGENT_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173"), "Comma-separated CORS allowed origins")
		apiToken        = flag.String("api-token", envOrDefault("DURAGENT_API_TOKEN", ""), "Optional Bearer token required on control-plane endpoints")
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
		Provider:       *llmProvider,
		BaseURL:        *llmBaseURL,
		APIKey:         *llmAPIKey,
		FallbackModels: parseFallbacks(*llmFallbacks),
	})

	egress := loadEgressProxy(*egressPolicy, logger)
	svc := server.NewHandler(kernelVersion, st, llm, logger).WithSandbox(sandbox.NewWasmDriver(), egress)

	mux := http.NewServeMux()
	path, handler := duragentv1connect.NewDuragentServiceHandler(svc)
	mux.Handle(path, handler)
	server.RegisterHTTPRoutes(mux, kernelVersion, st, sched)

	origins := strings.Split(*corsOrigins, ",")
	httpHandler := server.WithCORS(server.WithBearerAuth(mux, *apiToken), origins...)

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           h2c.NewHandler(httpHandler, &http2.Server{}),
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
		"auth_enabled", strings.TrimSpace(*apiToken) != "",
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
