package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

// Config controls background scheduling intervals and batch sizes.
type Config struct {
	ReclaimInterval time.Duration
	TimerInterval   time.Duration
	BatchSize       int
}

// Scheduler runs the background lease reclaimer and suspended timer scanner.
type Scheduler struct {
	store  *store.Store
	cfg    Config
	logger *slog.Logger

	reclaimedTotal   atomic.Int64
	timersFiredTotal atomic.Int64
}

// New creates a Scheduler with sensible defaults.
func New(st *store.Store, cfg Config, logger *slog.Logger) *Scheduler {
	if cfg.ReclaimInterval <= 0 {
		cfg.ReclaimInterval = 500 * time.Millisecond
	}
	if cfg.TimerInterval <= 0 {
		cfg.TimerInterval = 250 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 200
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		store:  st,
		cfg:    cfg,
		logger: logger,
	}
}

// ReclaimedTotal returns the cumulative number of zombie leases reclaimed.
func (s *Scheduler) ReclaimedTotal() int64 {
	return s.reclaimedTotal.Load()
}

// TimersFiredTotal returns the cumulative number of suspended timers/timeouts fired.
func (s *Scheduler) TimersFiredTotal() int64 {
	return s.timersFiredTotal.Load()
}

// Start launches the reclaimer and timer scanner goroutines until ctx is canceled.
// It performs an immediate startup pass and drains full batches back-to-back to prevent backlog starvation.
func (s *Scheduler) Start(ctx context.Context) func() {
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		s.runReclaimer(ctx)
	}()
	go func() {
		defer wg.Done()
		s.runTimerScanner(ctx)
	}()

	return wg.Wait
}

func (s *Scheduler) drainReclaimer(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := s.store.ReclaimExpiredLeases(ctx, s.cfg.BatchSize)
		if err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("lease reclaim failed", "error", err)
			}
			return
		}
		if n > 0 {
			s.reclaimedTotal.Add(int64(n))
			s.logger.Info("reclaimed expired worker leases", "count", n)
		}
		if n < s.cfg.BatchSize {
			return
		}
	}
}

func (s *Scheduler) runReclaimer(ctx context.Context) {
	s.drainReclaimer(ctx)
	ticker := time.NewTicker(s.cfg.ReclaimInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.drainReclaimer(ctx)
		}
	}
}

func (s *Scheduler) drainTimers(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := s.store.WakeExpiredTimers(ctx, s.cfg.BatchSize)
		if err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("timer scan failed", "error", err)
			}
			return
		}
		if n > 0 {
			s.timersFiredTotal.Add(int64(n))
			s.logger.Info("woke expired suspended runs", "count", n)
		}
		if n < s.cfg.BatchSize {
			return
		}
	}
}

func (s *Scheduler) runTimerScanner(ctx context.Context) {
	s.drainTimers(ctx)
	ticker := time.NewTicker(s.cfg.TimerInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.drainTimers(ctx)
		}
	}
}
