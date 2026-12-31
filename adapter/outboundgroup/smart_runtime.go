package outboundgroup

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/geodata"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/smart/lightgbm"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
)

func waitGroupTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (s *Smart) warnStatsQueueDrop(dropped int64) {
	now := time.Now()
	s.statsWarnMu.Lock()
	if s.statsWarnLast.IsZero() || now.Sub(s.statsWarnLast) >= 10*time.Second {
		s.statsWarnLast = now
		s.statsWarnMu.Unlock()
		log.Warnln("[Smart] Stats queue is full for group [%s], dropped %d jobs", s.Name(), dropped)
		return
	}
	s.statsWarnMu.Unlock()
}

// Start starts the background tasks of the Smart group. It is idempotent and
// does nothing after Close. Parsing/constructing a Smart group never starts
// goroutines; only applied configurations call Start.
func (s *Smart) Start() {
	s.lifecycleMu.Lock()
	if s.closed || s.started {
		s.lifecycleMu.Unlock()
		return
	}
	s.started = true
	if s.store == nil {
		s.store = cachefile.GetSmartStore()
	}
	if s.ctx == nil {
		s.ctx, s.cancel = context.WithCancel(context.Background())
	}
	ctx := s.ctx

	startGlobalSmartTasks()
	startStatsWorkers()

	if s.preferASN {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := geodata.InitASN(); err != nil {
				log.Warnln("[Smart] Failed to load ASN database: %v", err)
			}
		}()
	}

	s.startTimedTask(ctx, 5*time.Minute, checkInterval, "Global orphaned groups Clean up", s.cleanupOrphanedGroups, true)
	s.startTimedTask(ctx, 10*time.Minute, cleanupInterval, "Group orphaned nodes clean up", s.cleanupOrphanedNodeCache, true)
	s.startTimedTask(ctx, 5*time.Minute, prefetchInterval, "Group targets prefetch", s.runPrefetch, false)
	s.startTimedTask(ctx, 5*time.Minute, checkInterval, "Group nodes stable check", s.checkNodesStable, false)
	s.startTimedTask(ctx, 5*time.Minute, rankingInterval, "Group nodes Ranking", s.updateNodeRanking, false)
	s.startTimedTask(ctx, 5*time.Minute, recoveryCheckInterval, "Group nodes recovery check", s.checkBlockedNodes, false)
	s.startTimedTask(ctx, 15*time.Minute, hostStatusCheckInterval, "Group host status check", s.checkHostStatus, false)
	s.startTimedTask(ctx, 10*time.Minute, cleanupInterval, "Group old records clean up", func() {
		s.store.CleanupOldRecords(s.Name(), s.configName)
	}, false)

	if s.useLightGBM {
		lightgbm.EnsureModelAsync()
	}
	s.lifecycleMu.Unlock()
}

// InitSmart is kept as a compatibility alias for Start.
func (s *Smart) InitSmart() {
	s.Start()
}

func startGlobalSmartTasks() {
	globalTasksOnce.Do(func() {
		go runGlobalTimedTask(5*time.Second, cacheParamAdjustInterval, func() {
			cachefile.GetSmartStore().AdjustCacheParameters()
		})
		go runGlobalTimedTask(5*time.Minute, flushQueueInterval, func() {
			cachefile.GetSmartStore().FlushQueue(true)
		})
	})
}

func runGlobalTimedTask(initialDelay, interval time.Duration, task func()) {
	waitTicker := time.NewTicker(100 * time.Millisecond)
	for tunnel.Status() != tunnel.Running {
		<-waitTicker.C
	}
	waitTicker.Stop()

	intervalJitter := time.Duration(rand.Float64() * 30.0 * float64(time.Second))
	time.Sleep(initialDelay + intervalJitter)

	if tunnel.Status() == tunnel.Running {
		task()
	}

	ticker := time.NewTicker(interval + intervalJitter)
	defer ticker.Stop()
	for range ticker.C {
		if tunnel.Status() == tunnel.Running {
			task()
		}
	}
}

func (s *Smart) startTimedTask(ctx context.Context, initialDelay, interval time.Duration, taskName string, task func(), runOnce bool) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()

		waitTicker := time.NewTicker(100 * time.Millisecond)
		for tunnel.Status() != tunnel.Running {
			select {
			case <-waitTicker.C:
			case <-ctx.Done():
				waitTicker.Stop()
				return
			}
		}
		waitTicker.Stop()

		jitterRange := 30.0
		intervalJitter := time.Duration(rand.Float64() * jitterRange * float64(time.Second))

		adjustedInitialDelay := initialDelay + intervalJitter
		adjustedInterval := interval + intervalJitter

		select {
		case <-time.After(adjustedInitialDelay):
		case <-ctx.Done():
			return
		}

		if tunnel.Status() == tunnel.Running {
			task()
		}

		if runOnce {
			if log.Level() <= log.DEBUG {
				log.Debugln("[Smart] Task [%s] completed", taskName)
			}
			return
		} else if log.Level() <= log.DEBUG {
			log.Debugln("[Smart] Task [%s] for group [%s] started, interval: %s", taskName, s.Name(), adjustedInterval.Round(time.Second).String())
		}

		ticker := time.NewTicker(adjustedInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if tunnel.Status() == tunnel.Running {
					task()
				}
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Close stops the background tasks and flushes pending statistics. It is
// idempotent and uses bounded waits for statistics and probes so configuration
// reloads are never blocked by slow external operations.
func (s *Smart) Close() error {
	s.lifecycleMu.Lock()
	if s.closed {
		done := s.closeDone
		s.lifecycleMu.Unlock()
		if done != nil {
			<-done
		}
		return nil
	}
	s.closed = true
	closeDone := make(chan struct{})
	s.closeDone = closeDone
	cancel := s.cancel
	probe := s.probe
	s.probe = nil
	s.lifecycleMu.Unlock()
	defer close(closeDone)

	if cancel != nil {
		cancel()
	}
	if probe != nil {
		probe.close(500 * time.Millisecond)
	}

	if !waitGroupTimeout(&s.wg, time.Second) {
		log.Warnln("[Smart] Close timed out waiting for background tasks of group [%s]", s.Name())
	}

	s.statsMu.Lock()
	if s.statsState != statsStateClosed {
		s.statsState = statsStateClosing
	}
	s.statsMu.Unlock()

	timeout := s.statsCloseWait
	if timeout <= 0 {
		timeout = defaultStatsCloseWait
	}
	s.waitStats(timeout)

	s.statsMu.Lock()
	s.statsState = statsStateClosed
	s.statsMu.Unlock()

	if s.store != nil {
		s.store.FlushQueue(true)
	}

	s.degradedConns.Clear()
	return nil
}

func (s *Smart) waitStats(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		s.statsWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		log.Warnln("[Smart] Close timed out waiting for stats jobs of group [%s], dropping remaining jobs", s.Name())
	}
}
