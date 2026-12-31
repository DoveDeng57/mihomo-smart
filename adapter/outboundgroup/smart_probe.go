package outboundgroup

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	probeCooldownWindow  = 5 * time.Minute
	probeWorkerCount     = 2
	probeStateMaxEntries = 4096
)

type probeKey struct {
	group  string
	config string
	target string
	node   string
}

// probeScheduler limits quality probes per (group, config, target, node):
// one in-flight probe per key and no repeated probe within the cooldown window.
type probeScheduler struct {
	ctx    context.Context
	cancel context.CancelFunc
	// cooldown is the minimum delay between two probes for the same key.
	cooldown time.Duration

	mu        sync.Mutex
	closed    bool
	inflight  map[probeKey]struct{}
	lastProbe map[probeKey]time.Time
	sem       chan struct{}
	wg        sync.WaitGroup

	skippedCooldown atomic.Int64
	skippedInflight atomic.Int64
	scheduled       atomic.Int64
}

func newProbeScheduler(parent context.Context, cooldown time.Duration, workers int) *probeScheduler {
	if parent == nil {
		parent = context.Background()
	}
	if workers <= 0 {
		workers = probeWorkerCount
	}
	ctx, cancel := context.WithCancel(parent)
	return &probeScheduler{
		ctx:       ctx,
		cancel:    cancel,
		cooldown:  cooldown,
		inflight:  make(map[probeKey]struct{}),
		lastProbe: make(map[probeKey]time.Time),
		sem:       make(chan struct{}, workers),
	}
}

// schedule runs fn for key when it is neither in-flight nor in cooldown.
func (p *probeScheduler) schedule(key probeKey, fn func(ctx context.Context)) bool {
	if p == nil || fn == nil {
		return false
	}
	now := time.Now()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return false
	}
	if _, ok := p.inflight[key]; ok {
		p.mu.Unlock()
		p.skippedInflight.Add(1)
		return false
	}
	if p.cooldown > 0 {
		if last, ok := p.lastProbe[key]; ok && now.Sub(last) < p.cooldown {
			p.mu.Unlock()
			p.skippedCooldown.Add(1)
			return false
		}
	}
	if len(p.lastProbe) > probeStateMaxEntries {
		for k, t := range p.lastProbe {
			if now.Sub(t) > p.cooldown {
				delete(p.lastProbe, k)
			}
		}
	}
	p.inflight[key] = struct{}{}
	p.lastProbe[key] = now
	p.mu.Unlock()

	p.scheduled.Add(1)
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer func() {
			p.mu.Lock()
			delete(p.inflight, key)
			p.mu.Unlock()
		}()
		select {
		case p.sem <- struct{}{}:
		case <-p.ctx.Done():
			return
		}
		defer func() { <-p.sem }()
		taskCtx, cancel := context.WithTimeout(p.ctx, C.DefaultTCPTimeout)
		defer cancel()
		fn(taskCtx)
	}()
	return true
}

func (p *probeScheduler) close(wait time.Duration) {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	if p.cancel != nil {
		p.cancel()
	}
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	if wait <= 0 {
		wait = time.Second
	}
	select {
	case <-done:
	case <-time.After(wait):
		log.Warnln("[Smart] Probe scheduler close timed out")
	}
}

func (s *Smart) getProbeScheduler() *probeScheduler {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.probe != nil {
		return s.probe
	}
	if s.closed {
		return nil
	}
	if s.ctx == nil {
		s.ctx, s.cancel = context.WithCancel(context.Background())
	}
	cooldown := s.probeCooldown
	if cooldown <= 0 {
		cooldown = probeCooldownWindow
	}
	s.probe = newProbeScheduler(s.ctx, cooldown, probeWorkerCount)
	return s.probe
}

func (s *Smart) scheduleQualityProbe(wildcardTarget, proxyName string, proxy C.Proxy, host, asnInfo string) bool {
	if proxy == nil || s.store == nil {
		return false
	}
	s.lifecycleMu.Lock()
	closed := s.closed
	s.lifecycleMu.Unlock()
	if closed {
		return false
	}
	sched := s.getProbeScheduler()
	if sched == nil {
		return false
	}
	key := probeKey{
		group:  s.Name(),
		config: s.configName,
		target: wildcardTarget,
		node:   proxyName,
	}
	return sched.schedule(key, func(ctx context.Context) {
		status, ok, err := s.runStatusTest(ctx, proxy, host)
		failure := false
		if err == nil {
			failure = !ok
			if failure && log.Level() <= log.DEBUG {
				log.Debugln("[Smart] Connection Group: [%s] - Node: [%s] - Target: [%s] detected abnormal response [%d]",
					s.Name(), proxyName, wildcardTarget, status)
			}
		}

		meta := &C.Metadata{Host: host, DstPort: 443}
		meta.SetSmartTarget(wildcardTarget)
		if asnInfo != "" {
			meta.SetDstIPASN(asnInfo)
		}
		var code int64
		if failure {
			code = 2
		}
		failedBlock := s.store.UpdateHostStatus(s.Name(), s.configName, wildcardTarget, meta, proxyName, s.maxFailedTimes, failure, true, code)
		if failure || failedBlock {
			s.findSameConnection(meta, proxyName, wildcardTarget, asnInfo)
		}
	})
}
