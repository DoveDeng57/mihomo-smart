package outboundgroup

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/mihomo/adapter/provider"
	commonatomic "github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type testConn struct {
	C.Conn
	closed atomic.Bool
}

func (c *testConn) AppendToChains(adapter C.ProxyAdapter) {}
func (c *testConn) Chains() C.Chain                       { return C.Chain{"TEST"} }
func (c *testConn) ProviderChains() C.Chain               { return nil }
func (c *testConn) RemoteDestination() string             { return "" }
func (c *testConn) Close() error {
	c.closed.Store(true)
	return nil
}

type testProxy struct {
	C.Proxy
	name      string
	delay     uint16
	alive     bool
	isL3      bool
	proxyType C.AdapterType
	dials     atomic.Int64
	statusURL atomic.Value
}

func (p *testProxy) Name() string                      { return p.name }
func (p *testProxy) Type() C.AdapterType               { return p.proxyType }
func (p *testProxy) AliveForTestUrl(string) bool       { return p.alive }
func (p *testProxy) LastDelayForTestUrl(string) uint16 { return p.delay }
func (p *testProxy) SupportUDP() bool                  { return true }
func (p *testProxy) IsL3Protocol(*C.Metadata) bool     { return p.isL3 }
func (p *testProxy) Adapter() C.ProxyAdapter           { return p }
func (p *testProxy) Close() error                      { return nil }
func (p *testProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	p.dials.Add(1)
	return &testConn{}, nil
}
func (p *testProxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	p.dials.Add(1)
	return nil, nil
}
func (p *testProxy) StatusTest(ctx context.Context, url string) (uint16, bool, error) {
	p.statusURL.Store(url)
	return 403, false, nil
}

func newTestSmartWithProxies(t *testing.T, name string, proxies []C.Proxy, distribution string, candidate int) (*Smart, func()) {
	t.Helper()
	d, err := bbolt.Open(filepath.Join(t.TempDir(), "smart.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	store := smart.NewStore(d)
	hc := provider.NewHealthCheck(proxies, C.DefaultTestURL, 5000, 0, true, nil)
	pd, err := provider.NewCompatibleProvider(name+"-provider", proxies, hc)
	if err != nil {
		t.Fatal(err)
	}
	s := &Smart{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           name,
			Type:           C.Smart,
			MaxFailedTimes: 5,
			EmptyFallback:  proxies[0],
			Providers:      []P.ProxyProvider{pd},
		}),
		store:          store,
		rrCurrent:      make(map[string]*rrState),
		testUrl:        C.DefaultTestURL,
		configName:     "cfg",
		distribution:   distribution,
		candidateCount: candidate,
		sampleRate:     1,
	}
	return s, func() { _ = d.Close() }
}

func TestUnwrapIsPureAndSingleDecisionPerConnection(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
	b := &testProxy{name: "B", alive: true, proxyType: C.Compatible}
	s, cleanup := newTestSmartWithProxies(t, "SmartRR", []C.Proxy{a, b}, "weighted-round-robin", 3)
	defer cleanup()

	previewMeta := &C.Metadata{Host: "example.com", DstPort: 443, DstIP: netip.MustParseAddr("1.2.3.4")}
	_ = s.Unwrap(previewMeta, false)
	_ = s.Unwrap(previewMeta, false)
	_ = s.IsL3Protocol(previewMeta)
	if previewMeta.GetSmartTarget() != "" || previewMeta.GetSmartBlock() != "" {
		t.Fatal("Unwrap/IsL3Protocol must not mutate metadata")
	}

	got := make([]string, 0, 4)
	for i := 0; i < 4; i++ {
		meta := &C.Metadata{Host: "example.com", DstPort: 443, DstIP: netip.MustParseAddr("1.2.3.4")}
		_ = s.Unwrap(meta, false)
		beforeA, beforeB := a.dials.Load(), b.dials.Load()
		conn, err := s.DialContext(context.Background(), meta)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Close()
		afterA, afterB := a.dials.Load(), b.dials.Load()
		switch {
		case afterA > beforeA:
			got = append(got, "A")
		case afterB > beforeB:
			got = append(got, "B")
		default:
			t.Fatal("no proxy dialed")
		}
		// A second decision call on the same metadata must reuse the memoized
		// decision and must not advance RR again.
		again, _ := s.selectProxies(context.Background(), meta, s.GetProxies(false))
		if len(again) != 1 || again[0].Name() != got[len(got)-1] {
			t.Fatalf("decision not remembered: got %v, want %s", again, got[len(got)-1])
		}
	}
	if strings.Join(got, ",") != "A,B,A,B" {
		t.Fatalf("round robin over complete Unwrap+Dial path = %v, want A,B,A,B", got)
	}
}

func TestRuleOverrideTakesEffectOnFirstSelection(t *testing.T) {
	t.Run("group weighted-random overridden by sticky", func(t *testing.T) {
		a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
		b := &testProxy{name: "B", alive: true, proxyType: C.Compatible}
		s, cleanup := newTestSmartWithProxies(t, "SmartOverride1", []C.Proxy{a, b}, "weighted-random", 3)
		defer cleanup()

		var first string
		for i := 0; i < 2; i++ {
			meta := &C.Metadata{Host: "override1.example.com", DstPort: 443, DstIP: netip.MustParseAddr("1.2.3.4")}
			meta.SetSmartDistribution("sticky")
			_ = s.Unwrap(meta, false)
			beforeA, beforeB := a.dials.Load(), b.dials.Load()
			conn, err := s.DialContext(context.Background(), meta)
			if err != nil {
				t.Fatal(err)
			}
			_ = conn.Close()
			var chosen string
			if a.dials.Load() > beforeA {
				chosen = "A"
			} else if b.dials.Load() > beforeB {
				chosen = "B"
			}
			if first == "" {
				first = chosen
			} else if chosen != first {
				t.Fatalf("sticky override did not stick: %s then %s", first, chosen)
			}
		}
	})

	t.Run("group sticky overridden by weighted-round-robin", func(t *testing.T) {
		a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
		b := &testProxy{name: "B", alive: true, proxyType: C.Compatible}
		s, cleanup := newTestSmartWithProxies(t, "SmartOverride2", []C.Proxy{a, b}, "sticky", 3)
		defer cleanup()

		got := make([]string, 0, 2)
		for i := 0; i < 2; i++ {
			meta := &C.Metadata{Host: "override2.example.com", DstPort: 443, DstIP: netip.MustParseAddr("1.2.3.4")}
			meta.SetSmartDistribution("weighted-round-robin")
			_ = s.Unwrap(meta, false)
			beforeA, beforeB := a.dials.Load(), b.dials.Load()
			conn, err := s.DialContext(context.Background(), meta)
			if err != nil {
				t.Fatal(err)
			}
			_ = conn.Close()
			if a.dials.Load() > beforeA {
				got = append(got, "A")
			} else if b.dials.Load() > beforeB {
				got = append(got, "B")
			}
		}
		if strings.Join(got, ",") != "A,B" {
			t.Fatalf("weighted-round-robin override sequence = %v, want A,B", got)
		}
	})
}

func TestSelectedRaceFree(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
	b := &testProxy{name: "B", alive: true, proxyType: C.Compatible}
	s, cleanup := newTestSmartWithProxies(t, "SmartRace", []C.Proxy{a, b}, "sticky", 3)
	defer cleanup()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if id%2 == 0 {
					s.ForceSet("A")
				} else {
					s.ForceSet("B")
				}
				_ = s.Now()
				_, _ = s.MarshalJSON()
			}
		}(i)
	}
	wg.Wait()
}

func TestMarshalJSONReturnsEffectiveValues(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
	s, cleanup := newTestSmartWithProxies(t, "SmartJSON", []C.Proxy{a}, "weighted-random", 4)
	defer cleanup()
	s.ForceSet("A")

	data, err := s.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if out["distribution"] != "weighted-random" {
		t.Fatalf("unexpected distribution: %v", out["distribution"])
	}
	if out["candidateCount"].(float64) != 4 {
		t.Fatalf("unexpected candidateCount: %v", out["candidateCount"])
	}
	if out["now"] != "A" || out["fixed"] != "A" {
		t.Fatalf("unexpected fixed/now: %v %v", out["fixed"], out["now"])
	}
}

func TestCloseBoundedWithSlowStatsJob(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
	s, cleanup := newTestSmartWithProxies(t, "SmartClose", []C.Proxy{a}, "sticky", 3)
	defer cleanup()

	entered := make(chan struct{})
	release := make(chan struct{})
	s.statsJobHook = func() {
		close(entered)
		<-release
	}
	s.statsCloseWait = 150 * time.Millisecond
	s.submitConnectionStats(connectionStatsJob{meta: C.StatsMetadata{}, proxy: a})
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("stats job did not start")
	}

	start := time.Now()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 1200*time.Millisecond {
		t.Fatalf("Close took too long with slow stats job: %v", elapsed)
	}
	close(release)

	// Idempotent and non-blocking after close.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	s.submitConnectionStats(connectionStatsJob{meta: C.StatsMetadata{}, proxy: a})
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("submitting stats after Close must not block")
	}
}

func TestStatsQueueFullDroppedIsObservable(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
	s, cleanup := newTestSmartWithProxies(t, "SmartQueueFull", []C.Proxy{a}, "sticky", 3)
	defer cleanup()

	release := make(chan struct{})
	s.statsJobHook = func() { <-release }
	s.statsCloseWait = 1500 * time.Millisecond

	sub := log.Subscribe()
	var warnSeen atomic.Bool
	done := make(chan struct{})
	go func() {
		for {
			select {
			case ev := <-sub:
				if ev.LogLevel == log.WARNING && strings.Contains(ev.Payload, "Stats queue is full") {
					warnSeen.Store(true)
				}
			case <-done:
				return
			}
		}
	}()
	defer func() {
		close(done)
		log.UnSubscribe(sub)
	}()

	// Occupy all workers with blocking jobs.
	for i := 0; i < 8; i++ {
		s.submitConnectionStats(connectionStatsJob{meta: C.StatsMetadata{}, proxy: a})
	}
	// Give workers a chance to pick up blocking jobs.
	time.Sleep(20 * time.Millisecond)
	for i := 0; i < 4096+200; i++ {
		s.submitConnectionStats(connectionStatsJob{meta: C.StatsMetadata{}, proxy: a})
	}
	if s.statsQueueDropped.Load() == 0 {
		t.Fatal("expected dropped queue counter to increase when queue is full")
	}
	time.Sleep(20 * time.Millisecond)
	if !warnSeen.Load() {
		t.Fatal("expected rate-limited queue full warning log")
	}
	close(release)
	_ = s.Close()
}

func TestQualityProbeCooldownAndDeduplication(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Direct}
	s, cleanup := newTestSmartWithProxies(t, "SmartProbe", []C.Proxy{a}, "sticky", 3)
	defer cleanup()

	var probeCount atomic.Int64
	release := make(chan struct{})
	probeStarted := make(chan struct{}, 1)
	s.statusTestFunc = func(ctx context.Context, proxy C.Proxy, host string) (uint16, bool, error) {
		probeCount.Add(1)
		select {
		case probeStarted <- struct{}{}:
		default:
		}
		<-release
		return 403, false, nil
	}
	s.probeCooldown = 80 * time.Millisecond

	callQuality := func() {
		meta := &C.Metadata{Host: "probe.example.com", DstPort: 443}
		// downloadTotal < 0.03 with upload > 0 enters probe branch without zero-traffic short circuit
		s.checkNodeQuality(nil, meta, a, "*.example.com", "addr", "A", 5, 0.9, 0.9, 200, 0.5, 0.01, "TCP", "", false)
	}
	for i := 0; i < 10; i++ {
		callQuality()
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			callQuality()
		}()
	}
	wg.Wait()
	select {
	case <-probeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the scheduled probe to start within timeout")
	}
	if got := probeCount.Load(); got != 1 {
		t.Fatalf("expected a single probe within cooldown/inflight window, got %d", got)
	}
	close(release)

	// After the cooldown window a new probe is allowed.
	time.Sleep(100 * time.Millisecond)
	probeStarted2 := make(chan struct{}, 1)
	s.statusTestFunc = func(ctx context.Context, proxy C.Proxy, host string) (uint16, bool, error) {
		probeCount.Add(1)
		select {
		case probeStarted2 <- struct{}{}:
		default:
		}
		return 200, true, nil
	}
	callQuality()
	select {
	case <-probeStarted2:
	case <-time.After(2 * time.Second):
		t.Fatal("expected probe after cooldown to start within timeout")
	}
	if got := probeCount.Load(); got != 2 {
		t.Fatalf("expected probe after cooldown, got %d", got)
	}
}

func TestStatusTestKeepsURLAndJudgement(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Direct}
	s, cleanup := newTestSmartWithProxies(t, "SmartStatusURL", []C.Proxy{a}, "sticky", 3)
	defer cleanup()

	status, ok, err := s.StatusTest(a, "example.com")
	if err != nil || ok || status != 403 {
		t.Fatalf("StatusTest result changed: status=%d ok=%v err=%v", status, ok, err)
	}
	u, _ := a.statusURL.Load().(string)
	if !strings.HasPrefix(u, "https://example.com/?z=") {
		t.Fatalf("probe URL policy changed: %q", u)
	}
}

func TestNewSmartDoesNotStartGoroutinesAndCloseIdempotent(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
	hc := provider.NewHealthCheck([]C.Proxy{a}, C.DefaultTestURL, 5000, 0, true, nil)
	pd, err := provider.NewCompatibleProvider("lifecycle-provider", []C.Proxy{a}, hc)
	if err != nil {
		t.Fatal(err)
	}
	fallback := a
	// Ensure global task goroutines (process lifetime) are started once before measuring.
	first, err := NewSmart(GroupCommonOption{Name: "SmartLife", URL: C.DefaultTestURL}, SmartOption{Distribution: "sticky", CandidateCount: 3, CandidateCountSet: true}, fallback, []P.ProxyProvider{pd})
	if err != nil {
		t.Fatal(err)
	}
	first.Start()
	first.Close()

	time.Sleep(50 * time.Millisecond)
	baseline := runtime.NumGoroutine()
	for i := 0; i < 5; i++ {
		s, err := NewSmart(GroupCommonOption{Name: fmt.Sprintf("SmartLife%d", i), URL: C.DefaultTestURL}, SmartOption{Distribution: "sticky", CandidateCount: 3, CandidateCountSet: true}, fallback, []P.ProxyProvider{pd})
		if err != nil {
			t.Fatal(err)
		}
		// Construction/parsing must not leak goroutines.
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > baseline+4 {
		t.Fatalf("goroutine leak after construct/close: baseline=%d after=%d", baseline, after)
	}

	// Start then Close must stop background tasks and be idempotent.
	s, err := NewSmart(GroupCommonOption{Name: "SmartLifeStart", URL: C.DefaultTestURL}, SmartOption{Distribution: "sticky", CandidateCount: 3, CandidateCountSet: true}, fallback, []P.ProxyProvider{pd})
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	s.Start()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNewSmartValidatesCandidateCount(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Compatible}
	hc := provider.NewHealthCheck([]C.Proxy{a}, C.DefaultTestURL, 5000, 0, true, nil)
	pd, _ := provider.NewCompatibleProvider("validate-provider", []C.Proxy{a}, hc)
	for _, bad := range []int{0, -1, 11} {
		if _, err := NewSmart(GroupCommonOption{Name: "SmartBad"}, SmartOption{CandidateCount: bad, CandidateCountSet: true}, a, []P.ProxyProvider{pd}); err == nil {
			t.Fatalf("expected candidate-count %d to be rejected", bad)
		}
	}
	if _, err := NewSmart(GroupCommonOption{Name: "SmartMissing"}, SmartOption{}, a, []P.ProxyProvider{pd}); err != nil {
		t.Fatalf("missing candidate-count should default: %v", err)
	}
}

type fakeTracker struct {
	id   string
	info *statistic.TrackerInfo
}

func (f *fakeTracker) ID() string                            { return f.id }
func (f *fakeTracker) Close() error                          { return nil }
func (f *fakeTracker) Info() *statistic.TrackerInfo          { return f.info }
func (f *fakeTracker) Chains() C.Chain                       { return C.Chain{"SmartHosts"} }
func (f *fakeTracker) ProviderChains() C.Chain               { return nil }
func (f *fakeTracker) AppendToChains(adapter C.ProxyAdapter) {}
func (f *fakeTracker) RemoteDestination() string             { return "" }

func TestHostsPureCopySharesUUIDAndTargetsDomain(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Direct}
	s, cleanup := newTestSmartWithProxies(t, "SmartHosts", []C.Proxy{a}, "sticky", 3)
	defer cleanup()

	meta := &C.Metadata{
		Host:    "hosts.example.com",
		DstIP:   netip.MustParseAddr("10.0.0.1"),
		DstPort: 443,
		NetWork: C.TCP,
		DNSMode: C.DNSHosts,
	}
	dialMeta := meta.Pure()
	if dialMeta.Host != "" {
		t.Fatal("Pure() copy must clear Host for dialing")
	}
	conn, err := s.DialContext(context.Background(), dialMeta)
	if err != nil {
		t.Fatal(err)
	}
	if target := meta.GetSmartTarget(); target != "hosts.example.com" {
		t.Fatalf("expected domain target, got %q", target)
	}

	// Simulate tracker creation writing UUID to the original metadata.
	meta.SetUUID("conn-hosts-1")
	if dialMeta.GetUUID() != "conn-hosts-1" {
		t.Fatal("Pure() copy must share UUID state with original metadata")
	}
	snap := dialMeta.SnapshotForStats()
	if snap.OriginalHost != "hosts.example.com" {
		t.Fatalf("snapshot lost original host: %+v", snap)
	}
	if got := smart.GetEffectiveTarget(snap.OriginalHost, dialMeta.DstIP.String()); got != "hosts.example.com" {
		t.Fatalf("snapshot target must use domain: %q", got)
	}

	// Register a tracker so the close callback can find it and submit stats.
	uploadTotal := commonatomic.NewInt64(128)
	downloadTotal := commonatomic.NewInt64(256)
	info := &statistic.TrackerInfo{
		Metadata:      meta,
		UploadTotal:   uploadTotal,
		DownloadTotal: downloadTotal,
		Start:         time.Now(),
	}
	ft := &fakeTracker{id: "conn-hosts-1", info: info}
	statistic.DefaultManager.Join(ft)
	defer statistic.DefaultManager.Leave(ft)

	_ = conn.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		stats, err := s.store.GetStatsForTarget(s.Name(), s.configName, "hosts.example.com", "A")
		if err == nil && len(stats) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stats job for hosts connection was not persisted (target=hosts.example.com): %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLastStatsSavedOnClose(t *testing.T) {
	a := &testProxy{name: "A", alive: true, proxyType: C.Direct}
	s, cleanup := newTestSmartWithProxies(t, "SmartLastStats", []C.Proxy{a}, "sticky", 3)
	defer cleanup()

	meta := C.StatsMetadata{
		SmartTarget:  "*.last.example.com",
		OriginalHost: "last.example.com",
		Host:         "last.example.com",
		NetWork:      C.TCP,
		DstPort:      443,
	}
	s.statsCloseWait = 2 * time.Second
	s.submitConnectionStats(connectionStatsJob{meta: meta, proxy: a, connectTime: 10, uploadTotal: 64})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	stats, err := s.store.GetStatsForTarget(s.Name(), s.configName, "*.last.example.com", "A")
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) == 0 {
		t.Fatal("stats submitted before Close were lost")
	}
}

func TestLogConnectionStatsNoAllocsAtInfoLevel(t *testing.T) {
	if log.Level() != log.INFO {
		t.Skip("test requires info log level")
	}
	s := &Smart{GroupBase: NewGroupBase(GroupBaseOption{Name: "SmartLog"}), configName: "cfg", testUrl: C.DefaultTestURL}
	rec := &smart.StatsRecord{Weights: map[string]float64{smart.WeightTypeTCP: 0.5}}
	meta := &C.Metadata{Host: "example.com", DstPort: 443}
	allocs := testing.AllocsPerRun(50, func() {
		s.logConnectionStats(nil, rec, meta, 0.5, 1, "addr", "node", 10, 20, 1, 2, 3, 4, 100, "64512", false, 0.1, 0.2)
	})
	if allocs != 0 {
		t.Fatalf("logConnectionStats allocated at info level: %v allocs/op", allocs)
	}
}
