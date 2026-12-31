package outboundgroup

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

func newTestSmartForQuality(t *testing.T, group string) *Smart {
	t.Helper()
	d, err := bbolt.Open(filepath.Join(t.TempDir(), "smart.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })

	store := smart.NewStore(d)
	return &Smart{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           group,
			Type:           C.Smart,
			MaxFailedTimes: 5,
		}),
		store:     store,
		rrCurrent: make(map[string]*rrState),
		testUrl:   C.DefaultTestURL,
	}
}

type stubNameProxy struct {
	C.Proxy
	name string
}

func (p *stubNameProxy) Name() string { return p.name }

func TestCheckNodeQualitySampleGuard(t *testing.T) {
	s := newTestSmartForQuality(t, "SmartQualitySample")
	meta := &C.Metadata{}

	// A single sample has weight 0 by design and must not degrade or block the node.
	adj, degraded, checked, code := s.checkNodeQuality(nil, meta, nil, "*.sample.example.com", "", "node1", 1, 0, 0, 0, 0, 0, "TCP", "", false)
	if adj != 0 || degraded || checked || code != 0 {
		t.Fatalf("insufficient samples: adj=%v degraded=%v checked=%v code=%d", adj, degraded, checked, code)
	}

	// With enough samples a low weight is still treated as degraded.
	_, degraded, checked, code = s.checkNodeQuality(nil, meta, nil, "*.sample.example.com", "", "node2", 2, 0, 0, 0, 0, 0, "TCP", "", false)
	if !degraded || !checked || code != 5 {
		t.Fatalf("low weight: degraded=%v checked=%v code=%d", degraded, checked, code)
	}

	// Dial failures must be counted before the sample-count guard.
	_, degraded, checked, code = s.checkNodeQuality(errors.New("dial failed"), meta, nil, "*.sample.example.com", "", "node3", 1, 0, 0, 0, 0, 0, "TCP", "", false)
	if degraded || !checked || code != 3 {
		t.Fatalf("dial failure: degraded=%v checked=%v code=%d", degraded, checked, code)
	}
}

func TestCheckNodeQualityConsumesDegradedConn(t *testing.T) {
	s := newTestSmartForQuality(t, "SmartQualityDegraded")
	s.degradedConns.Store("conn-1", true)
	meta := &C.Metadata{UUID: "conn-1"}

	adj, degraded, checked, code := s.checkNodeQuality(nil, meta, nil, "*.degraded.example.com", "", "node1", 5, 0.9, 0.8, 0, 0, 0, "TCP", "", false)
	if adj != 0.8 || degraded || checked || code != 0 {
		t.Fatalf("degraded connection: adj=%v degraded=%v checked=%v code=%d", adj, degraded, checked, code)
	}
	if _, ok := s.degradedConns.Load("conn-1"); ok {
		t.Fatal("degraded connection marker should be consumed")
	}
}

func TestWeightedRoundRobinStableAcrossReordering(t *testing.T) {
	s := &Smart{
		GroupBase: NewGroupBase(GroupBaseOption{Name: "SmartRR", Type: C.Smart}),
		rrCurrent: make(map[string]*rrState),
	}
	a := &stubNameProxy{name: "A"}
	b := &stubNameProxy{name: "B"}
	names := []string{"A", "B"}
	weights := []float64{3, 1}
	meta := &C.Metadata{SmartTarget: "t"}
	orderAB := []C.Proxy{a, b}
	orderBA := []C.Proxy{b, a}

	got := make([]string, 0, 4)
	for i := 0; i < 4; i++ {
		order := orderAB
		if i == 3 {
			order = orderBA
		}
		got = append(got, s.weightedRoundRobin(meta, order, names, weights).Name())
	}
	want := []string{"A", "A", "B", "A"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("round robin sequence = %v, want %v", got, want)
	}
}

func TestFormatTimeUnit(t *testing.T) {
	tests := []struct {
		val  float64
		want string
	}{
		{250, "250.00 ms"},
		{1500, "1.50 s"},
		{90000, "1.50 min"},
		{3600000, "1.00 h"},
		{7200000, "2.00 h"},
	}
	for _, tt := range tests {
		if got := formatTimeUnit(tt.val); got != tt.want {
			t.Fatalf("formatTimeUnit(%v) = %q, want %q", tt.val, got, tt.want)
		}
	}
}

func TestShouldUnblockNode(t *testing.T) {
	now := time.Now().Unix()

	tests := []struct {
		name         string
		blockedUntil int64
		want         bool
	}{
		{name: "not blocked", blockedUntil: 0, want: false},
		{name: "block period still active", blockedUntil: now + 60, want: false},
		{name: "block period expired", blockedUntil: now - 1, want: true},
		{name: "block period exactly expired", blockedUntil: now, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := smart.NodeState{BlockedUntil: tt.blockedUntil}
			if got := shouldUnblockNode(state, now); got != tt.want {
				t.Fatalf("shouldUnblockNode() = %v, want %v", got, tt.want)
			}
		})
	}
}
