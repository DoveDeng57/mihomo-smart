package config

import (
	"encoding/json"
	"testing"

	"github.com/metacubex/mihomo/adapter/outboundgroup"
	SM "github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

func TestParseGeneralSmartValidation(t *testing.T) {
	base := func() *RawConfig {
		return &RawConfig{SmartDistribution: "sticky", SmartCandidateCount: intPtr(3)}
	}
	validCounts := []int{1, 3, 10}
	for _, v := range validCounts {
		cfg := base()
		cfg.SmartCandidateCount = intPtr(v)
		g, err := parseGeneral(cfg)
		if err != nil {
			t.Fatalf("count %d should be valid: %v", v, err)
		}
		if g.SmartCandidateCount != v {
			t.Fatalf("count %d not applied: %d", v, g.SmartCandidateCount)
		}
	}
	for _, v := range []int{0, -1, 11, 100} {
		cfg := base()
		cfg.SmartCandidateCount = intPtr(v)
		if _, err := parseGeneral(cfg); err == nil {
			t.Fatalf("count %d must be rejected", v)
		}
	}
	// Missing candidate count keeps default 3.
	cfg := &RawConfig{}
	g, err := parseGeneral(cfg)
	if err != nil || g.SmartCandidateCount != 3 || g.SmartDistribution != "sticky" {
		t.Fatalf("defaults wrong: %+v %v", g, err)
	}
	for _, mode := range []string{"", "sticky", "weighted-random", "weighted-round-robin"} {
		cfg := &RawConfig{SmartDistribution: mode, SmartCandidateCount: intPtr(3)}
		g, err := parseGeneral(cfg)
		if err != nil {
			t.Fatalf("distribution %q should be valid: %v", mode, err)
		}
		if g.SmartDistribution != "sticky" && mode == "" {
			t.Fatalf("empty distribution should default to sticky, got %q", g.SmartDistribution)
		}
	}
	cfg = &RawConfig{SmartDistribution: "invalid", SmartCandidateCount: intPtr(3)}
	if _, err := parseGeneral(cfg); err == nil {
		t.Fatal("invalid smart-distribution must fail")
	}
}

func parseSmartGroupForTest(t *testing.T, globalDist string, globalCount int, extra map[string]any) (*outboundgroup.Smart, error) {
	t.Helper()
	group := map[string]any{
		"name":    "SmartTestGroup",
		"type":    "smart",
		"proxies": []string{"DIRECT"},
	}
	for k, v := range extra {
		group[k] = v
	}
	cfg := &RawConfig{
		SmartDistribution:   globalDist,
		SmartCandidateCount: intPtr(globalCount),
		ProxyGroup:          []map[string]any{group},
	}
	proxies, _, err := parseProxies(cfg)
	if err != nil {
		return nil, err
	}
	p := proxies["SmartTestGroup"]
	if p == nil {
		return nil, err
	}
	s, ok := p.Adapter().(*outboundgroup.Smart)
	if !ok {
		t.Fatalf("unexpected adapter type %T", p.Adapter())
	}
	return s, nil
}

func smartJSON(t *testing.T, s *outboundgroup.Smart) map[string]any {
	t.Helper()
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]any{}
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestParseSmartGroupInheritanceAndStrictValidation(t *testing.T) {
	// Missing group fields inherit global values.
	s, err := parseSmartGroupForTest(t, "weighted-random", 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	out := smartJSON(t, s)
	if out["distribution"] != "weighted-random" || out["candidateCount"].(float64) != 5 {
		t.Fatalf("inheritance failed: %v", out)
	}

	// Explicit valid group fields override global.
	s, err = parseSmartGroupForTest(t, "weighted-random", 5, map[string]any{
		"distribution":    "sticky",
		"candidate-count": 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	out = smartJSON(t, s)
	if out["distribution"] != "sticky" || out["candidateCount"].(float64) != 2 {
		t.Fatalf("group override failed: %v", out)
	}

	// Explicit invalid candidate counts must error (not fall back or clamp).
	for _, bad := range []any{0, -1, 11, "abc", 2.5} {
		if _, err := parseSmartGroupForTest(t, "sticky", 3, map[string]any{"candidate-count": bad}); err == nil {
			t.Fatalf("candidate-count %v must be rejected", bad)
		}
	}
	if _, err := parseSmartGroupForTest(t, "sticky", 3, map[string]any{"distribution": "bogus"}); err == nil {
		t.Fatal("invalid group distribution must be rejected")
	}
	// Globals invalid also rejected through parseGeneral path; check parseProxies doesn't silently use them.
	if _, err := parseSmartGroupForTest(t, "sticky", 0, nil); err == nil {
		t.Fatal("invalid global candidate count should not be injected successfully")
	}
}

var _ = C.Smart

func parseSmartConfigForTest(t *testing.T, buf []byte, globalDist string, globalCount int) *outboundgroup.Smart {
	t.Helper()
	raw, err := UnmarshalRawConfig(buf)
	if err != nil {
		t.Fatalf("unmarshal config failed: %v", err)
	}
	general, err := parseGeneral(raw)
	if err != nil {
		t.Fatalf("parse general failed: %v", err)
	}
	if general.SmartDistribution != globalDist || general.SmartCandidateCount != globalCount {
		t.Fatalf("effective general smart values = (%s,%d), want (%s,%d)",
			general.SmartDistribution, general.SmartCandidateCount, globalDist, globalCount)
	}
	raw.SmartDistribution = general.SmartDistribution
	raw.SmartCandidateCount = intPtr(general.SmartCandidateCount)
	proxies, _, err := parseProxies(raw)
	if err != nil {
		t.Fatalf("parse proxies failed: %v", err)
	}
	smartGroup, ok := proxies["SmartTestGroup"].Adapter().(*outboundgroup.Smart)
	if !ok {
		t.Fatal("missing SmartTestGroup")
	}
	return smartGroup
}

func TestSmartGlobalDefaultsRuntimeInheritance(t *testing.T) {
	oldDist, oldCount := SM.GetGlobalDefaults()
	defer SM.SetGlobalDefaults(oldDist, oldCount)

	SM.SetGlobalDefaults("weighted-random", 5)
	minimal := []byte(`
proxies:
  - name: node-a
    type: direct
proxy-groups:
  - name: SmartTestGroup
    type: smart
    proxies: [node-a]
`)
	smartGroup := parseSmartConfigForTest(t, minimal, "weighted-random", 5)
	out := smartJSON(t, smartGroup)
	if out["distribution"] != "weighted-random" || out["candidateCount"].(float64) != 5 {
		t.Fatalf("runtime defaults not inherited: %v", out)
	}

	// Explicit config-file global fields must override runtime defaults.
	SM.SetGlobalDefaults("weighted-random", 5)
	explicit := []byte(`
smart-distribution: sticky
smart-candidate-count: 2
proxies:
  - name: node-a
    type: direct
proxy-groups:
  - name: SmartTestGroup
    type: smart
    proxies: [node-a]
`)
	smartGroup = parseSmartConfigForTest(t, explicit, "sticky", 2)
	out = smartJSON(t, smartGroup)
	if out["distribution"] != "sticky" || out["candidateCount"].(float64) != 2 {
		t.Fatalf("explicit config values should override runtime defaults: %v", out)
	}
}

func TestUnmarshalRawConfigRejectsNonIntegerCandidateCount(t *testing.T) {
	if _, err := UnmarshalRawConfig([]byte("smart-candidate-count: 2.5\n")); err == nil {
		t.Fatal("non-integer smart-candidate-count must fail to decode")
	}
	if _, err := UnmarshalRawConfig([]byte("smart-candidate-count: abc\n")); err == nil {
		t.Fatal("non-numeric smart-candidate-count must fail to decode")
	}
}
