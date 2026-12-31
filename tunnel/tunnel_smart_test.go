package tunnel

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
	R "github.com/metacubex/mihomo/rules"
	RW "github.com/metacubex/mihomo/rules/wrapper"
)

type tunnelStubProxy struct {
	C.Proxy
	name      string
	proxyType C.AdapterType
	unwraps   *int
}

func (p *tunnelStubProxy) Name() string            { return p.name }
func (p *tunnelStubProxy) Type() C.AdapterType     { return p.proxyType }
func (p *tunnelStubProxy) Adapter() C.ProxyAdapter { return p }
func (p *tunnelStubProxy) SupportUDP() bool        { return true }
func (p *tunnelStubProxy) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	if p.unwraps != nil {
		*p.unwraps++
	}
	return nil
}

func TestMatchWritesSmartRuleOverrideFields(t *testing.T) {
	oldRules, oldProxies := rules, proxies
	defer func() {
		rules, proxies = oldRules, oldProxies
	}()

	unwraps := 0
	smartProxy := &tunnelStubProxy{name: "SmartProxy", proxyType: C.Smart, unwraps: &unwraps}
	directProxy := &tunnelStubProxy{name: "DIRECT", proxyType: C.Direct}
	proxies = map[string]C.Proxy{"SmartProxy": smartProxy, "DIRECT": directProxy}

	rule, err := R.ParseRule("DOMAIN-SUFFIX", "example.com", "SmartProxy",
		[]string{"smart-distribution=weighted-round-robin", "smart-candidate-count=4"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rules = []C.Rule{rule}

	meta := &C.Metadata{Host: "api.example.com"}
	adapter, matchedRule, err := match(meta, C.RuleMatchHelper{})
	if err != nil {
		t.Fatal(err)
	}
	if adapter != smartProxy || matchedRule != rule {
		t.Fatal("unexpected match result")
	}
	if meta.GetSmartTarget() != "DomainSuffix [example.com]" {
		t.Fatalf("smart target not set: %q", meta.GetSmartTarget())
	}
	if meta.GetSmartDistribution() != "weighted-round-robin" || meta.GetSmartCandidateCount() != 4 {
		t.Fatalf("rule override not applied: %q %d", meta.GetSmartDistribution(), meta.GetSmartCandidateCount())
	}
	if meta.GetSmartBlock() != "normal" {
		t.Fatalf("smart block state not initialized: %q", meta.GetSmartBlock())
	}
	if unwraps == 0 {
		t.Fatal("chain walk did not call Unwrap")
	}
}

func TestMatchReadsSmartRuleOverrideThroughRuleWrapper(t *testing.T) {
	oldRules, oldProxies := rules, proxies
	defer func() {
		rules, proxies = oldRules, oldProxies
	}()

	smartProxy := &tunnelStubProxy{name: "SmartProxy", proxyType: C.Smart}
	directProxy := &tunnelStubProxy{name: "DIRECT", proxyType: C.Direct}
	proxies = map[string]C.Proxy{"SmartProxy": smartProxy, "DIRECT": directProxy}

	rule, err := R.ParseRule("DOMAIN-SUFFIX", "example.com", "SmartProxy",
		[]string{"smart-distribution=weighted-round-robin", "smart-candidate-count=4"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := RW.NewRuleWrapper(rule)
	smartRule, ok := wrapped.(C.SmartDistributionRule)
	if !ok {
		t.Fatal("wrapped rule does not expose Smart distribution settings")
	}
	rules = []C.Rule{wrapped}

	meta := &C.Metadata{Host: "api.example.com"}
	adapter, matchedRule, err := match(meta, C.RuleMatchHelper{})
	if err != nil {
		t.Fatal(err)
	}
	if adapter != smartProxy || matchedRule != wrapped {
		t.Fatal("unexpected match result")
	}
	if meta.GetSmartDistribution() != "weighted-round-robin" || meta.GetSmartCandidateCount() != 4 {
		t.Fatalf("wrapped rule override not applied: %q %d", meta.GetSmartDistribution(), meta.GetSmartCandidateCount())
	}

	smartRule.SetSmartDistribution("sticky")
	smartRule.SetSmartCandidateCount(2)
	if smartRule.GetSmartDistribution() != "sticky" || smartRule.GetSmartCandidateCount() != 2 {
		t.Fatalf("wrapped rule setter not forwarded: %q %d", smartRule.GetSmartDistribution(), smartRule.GetSmartCandidateCount())
	}
}

func TestMatchClearsSmartFieldsWhenChainHasNoSmart(t *testing.T) {
	oldRules, oldProxies := rules, proxies
	defer func() {
		rules, proxies = oldRules, oldProxies
	}()

	directProxy := &tunnelStubProxy{name: "DIRECT", proxyType: C.Direct}
	proxies = map[string]C.Proxy{"DIRECT": directProxy}
	rule, err := R.ParseRule("DOMAIN-SUFFIX", "example.com", "DIRECT", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rules = []C.Rule{rule}

	meta := &C.Metadata{Host: "api.example.com"}
	meta.SetSmartTarget("stale")
	meta.SetSmartDistribution("sticky")
	meta.SetSmartCandidateCount(2)

	if _, _, err := match(meta, C.RuleMatchHelper{}); err != nil {
		t.Fatal(err)
	}
	if meta.GetSmartTarget() != "" || meta.GetSmartDistribution() != "" || meta.GetSmartCandidateCount() != 0 {
		t.Fatalf("smart fields not cleared for non-smart chain: %q %q %d",
			meta.GetSmartTarget(), meta.GetSmartDistribution(), meta.GetSmartCandidateCount())
	}
}
