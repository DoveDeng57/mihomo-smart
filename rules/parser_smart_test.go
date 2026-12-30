package rules

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestParseRuleSmartDistributionParams(t *testing.T) {
	rule, err := ParseRule(
		"DOMAIN-SUFFIX",
		"example.com",
		"SmartProxy",
		[]string{"smart-distribution=weighted-random", "smart-candidate-count=4"},
		nil,
	)
	if err != nil {
		t.Fatalf("ParseRule returned error: %v", err)
	}

	smartRule, ok := rule.(C.SmartDistributionRule)
	if !ok {
		t.Fatal("parsed rule does not expose Smart distribution settings")
	}
	if smartRule.GetSmartDistribution() != "weighted-random" {
		t.Fatalf("unexpected distribution: %s", smartRule.GetSmartDistribution())
	}
	if smartRule.GetSmartCandidateCount() != 4 {
		t.Fatalf("unexpected candidate count: %d", smartRule.GetSmartCandidateCount())
	}
}

func TestParseRuleRejectsInvalidDistribution(t *testing.T) {
	_, err := ParseRule(
		"DOMAIN-SUFFIX",
		"example.com",
		"SmartProxy",
		[]string{"smart-distribution=unknown"},
		nil,
	)
	if err == nil {
		t.Fatal("expected invalid smart-distribution to return an error")
	}
}
