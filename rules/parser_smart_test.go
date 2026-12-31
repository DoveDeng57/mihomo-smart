package rules

import (
	"slices"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	RC "github.com/metacubex/mihomo/rules/common"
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

func TestParseRulePayloadSmartParams(t *testing.T) {
	tests := []struct {
		raw     string
		tp      string
		payload string
		target  string
		params  []string
	}{
		{
			raw:    "MATCH,SmartProxy,smart-distribution=weighted-random",
			tp:     "MATCH",
			target: "SmartProxy",
			params: []string{"smart-distribution=weighted-random"},
		},
		{
			raw:    "MATCH,SmartProxy",
			tp:     "MATCH",
			target: "SmartProxy",
		},
		{
			raw:     "DOMAIN-REGEX,^foo.*,SmartProxy,smart-distribution=sticky",
			tp:      "DOMAIN-REGEX",
			payload: "^foo.*",
			target:  "SmartProxy",
			params:  []string{"smart-distribution=sticky"},
		},
		{
			raw:     "DOMAIN-REGEX,^foo,bar$,SmartProxy",
			tp:      "DOMAIN-REGEX",
			payload: "^foo,bar$",
			target:  "SmartProxy",
		},
		{
			raw:     "AND,((DOMAIN,example.com),(NETWORK,TCP)),SmartProxy,smart-distribution=weighted-random,smart-candidate-count=4",
			tp:      "AND",
			payload: "((DOMAIN,example.com),(NETWORK,TCP))",
			target:  "SmartProxy",
			params:  []string{"smart-distribution=weighted-random", "smart-candidate-count=4"},
		},
		{
			raw:     "AND,((DOMAIN,example.com),(NETWORK,TCP)),SmartProxy",
			tp:      "AND",
			payload: "((DOMAIN,example.com),(NETWORK,TCP))",
			target:  "SmartProxy",
		},
		{
			raw:     "DOMAIN-SUFFIX,example.com,SmartProxy,smart-distribution=weighted-round-robin,no-resolve",
			tp:      "DOMAIN-SUFFIX",
			payload: "example.com",
			target:  "SmartProxy",
			params:  []string{"smart-distribution=weighted-round-robin", "no-resolve"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			tp, payload, target, params := RC.ParseRulePayload(tt.raw, true)
			if tp != tt.tp || payload != tt.payload || target != tt.target || !slices.Equal(params, tt.params) {
				t.Fatalf("ParseRulePayload(%q) = (%q, %q, %q, %v), want (%q, %q, %q, %v)",
					tt.raw, tp, payload, target, params, tt.tp, tt.payload, tt.target, tt.params)
			}
		})
	}
}

func TestParseRuleSmartParamsOnMatchAndLogicRules(t *testing.T) {
	tests := []struct {
		name    string
		tp      string
		payload string
		params  []string
	}{
		{
			name:   "match",
			tp:     "MATCH",
			params: []string{"smart-distribution=weighted-random", "smart-candidate-count=2"},
		},
		{
			name:    "and",
			tp:      "AND",
			payload: "((DOMAIN,example.com),(NETWORK,TCP))",
			params:  []string{"smart-distribution=weighted-round-robin"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rule, err := ParseRule(tt.tp, tt.payload, "SmartProxy", tt.params, nil)
			if err != nil {
				t.Fatalf("ParseRule returned error: %v", err)
			}
			sr, ok := rule.(C.SmartDistributionRule)
			if !ok {
				t.Fatal("rule does not expose Smart distribution settings")
			}
			if sr.GetSmartDistribution() == "" {
				t.Fatal("smart distribution param was not applied")
			}
		})
	}
}
