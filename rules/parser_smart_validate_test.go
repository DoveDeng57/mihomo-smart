package rules

import "testing"

func TestParseRuleSmartCandidateCountStrictRange(t *testing.T) {
	for _, valid := range []string{"1", "3", "10"} {
		rule, err := ParseRule("DOMAIN-SUFFIX", "example.com", "SmartProxy", []string{"smart-candidate-count=" + valid}, nil)
		if err != nil {
			t.Fatalf("candidate count %s should be valid: %v", valid, err)
		}
		if sr, ok := rule.(interface{ GetSmartCandidateCount() int }); !ok {
			t.Fatal("rule missing SmartDistributionRule interface")
		} else if got := sr.GetSmartCandidateCount(); got == 0 {
			t.Fatal("candidate count was not applied")
		}
	}
	for _, invalid := range []string{"0", "-1", "11", "100", "abc", "1.5"} {
		if _, err := ParseRule("DOMAIN-SUFFIX", "example.com", "SmartProxy", []string{"smart-candidate-count=" + invalid}, nil); err == nil {
			t.Fatalf("candidate count %q must be rejected", invalid)
		}
	}
}
