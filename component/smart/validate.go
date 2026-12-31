package smart

import (
	"fmt"
	"strings"
	"sync"
)

const (
	SmartCandidateMin        = 1
	SmartCandidateMax        = 10
	SmartCandidateDefault    = 3
	SmartDistributionDefault = "sticky"
)

var (
	globalDefaultsMu            sync.RWMutex
	globalDefaultDistribution   = SmartDistributionDefault
	globalDefaultCandidateCount = SmartCandidateDefault
)

// GetGlobalDefaults returns the current runtime Smart defaults used when a
// configuration omits the global Smart fields.
func GetGlobalDefaults() (string, int) {
	globalDefaultsMu.RLock()
	defer globalDefaultsMu.RUnlock()
	return globalDefaultDistribution, globalDefaultCandidateCount
}

// SetGlobalDefaults updates the runtime Smart defaults (e.g. PATCH /configs).
func SetGlobalDefaults(distribution string, candidateCount int) {
	globalDefaultsMu.Lock()
	globalDefaultDistribution = distribution
	globalDefaultCandidateCount = candidateCount
	globalDefaultsMu.Unlock()
}

// NormalizeSmartDistribution validates and normalizes a smart-distribution
// value. An empty value falls back to the default "sticky".
func NormalizeSmartDistribution(raw string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(raw))
	if mode == "" {
		return SmartDistributionDefault, nil
	}
	switch mode {
	case "sticky", "weighted-random", "weighted-round-robin":
		return mode, nil
	default:
		return "", fmt.Errorf("invalid smart-distribution %q, must be sticky, weighted-random or weighted-round-robin", raw)
	}
}

// ValidateSmartCandidateCount enforces the strict 1-10 range for
// smart-candidate-count.
func ValidateSmartCandidateCount(count int) (int, error) {
	if count < SmartCandidateMin || count > SmartCandidateMax {
		return 0, fmt.Errorf("invalid smart-candidate-count %d, must be an integer between %d and %d", count, SmartCandidateMin, SmartCandidateMax)
	}
	return count, nil
}
