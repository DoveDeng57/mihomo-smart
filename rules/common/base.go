package common

import (
	"errors"
	"strings"

	C "github.com/metacubex/mihomo/constant"

	"golang.org/x/exp/slices"
)

var (
	errPayload = errors.New("payloadRule error")
)

// params
var (
	NoResolve = "no-resolve"
	Src       = "src"
)

type Base struct {
	smartDistribution   string
	smartCandidateCount int
}

func (b *Base) ProviderNames() []string { return nil }

func (b *Base) GetSmartDistribution() string             { return b.smartDistribution }
func (b *Base) GetSmartCandidateCount() int              { return b.smartCandidateCount }
func (b *Base) SetSmartDistribution(distribution string) { b.smartDistribution = distribution }
func (b *Base) SetSmartCandidateCount(count int)         { b.smartCandidateCount = count }

func ParseParams(params []string) (isSrc bool, noResolve bool) {
	isSrc = slices.Contains(params, Src)
	if isSrc {
		noResolve = true
	} else {
		noResolve = slices.Contains(params, NoResolve)
	}
	return
}

func trimArr(arr []string) (r []string) {
	for _, e := range arr {
		r = append(r, strings.Trim(e, " "))
	}
	return
}

func isSmartRuleParam(s string) bool {
	key, _, found := strings.Cut(s, "=")
	if !found {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "smart-distribution", "smart-candidate-count":
		return true
	}
	return false
}

// ParseRulePayload parse rule format like:
// `tp,payload,target(,params...)` or `tp,payload(,params...)`
// needTarget control the format contains `target` in string
func ParseRulePayload(ruleRaw string, needTarget bool) (tp, payload, target string, params []string) {
	item := trimArr(strings.Split(ruleRaw, ","))
	tp = strings.ToUpper(item[0])
	if len(item) > 1 {
		switch tp {
		case "MATCH":
			// MATCH doesn't contain payload; optional params follow the target
			target = item[1]
			if len(item) > 2 {
				params = item[2:]
			}
		case "NOT", "OR", "AND", "SUB-RULE", "DOMAIN-REGEX", "PROCESS-NAME-REGEX", "PROCESS-PATH-REGEX":
			// some type of rules that has comma in payload; only trailing smart
			// params can be separated from the target
			if needTarget {
				end := len(item)
				for end > 2 && isSmartRuleParam(item[end-1]) {
					end--
				}
				target = item[end-1]
				if end < len(item) {
					params = item[end:]
				}
				payload = strings.Join(item[1:end-1], ",")
			} else {
				payload = strings.Join(item[1:], ",")
			}
		default:
			payload = item[1]
			if len(item) > 2 {
				if needTarget {
					target = item[2]
					if len(item) > 3 {
						params = item[3:]
					}
				} else {
					params = item[2:]
				}
			}
		}
	}

	return
}

type ParseRuleFunc func(tp, payload, target string, params []string, subRules map[string][]C.Rule) (C.Rule, error)
