package outboundgroup

import (
	"context"
	"strings"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

type selectionDecision struct {
	result    []C.Proxy
	asnNumber string
}

func metadataPureASN(metadata *C.Metadata) string {
	if metadata == nil {
		return ""
	}
	return pureASNCode(metadata.GetDstIPASN())
}

func (s *Smart) resolveTarget(metadata *C.Metadata) string {
	if metadata == nil {
		return ""
	}
	if target := metadata.GetSmartTarget(); target != "" {
		return target
	}
	host := metadata.OriginalHost()
	if host == "" {
		host = metadata.Host
	}
	return smart.GetEffectiveTarget(host, metadata.DstIP.String())
}

// previewProxy computes a read-only preview of the proxy that would be used
// for the metadata. It never writes metadata, never advances round-robin state,
// never consumes randomness and never triggers DNS/network calls.
func (s *Smart) previewProxy(metadata *C.Metadata, proxies []C.Proxy) C.Proxy {
	if len(proxies) == 0 {
		return nil
	}
	if metadata == nil {
		return proxies[0]
	}

	if selected := s.getSelected(); selected != "" {
		for _, p := range proxies {
			if p.Name() == selected {
				return p
			}
		}
	}

	target := s.resolveTarget(metadata)
	asnNumber := metadataPureASN(metadata)
	mode, candidateCount := s.effectiveDistribution(metadata)
	minCount := maxSelected
	if mode != "sticky" && candidateCount > 0 {
		minCount = candidateCount
	}
	isUDP := metadata.NetWork == C.UDP

	var resultNames []string
	var resultWeights []float64
	if s.store != nil && target != "" {
		if mode == "sticky" {
			resultNames = s.store.GetUnwrapResult(s.Name(), s.configName, target, asnNumber)
		}
		if len(resultNames) == 0 {
			if names, weights := s.store.GetPrefetchResult(s.Name(), s.configName, target, asnNumber, isUDP); len(names) > 0 {
				resultNames, resultWeights = names, weights
			}
		}
		if len(resultNames) == 0 {
			if names, weights, err := s.store.GetBestProxyForTarget(s.Name(), s.configName, target, asnNumber, isUDP); err == nil && len(names) > 0 {
				resultNames, resultWeights = names, weights
			}
		}
	}

	result := s.filterProxiesInternal(metadata, target, resultNames, resultWeights, proxies, minCount, isUDP, false)
	if len(result) == 0 {
		return proxies[0]
	}
	return result[0]
}

func (s *Smart) computeSelection(ctx context.Context, metadata *C.Metadata, proxies []C.Proxy) ([]C.Proxy, string) {
	asnNumber := s.getASNCode(ctx, metadata)
	target := s.resolveTarget(metadata)
	if target != "" {
		metadata.SetSmartTarget(target)
	}

	if selected := s.getSelected(); selected != "" {
		for _, p := range proxies {
			if p.Name() == selected {
				return []C.Proxy{p}, asnNumber
			}
		}
	}

	mode, candidateCount := s.effectiveDistribution(metadata)
	if candidateCount > maxSelected {
		candidateCount = maxSelected
	}
	if candidateCount < 1 {
		candidateCount = 1
	}

	isUDP := metadata.NetWork == C.UDP

	var resultNames []string
	var resultWeights []float64
	if s.store != nil && target != "" {
		if mode == "sticky" {
			resultNames = s.store.GetUnwrapResult(s.Name(), s.configName, target, asnNumber)
		}
		if len(resultNames) == 0 {
			if names, weights := s.store.GetPrefetchResult(s.Name(), s.configName, target, asnNumber, isUDP); len(names) > 0 {
				resultNames, resultWeights = names, weights
			}
		}
		if len(resultNames) == 0 {
			if names, weights, err := s.store.GetBestProxyForTarget(s.Name(), s.configName, target, asnNumber, isUDP); err == nil && len(names) > 0 {
				resultNames, resultWeights = names, weights
			}
		}
	}

	minCount := maxSelected
	if mode != "sticky" && candidateCount > 0 {
		minCount = candidateCount
	}
	result := s.filterProxiesInternal(metadata, target, resultNames, resultWeights, proxies, minCount, isUDP, true)

	if mode != "sticky" && len(result) > 0 {
		var selected C.Proxy
		if mode == "weighted-round-robin" {
			selected = s.weightedRoundRobin(metadata, result, resultNames, resultWeights)
		} else {
			selected = s.weightedRandom(result, resultNames, resultWeights)
		}
		if selected != nil {
			result = []C.Proxy{selected}
		}
	}

	return result, asnNumber
}

// selectProxies is the single decision entry point used by DialContext and
// ListenPacketContext. The decision is remembered on the connection metadata
// so retries and repeated dials of the same connection never advance
// round-robin or consume randomness again.
func (s *Smart) selectProxies(ctx context.Context, metadata *C.Metadata, proxies []C.Proxy) ([]C.Proxy, string) {
	if len(proxies) == 0 {
		return proxies, ""
	}
	if metadata == nil {
		return proxies, ""
	}

	network := metadata.NetWork.String()
	decisionKey := s.Name() + "|" + network
	decisionAny := metadata.DoDecision(decisionKey, func() any {
		result, asnNumber := s.computeSelection(ctx, metadata, proxies)
		return &selectionDecision{result: result, asnNumber: asnNumber}
	})
	decision, ok := decisionAny.(*selectionDecision)
	if !ok || decision == nil {
		result, asnNumber := s.computeSelection(ctx, metadata, proxies)
		return result, asnNumber
	}
	return decision.result, decision.asnNumber
}

// effectiveDistributionForTest exposes the effective distribution for tests.
func (s *Smart) effectiveDistributionForTest(metadata *C.Metadata) (string, int) {
	return s.effectiveDistribution(metadata)
}

func normalizeDistributionForTest(raw string) (string, error) {
	return smart.NormalizeSmartDistribution(strings.TrimSpace(raw))
}
