package statistic

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

type managerTestTracker struct {
	id   string
	info *TrackerInfo
}

func (t *managerTestTracker) ID() string                            { return t.id }
func (t *managerTestTracker) Close() error                          { return nil }
func (t *managerTestTracker) Info() *TrackerInfo                    { return t.info }
func (t *managerTestTracker) Chains() C.Chain                       { return nil }
func (t *managerTestTracker) ProviderChains() C.Chain               { return nil }
func (t *managerTestTracker) AppendToChains(adapter C.ProxyAdapter) {}
func (t *managerTestTracker) RemoteDestination() string             { return "" }

func newManagerTestTracker(id, target, asn string) *managerTestTracker {
	meta := &C.Metadata{}
	meta.SetSmartTarget(target)
	if asn != "" {
		meta.SetDstIPASN(asn)
	}
	return &managerTestTracker{
		id:   id,
		info: &TrackerInfo{Metadata: meta},
	}
}

func TestNormalizeASNCode(t *testing.T) {
	cases := map[string]string{
		"":                 "",
		"unknown":          "",
		"UNKNOWN":          "",
		"13335":            "13335",
		"13335 Cloudflare": "13335",
		" 64512  Example ": "64512",
	}
	for in, want := range cases {
		if got := NormalizeASNCode(in); got != want {
			t.Fatalf("NormalizeASNCode(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSmartASNIndexCrossTargetAndDelayedResolution(t *testing.T) {
	m := &Manager{}
	c1 := newManagerTestTracker("conn-1", "target-a", "13335 Cloudflare")
	c2 := newManagerTestTracker("conn-2", "target-b", "")
	c3 := newManagerTestTracker("conn-3", "target-a", "")

	m.Join(c1)
	m.Join(c2)
	m.Join(c3)

	// Pure ASN and full ASN both match the cross-target connection.
	if ids := m.GetSmartTargetIDs("other-target", "13335"); !ids["conn-1"] {
		t.Fatalf("pure ASN lookup missed indexed connection: %v", ids)
	}
	if ids := m.GetSmartTargetIDs("other-target", "13335 Cloudflare"); !ids["conn-1"] {
		t.Fatalf("full ASN lookup missed indexed connection: %v", ids)
	}
	// Target dimension unchanged.
	if ids := m.GetSmartTargetIDs("target-a", ""); !ids["conn-1"] || !ids["conn-3"] || ids["conn-2"] {
		t.Fatalf("target lookup mismatch: %v", ids)
	}

	// Delayed ASN resolution after Join is indexed via IndexSmartASN.
	m.IndexSmartASN("conn-2", "13335 Cloudflare")
	if ids := m.GetSmartTargetIDs("unrelated", "13335"); !ids["conn-2"] || !ids["conn-1"] {
		t.Fatalf("delayed ASN index missing: %v", ids)
	}
	// Idempotent.
	m.IndexSmartASN("conn-2", "13335")

	m.Leave(c1)
	if ids := m.GetSmartTargetIDs("other-target", "13335"); ids["conn-1"] {
		t.Fatalf("Leave did not remove ASN index entry: %v", ids)
	}
	if ids := m.GetSmartTargetIDs("target-a", ""); ids["conn-1"] {
		t.Fatalf("Leave did not remove target index entry: %v", ids)
	}
	m.Leave(c2)
	if ids := m.GetSmartTargetIDs("unrelated", "13335"); ids["conn-2"] {
		t.Fatalf("Leave did not remove delayed ASN entry: %v", ids)
	}
	// c3 had no ASN registered; Leave cleans up its target entry.
	m.Leave(c3)
	if ids := m.GetSmartTargetIDs("target-a", ""); len(ids) != 0 {
		t.Fatalf("stale entries after Leave: %v", ids)
	}
}
