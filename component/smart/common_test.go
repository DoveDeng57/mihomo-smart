package smart

import "testing"

func TestGetEffectiveTargetOrderIndependent(t *testing.T) {
	if targetCache == nil {
		InitCache()
	}
	targetCache.Clear()

	// Query a subdomain first: it must not depend on whether the base domain
	// was cached before.
	first := GetEffectiveTarget("www.example.com", "")
	if first != "www.example.com" {
		t.Fatalf("unexpected subdomain target: %q", first)
	}

	base := GetEffectiveTarget("example.com", "")
	if base != "*.example.com" {
		t.Fatalf("unexpected base domain target: %q", base)
	}

	again := GetEffectiveTarget("www.example.com", "")
	if again != first {
		t.Fatalf("lookup order changed the effective target: %q -> %q", first, again)
	}

	// Multi-level public suffix must keep the full registrable domain.
	if got := GetEffectiveTarget("www.example.co.uk", ""); got != "www.example.co.uk" {
		t.Fatalf("unexpected multi-level public suffix target: %q", got)
	}

	// Random-looking single label still collapses into the wildcard target.
	if got := GetEffectiveTarget("foo-bar.example.com", ""); got != "*.example.com" {
		t.Fatalf("unexpected random-looking label target: %q", got)
	}
}
