package constant

import (
	"encoding/json"
	"net/netip"
	"sync"
	"testing"
)

func TestMetadataPureSharesSmartState(t *testing.T) {
	meta := &Metadata{
		Host:    "example.com",
		DstIP:   netip.MustParseAddr("10.0.0.1"),
		DstPort: 443,
		DNSMode: DNSHosts,
		NetWork: TCP,
	}
	pure := meta.Pure()
	if pure == meta {
		t.Fatal("expected Pure() to return a copy in DNSHosts mode")
	}
	if pure.Host != "" {
		t.Fatal("Pure() copy must clear Host")
	}
	if pure.OriginalHost() != "example.com" {
		t.Fatalf("original host lost: %q", pure.OriginalHost())
	}

	meta.SetUUID("uuid-1")
	if pure.GetUUID() != "uuid-1" {
		t.Fatal("Pure() copy must share UUID")
	}
	pure.SetSmartBlock("blocked")
	if meta.GetSmartBlock() != "blocked" {
		t.Fatal("Pure() copy must share SmartBlock")
	}
	meta.SetDstIPASN("13335 Cloudflare")
	if pure.GetDstIPASN() != "13335 Cloudflare" {
		t.Fatal("Pure() copy must share DstIPASN")
	}
	pure.SetSmartTarget("target")
	if meta.GetSmartTarget() != "target" {
		t.Fatal("Pure() copy must share SmartTarget")
	}
	meta.SetSmartDistribution("weighted-random")
	meta.SetSmartCandidateCount(4)
	if pure.GetSmartDistribution() != "weighted-random" || pure.GetSmartCandidateCount() != 4 {
		t.Fatal("Pure() copy must share rule overrides")
	}
}

func TestMetadataCloneIsolatesSmartState(t *testing.T) {
	meta := &Metadata{Host: "example.com"}
	meta.SetUUID("uuid-1")
	meta.SetSmartBlock("normal")
	meta.SetSmartTarget("t1")
	meta.SetDstIPASN("64512 Test")
	clone := meta.Clone()

	clone.SetUUID("uuid-2")
	clone.SetSmartBlock("blocked")
	clone.SetSmartTarget("t2")
	clone.SetDstIPASN("64513 Other")

	if meta.GetUUID() != "uuid-1" || meta.GetSmartBlock() != "normal" || meta.GetSmartTarget() != "t1" || meta.GetDstIPASN() != "64512 Test" {
		t.Fatal("Clone() must not share mutable smart state")
	}
	if clone.GetUUID() != "uuid-2" || clone.GetSmartBlock() != "blocked" || clone.GetSmartTarget() != "t2" || clone.GetDstIPASN() != "64513 Other" {
		t.Fatal("Clone() values not isolated")
	}

	count := 0
	meta.DoDecision("g|tcp", func() any { count++; return "one" })
	meta.DoDecision("g|tcp", func() any { count++; return "two" })
	if count != 1 {
		t.Fatalf("decision must be computed once, count=%d", count)
	}
	cloneCount := 0
	clone.DoDecision("g|tcp", func() any { cloneCount++; return "clone" })
	if cloneCount != 1 {
		t.Fatal("decision cache must not be shared by Clone()")
	}
}

func TestMetadataMarshalJSONFieldsAndConcurrency(t *testing.T) {
	meta := &Metadata{
		Host:       "example.com",
		DstIP:      netip.MustParseAddr("1.2.3.4"),
		DstPort:    443,
		NetWork:    TCP,
		SmartBlock: "normal",
	}
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if out["smartBlock"] != "normal" {
		t.Fatalf("smartBlock missing: %v", out)
	}
	if _, ok := out["smartDistribution"]; ok {
		t.Fatal("empty smartDistribution must be omitted")
	}
	if _, ok := out["smartCandidateCount"]; ok {
		t.Fatal("zero smartCandidateCount must be omitted")
	}
	if _, ok := out["smart"]; ok {
		t.Fatal("internal smart state must not be serialized")
	}

	meta.SetSmartDistribution("weighted-random")
	meta.SetSmartCandidateCount(3)
	meta.SetSmartTarget("target")
	meta.SetDstIPASN("13335 Cloudflare")
	meta.SetUUID("id-1")
	data, err = json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	out = map[string]any{}
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if out["id"] != "id-1" || out["destinationIPASN"] != "13335 Cloudflare" ||
		out["smartTarget"] != "target" || out["smartDistribution"] != "weighted-random" ||
		out["smartCandidateCount"].(float64) != 3 {
		t.Fatalf("unexpected serialized fields: %v", out)
	}

	// Race regression: concurrent writers and snapshots/serialization.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				meta.SetSmartBlock("blocked")
				meta.SetSmartBlock("normal")
				meta.SetDstIPASN("64512 Test")
				meta.SetSmartTarget("t")
				meta.SetUUID("id")
			}
		}(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_, _ = json.Marshal(meta)
				_ = meta.SnapshotForStats()
				_ = meta.GetSmartBlock()
				_ = meta.GetDstIPASN()
			}
		}()
	}
	wg.Wait()
}

func TestMetadataSwapSrcDstSwapsASNState(t *testing.T) {
	meta := &Metadata{SrcIPASN: "64512 Src"}
	meta.SetDstIPASN("64513 Dst")
	meta.SwapSrcDst()
	if meta.SrcIPASN != "64513 Dst" || meta.GetDstIPASN() != "64512 Src" {
		t.Fatalf("SwapSrcDst ASN swap failed: src=%q dst=%q", meta.SrcIPASN, meta.GetDstIPASN())
	}
}
