package route

import (
	"bytes"
	"encoding/json"
	"testing"

	mhttp "github.com/metacubex/http"
	mhttptest "github.com/metacubex/http/httptest"

	"github.com/metacubex/mihomo/adapter/outboundgroup"
	"github.com/metacubex/mihomo/config"
	"github.com/metacubex/mihomo/hub/executor"
)

func TestPatchConfigsSmartFieldsValidationAndEffect(t *testing.T) {
	origDist, origCount := executor.GetSmartDistributionDefaults()
	defer executor.SetSmartDistributionDefaults(origDist, origCount)

	cases := []struct {
		name   string
		body   string
		status int
		dist   string
		count  int
	}{
		{name: "valid both", body: `{"smart-distribution":"weighted-random","smart-candidate-count":4}`, status: mhttp.StatusNoContent, dist: "weighted-random", count: 4},
		{name: "missing keeps values", body: `{}`, status: mhttp.StatusNoContent, dist: "weighted-random", count: 4},
		{name: "valid distribution only", body: `{"smart-distribution":"weighted-round-robin"}`, status: mhttp.StatusNoContent, dist: "weighted-round-robin", count: 4},
		{name: "valid count only", body: `{"smart-candidate-count":1}`, status: mhttp.StatusNoContent, dist: "weighted-round-robin", count: 1},
		{name: "zero count", body: `{"smart-candidate-count":0}`, status: mhttp.StatusBadRequest, dist: "weighted-round-robin", count: 1},
		{name: "negative count", body: `{"smart-candidate-count":-2}`, status: mhttp.StatusBadRequest, dist: "weighted-round-robin", count: 1},
		{name: "count too large", body: `{"smart-candidate-count":11}`, status: mhttp.StatusBadRequest, dist: "weighted-round-robin", count: 1},
		{name: "count non integer", body: `{"smart-candidate-count":1.5}`, status: mhttp.StatusBadRequest, dist: "weighted-round-robin", count: 1},
		{name: "count wrong type", body: `{"smart-candidate-count":"abc"}`, status: mhttp.StatusBadRequest, dist: "weighted-round-robin", count: 1},
		{name: "invalid distribution", body: `{"smart-distribution":"bogus"}`, status: mhttp.StatusBadRequest, dist: "weighted-round-robin", count: 1},
		{name: "invalid combo with valid count must not partially apply", body: `{"smart-distribution":"bogus","smart-candidate-count":5}`, status: mhttp.StatusBadRequest, dist: "weighted-round-robin", count: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := mhttptest.NewRequest(mhttp.MethodPatch, "/configs", bytes.NewBufferString(tc.body))
			rec := mhttptest.NewRecorder()
			patchConfigs(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.status, rec.Body.String())
			}
			dist, count := executor.GetSmartDistributionDefaults()
			if dist != tc.dist || count != tc.count {
				t.Fatalf("defaults = (%s,%d), want (%s,%d)", dist, count, tc.dist, tc.count)
			}
		})
	}

	// GET /configs exposes the effective global values.
	rec := mhttptest.NewRecorder()
	req := mhttptest.NewRequest(mhttp.MethodGet, "/configs", nil)
	getConfigs(rec, req)
	if rec.Code != mhttp.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"smart-candidate-count":1`)) {
		t.Fatalf("GET /configs missing smart defaults: %d %s", rec.Code, rec.Body.String())
	}
}

func TestPatchConfigsSmartDefaultsApplyToReloadedConfig(t *testing.T) {
	origDist, origCount := executor.GetSmartDistributionDefaults()
	defer executor.SetSmartDistributionDefaults(origDist, origCount)

	req := mhttptest.NewRequest(mhttp.MethodPatch, "/configs", bytes.NewBufferString(`{"smart-distribution":"weighted-random","smart-candidate-count":5}`))
	rec := mhttptest.NewRecorder()
	patchConfigs(rec, req)
	if rec.Code != mhttp.StatusNoContent {
		t.Fatalf("patch status = %d, want 204 (%s)", rec.Code, rec.Body.String())
	}

	minimal := []byte(`
proxies:
  - name: node-a
    type: direct
proxy-groups:
  - name: SmartPatchReload
    type: smart
    proxies: [node-a]
rules:
  - MATCH,SmartPatchReload
`)
	cfg, err := config.Parse(minimal)
	if err != nil {
		t.Fatalf("parse config failed: %v", err)
	}
	smartGroup, ok := cfg.Proxies["SmartPatchReload"].Adapter().(*outboundgroup.Smart)
	if !ok {
		t.Fatal("missing SmartPatchReload")
	}
	data, err := json.Marshal(smartGroup)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if out["distribution"] != "weighted-random" || out["candidateCount"].(float64) != 5 {
		t.Fatalf("PATCH defaults not applied to reloaded config: %s", string(data))
	}
}
