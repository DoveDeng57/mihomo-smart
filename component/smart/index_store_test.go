package smart

import (
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

func seedStats(tb testing.TB, s *Store, config, group string, targets, nodes []string, asn string, lastUsed int64) {
	tb.Helper()
	ops := make([]StoreOperation, 0, len(targets)*len(nodes))
	for ti, target := range targets {
		for ni, node := range nodes {
			weights := map[string]float64{
				WeightTypeTCP: 0.5 + float64((ti+ni)%5)*0.1,
			}
			if asn != "" {
				weights[WeightTypeTCPASN+":"+asn] = 0.5 + float64((ti+ni)%3)*0.1
			}
			rec := StatsRecord{Success: 10, Failure: 0, LastUsed: lastUsed, Weights: weights}
			data, err := json.Marshal(&rec)
			if err != nil {
				tb.Fatal(err)
			}
			ops = append(ops, StoreOperation{
				Type:   OpSaveStats,
				Config: config,
				Group:  group,
				Target: target,
				Node:   node,
				Data:   data,
			})
		}
	}
	if err := s.BatchSave(ops); err != nil {
		tb.Fatal(err)
	}
	groupIndex.clear()
	InitQueue()
}

func TestGetBestProxyUsesIndexAndSeesQueuedWrites(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	now := time.Now().Unix()
	recA := StatsRecord{Success: 5, LastUsed: now, Weights: map[string]float64{WeightTypeTCP: 0.6}}
	dataA, _ := json.Marshal(&recA)
	if err := s.DBBatchPutItem(FormatDBKey(KeyTypeStats, "cfg", "G", "*.example.com", "A"), dataA); err != nil {
		t.Fatal(err)
	}

	nodes, weights, err := s.GetBestProxyForTarget("G", "cfg", "*.example.com", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0] != "A" || len(weights) != 1 || weights[0] != 0.6 {
		t.Fatalf("unexpected best nodes: %v %v", nodes, weights)
	}

	// Queue a newer higher weight for node B; must be visible immediately.
	recB := StatsRecord{Success: 5, LastUsed: now, Weights: map[string]float64{WeightTypeTCP: 0.9}}
	dataB, _ := json.Marshal(&recB)
	s.AppendToGlobalQueue(StoreOperation{
		Type: OpSaveStats, Config: "cfg", Group: "G", Target: "*.example.com", Node: "B", Data: dataB,
	})

	nodes, _, err = s.GetBestProxyForTarget("G", "cfg", "*.example.com", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) < 2 || nodes[0] != "B" || nodes[1] != "A" {
		t.Fatalf("queued write not visible: %v", nodes)
	}

	// Flush to DB and confirm the value stays visible immediately.
	s.FlushQueue(true)
	nodes, weights, err = s.GetBestProxyForTarget("G", "cfg", "*.example.com", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) < 2 || nodes[0] != "B" || weights[0] != 0.9 {
		t.Fatalf("value changed after flush: %v %v", nodes, weights)
	}

	// Point lookup must find B in DB, and report missing keys as empty.
	statsB, err := s.GetStatsForTarget("G", "cfg", "*.example.com", "B")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := statsB["B"]; !ok {
		t.Fatalf("expected node B stats, got %v", statsB)
	}
	missing, err := s.GetStatsForTarget("G", "cfg", "*.example.com", "missing-node")
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 0 {
		t.Fatalf("expected empty stats for missing node, got %v", missing)
	}
}

func TestGetBestProxyASNIndexAggregatesAcrossTargets(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	const asn = "64512"
	now := time.Now().Unix()
	writeRec := func(target, node string, weight float64) {
		rec := StatsRecord{Success: 3, LastUsed: now, Weights: map[string]float64{
			WeightTypeTCPASN + ":" + asn: weight,
		}}
		data, _ := json.Marshal(&rec)
		if err := s.DBBatchPutItem(FormatDBKey(KeyTypeStats, "cfg", "G", target, node), data); err != nil {
			t.Fatal(err)
		}
	}
	writeRec("t1", "A", 1.0)
	writeRec("t2", "A", 0.2)
	writeRec("t1", "B", 0.4)

	nodes, weights, err := s.GetBestProxyForTarget("G", "cfg", "t1", asn, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 || nodes[0] != "A" || nodes[1] != "B" {
		t.Fatalf("unexpected ASN nodes: %v %v", nodes, weights)
	}
	// A averages (1.0 + 0.2) / 2 = 0.6, B stays 0.4.
	if diff := weights[0] - 0.6; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("unexpected ASN averaged weight for A: %v", weights[0])
	}

	// Replacement updates the ASN aggregation instead of accumulating.
	writeRec("t2", "A", 1.0)
	groupIndex.clear()
	nodes, weights, err = s.GetBestProxyForTarget("G", "cfg", "t1", asn, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 || nodes[0] != "A" || weights[0] < 0.99 {
		t.Fatalf("replacement not reflected: %v %v", nodes, weights)
	}
}

func TestStorePrefetchResultCacheAndRemoveNodes(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	s.StorePrefetchResult("G", "cfg", "t1", "", false, []string{"A", "B"}, []float64{0.8, 0.6})
	nodes, weights := s.GetPrefetchResult("G", "cfg", "t1", "", false)
	if len(nodes) != 2 || nodes[0] != "A" || weights[0] != 0.8 {
		t.Fatalf("unexpected prefetch result: %v %v", nodes, weights)
	}
	// Second call hits the parsed index cache.
	nodes2, _ := s.GetPrefetchResult("G", "cfg", "t1", "", false)
	if len(nodes2) != 2 || nodes2[0] != "A" {
		t.Fatalf("cached prefetch mismatch: %v", nodes2)
	}

	// Removing node B must be visible immediately, even though prefetch had
	// been queued/cached before removal.
	if err := s.RemoveNodesData("G", "cfg", []string{"B"}); err != nil {
		t.Fatal(err)
	}
	nodes, _ = s.GetPrefetchResult("G", "cfg", "t1", "", false)
	for _, n := range nodes {
		if n == "B" {
			t.Fatalf("removed node B still present in prefetch result: %v", nodes)
		}
	}

	// Stats for removed node must disappear as well.
	rec := StatsRecord{Success: 1, LastUsed: time.Now().Unix(), Weights: map[string]float64{WeightTypeTCP: 0.7}}
	data, _ := json.Marshal(&rec)
	s.AppendToGlobalQueue(StoreOperation{Type: OpSaveStats, Config: "cfg", Group: "G", Target: "t1", Node: "A", Data: data})
	rec2 := StatsRecord{Success: 1, LastUsed: time.Now().Unix(), Weights: map[string]float64{WeightTypeTCP: 0.7}}
	data2, _ := json.Marshal(&rec2)
	s.AppendToGlobalQueue(StoreOperation{Type: OpSaveStats, Config: "cfg", Group: "G", Target: "t1", Node: "C", Data: data2})
	s.FlushQueue(true)
	if err := s.RemoveNodesData("G", "cfg", []string{"C"}); err != nil {
		t.Fatal(err)
	}
	best, _, err := s.GetBestProxyForTarget("G", "cfg", "t1", "", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range best {
		if n == "C" {
			t.Fatalf("removed node C still returned by GetBestProxyForTarget: %v", best)
		}
	}
}

func TestGroupIndexBudgetEvictsAndReloads(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	oldBudget := groupIndex.setBudget(1)
	defer groupIndex.setBudget(oldBudget)

	seedStats(t, s, "cfg", "G1", []string{"t1"}, []string{"A"}, "", time.Now().Unix())
	seedStats(t, s, "cfg", "G2", []string{"t1"}, []string{"A"}, "", time.Now().Unix())

	if _, err := s.GetAllStats("G1", "cfg"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetAllStats("G2", "cfg"); err != nil {
		t.Fatal(err)
	}
	if groupIndex.peek(groupKey{config: "cfg", group: "G1"}) != nil {
		t.Fatal("expected G1 to be evicted from group index under tiny budget")
	}
	// Evicted groups reload transparently.
	all, err := s.GetAllStats("G1", "cfg")
	if err != nil {
		t.Fatal(err)
	}
	if len(all["t1"]["A"]) == 0 {
		t.Fatalf("reloaded stats missing: %v", all)
	}
}

func TestGetActiveTargetsDeduplicates(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	now := time.Now().Unix()
	add := func(target, node string, lastUsed int64, weights map[string]float64) {
		rec := StatsRecord{Success: 1, LastUsed: lastUsed, Weights: weights}
		data, _ := json.Marshal(&rec)
		if err := s.DBBatchPutItem(FormatDBKey(KeyTypeStats, "cfg", "G", target, node), data); err != nil {
			t.Fatal(err)
		}
	}
	add("t1", "n1", now-100, map[string]float64{WeightTypeTCP: 0.5})
	add("t1", "n2", now-10, map[string]float64{WeightTypeTCP: 0.6})
	add("t2", "n1", now-50, map[string]float64{WeightTypeUDP: 0.5})
	add("t3", "n1", now-5, map[string]float64{WeightTypeTCP: 0.5, WeightTypeTCPASN + ":64512": 0.5})

	targets := s.GetActiveTargets("G", "cfg", 100)
	type key struct {
		target, asn string
		isUDP       bool
	}
	seen := map[key]int64{}
	for _, tgt := range targets {
		k := key{tgt.Target, tgt.ASN, tgt.IsUDP}
		if _, dup := seen[k]; dup {
			t.Fatalf("duplicate active target entry: %+v in %+v", k, targets)
		}
		seen[k] = tgt.LastUsed
	}
	if last := seen[key{"t1", "", false}]; last != now-10 {
		t.Fatalf("expected latest lastUsed %d for t1, got %d", now-10, last)
	}
	if _, ok := seen[key{"t3", "64512", false}]; !ok {
		t.Fatalf("expected ASN combo for t3, got %+v", targets)
	}
	if _, ok := seen[key{"t3", "", false}]; ok {
		t.Fatalf("non-ASN combo for ASN target must be skipped: %+v", targets)
	}

	// Limit keeps the most recently used entries in ascending order.
	limited := s.GetActiveTargets("G", "cfg", 1)
	if len(limited) != 1 {
		t.Fatalf("limit not applied: %+v", limited)
	}
	if limited[0].LastUsed != now-5 {
		t.Fatalf("limit kept wrong entry: %+v", limited)
	}
}

func TestOperationQueueSemantics(t *testing.T) {
	q := newOperationQueue()
	op := func(node, data string) StoreOperation {
		return StoreOperation{Type: OpSaveStats, Config: "cfg", Group: "G", Target: "t", Node: node, Data: []byte(data)}
	}
	q.append([]StoreOperation{op("a", "1"), op("a", "2"), op("b", "1")}, 10)
	if q.len() != 2 {
		t.Fatalf("expected upsert to keep 2 entries, got %d", q.len())
	}
	got, ok := q.get(FormatDBKey(KeyTypeStats, "cfg", "G", "t", "a"))
	if !ok || string(got.Data) != "2" {
		t.Fatalf("upsert did not keep latest value: %+v", got)
	}

	// Threshold drain returns all ops and clears the queue.
	q.append([]StoreOperation{op("c", "3")}, 3)
	if q.len() != 0 {
		t.Fatalf("expected queue cleared after threshold, got %d", q.len())
	}
	if snapshot := q.drain(true, 3); len(snapshot) != 0 {
		t.Fatalf("unexpected snapshot after drain: %v", snapshot)
	}

	// Requeue preserves newer entries.
	q.append([]StoreOperation{op("a", "new")}, 100)
	q.requeue([]StoreOperation{op("a", "old"), op("b", "old")})
	got, _ = q.get(FormatDBKey(KeyTypeStats, "cfg", "G", "t", "a"))
	if string(got.Data) != "new" {
		t.Fatalf("requeue overwrote newer entry: %+v", got)
	}
	if q.len() != 2 {
		t.Fatalf("expected 2 entries after requeue, got %d", q.len())
	}
}

func TestGetOrCreateAtomicRecordConcurrentSingleInstance(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	const key = "smart/stats/cfg/G/t/n"
	var wg sync.WaitGroup
	results := make([]*AtomicStatsRecord, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = s.GetOrCreateAtomicRecord(key, "G", "cfg", "t", "n")
		}(i)
	}
	wg.Wait()
	for i := 1; i < len(results); i++ {
		if results[i] != results[0] {
			t.Fatalf("concurrent GetOrCreateAtomicRecord returned different instances")
		}
	}
}

func TestValidateSmartConfigValues(t *testing.T) {
	for _, raw := range []string{"", "sticky", "weighted-random", "weighted-round-robin", " STICKY "} {
		if _, err := NormalizeSmartDistribution(raw); err != nil {
			t.Fatalf("expected %q valid: %v", raw, err)
		}
	}
	if _, err := NormalizeSmartDistribution("invalid"); err == nil {
		t.Fatal("expected invalid distribution error")
	}
	for _, v := range []int{0, -1, 11, 100} {
		if _, err := ValidateSmartCandidateCount(v); err == nil {
			t.Fatalf("expected candidate count %d to be rejected", v)
		}
	}
	for v := 1; v <= 10; v++ {
		if got, err := ValidateSmartCandidateCount(v); err != nil || got != v {
			t.Fatalf("expected candidate count %d valid: %v", v, err)
		}
	}
}

func TestParseMemInfoAndFallback(t *testing.T) {
	content := "MemTotal:       1000 kB\nMemFree:         100 kB\nMemAvailable:    250 kB\n"
	usage, ok := parseMemInfo(content)
	if !ok {
		t.Fatal("expected parse success")
	}
	if diff := usage - 0.75; diff > 1e-6 || diff < -1e-6 {
		t.Fatalf("unexpected usage: %v", usage)
	}

	usage, ok = parseMemInfo("MemTotal: 1000 kB\nMemFree: 100 kB\nBuffers: 50 kB\nCached: 150 kB\n")
	if !ok || usage < 0.69 || usage > 0.71 {
		t.Fatalf("fallback calculation wrong: %v %v", usage, ok)
	}
	if _, ok := parseMemInfo("garbage"); ok {
		t.Fatal("expected parse failure for invalid content")
	}

	old := readSystemMemoryUsage
	defer func() { readSystemMemoryUsage = old }()
	readSystemMemoryUsage = func() (float64, bool) { return 0, false }
	if got := GetSystemMemoryUsage(); got != fallbackMemoryUsage {
		t.Fatalf("expected fallback %v, got %v", fallbackMemoryUsage, got)
	}
	if runtime.GOOS == "windows" {
		readSystemMemoryUsage = old
		usage, ok := getSystemMemoryUsage()
		if !ok || usage < 0 || usage > 1 {
			t.Fatalf("windows memory usage invalid: %v %v", usage, ok)
		}
	}
}

func TestAdjustCacheParametersFailureKeepsParams(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	oldRead := readSystemMemoryUsage
	defer func() { readSystemMemoryUsage = oldRead }()

	globalCacheParams.LastMemoryUsage = 0
	readSystemMemoryUsage = func() (float64, bool) { return 0.2, true }
	s.AdjustCacheParameters()
	maxTargets := globalCacheParams.MaxTargets

	// Subsequent failure must not change parameters.
	readSystemMemoryUsage = func() (float64, bool) { return 0, false }
	s.AdjustCacheParameters()
	if globalCacheParams.MaxTargets != maxTargets {
		t.Fatalf("parameters changed on memory read failure: %d -> %d", maxTargets, globalCacheParams.MaxTargets)
	}
}

func TestConcurrentFlushRemoveAndRead(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	seedStats(t, s, "cfg", "G", []string{"t1", "t2"}, []string{"A", "B"}, "64512", time.Now().Unix())
	if _, err := s.GetAllStats("G", "cfg"); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				rec := StatsRecord{Success: int64(j), LastUsed: time.Now().Unix(), Weights: map[string]float64{WeightTypeTCP: 0.5}}
				data, _ := json.Marshal(&rec)
				s.AppendToGlobalQueue(StoreOperation{Type: OpSaveStats, Config: "cfg", Group: "G", Target: "t1", Node: fmt.Sprintf("N%d", id), Data: data})
				_, _, _ = s.GetBestProxyForTarget("G", "cfg", "t1", "", false)
				_, _ = s.GetAllStats("G", "cfg")
				if j%10 == 0 {
					s.FlushQueue(true)
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 5; j++ {
			_ = s.RemoveNodesData("G", "cfg", []string{"N0"})
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
}

func TestOversizedPrefetchValueReturnedButNotCached(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	oldMax := groupIndex.maxEntryBytes
	groupIndex.maxEntryBytes = 16
	defer func() { groupIndex.maxEntryBytes = oldMax }()

	nodes := make([]string, 20)
	weights := make([]float64, 20)
	for i := range nodes {
		nodes[i] = "node-" + string(rune('a'+i))
		weights[i] = 0.5
	}
	s.StorePrefetchResult("G", "cfg", "big-target", "", false, nodes, weights)
	gotNodes, gotWeights := s.GetPrefetchResult("G", "cfg", "big-target", "", false)
	if len(gotNodes) != len(nodes) || len(gotWeights) != len(weights) {
		t.Fatalf("oversized prefetch result must still be returned: %v %v", gotNodes, gotWeights)
	}
	st := groupIndex.peek(groupKey{config: "cfg", group: "G"})
	if st != nil {
		st.mu.RLock()
		_, cached := st.prefetch["big-target"]
		st.mu.RUnlock()
		if cached {
			t.Fatal("oversized prefetch value must not be cached")
		}
	}
}

func TestFlushQueueFailureRequeuesPendingOps(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	oldDB := db
	key := FormatDBKey(KeyTypeStats, "cfg", "G", "t", "n")
	data := []byte(`{"success":1}`)
	s.AppendToGlobalQueue(StoreOperation{Type: OpSaveStats, Config: "cfg", Group: "G", Target: "t", Node: "n", Data: data})
	db = nil
	s.FlushQueue(true)
	if globalQueue.len() == 0 {
		t.Fatal("failed flush must requeue pending operations")
	}
	db = oldDB
	s.FlushQueue(true)
	got, err := s.DBViewGetItem(key)
	if err != nil || string(got) != string(data) {
		t.Fatalf("requeued operation was not persisted on retry: %q %v", string(got), err)
	}
}
