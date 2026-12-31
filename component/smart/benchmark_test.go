package smart

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
)

func setupBenchStore(b *testing.B, targets, nodes int, asn string) *Store {
	b.Helper()
	d, err := bbolt.Open(filepath.Join(b.TempDir(), "smart.db"), 0o600, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = d.Close() })
	db = d
	InitCache()
	InitQueue()
	groupIndex.clear()
	targetCache.Clear()
	unwrapCache.Clear()
	recordCache.Clear()
	dbResultCache.Clear()
	blockedNodesCache.Clear()
	hostStatusCache.Clear()

	targetNames := make([]string, targets)
	for i := range targetNames {
		targetNames[i] = fmt.Sprintf("*.target%03d.example.com", i)
	}
	nodeNames := make([]string, nodes)
	for i := range nodeNames {
		nodeNames[i] = fmt.Sprintf("node-%02d", i)
	}
	s := &Store{}
	now := time.Now().Unix()
	ops := make([]StoreOperation, 0, targets*nodes)
	for ti, target := range targetNames {
		for ni, node := range nodeNames {
			weights := map[string]float64{
				WeightTypeTCP: 0.5 + float64((ti+ni)%5)*0.05,
			}
			if asn != "" {
				weights[WeightTypeTCPASN+":"+asn] = 0.5 + float64((ti+ni)%3)*0.05
			}
			rec := StatsRecord{Success: int64(len(nodeNames) + ti), LastUsed: now, Weights: weights}
			data, _ := json.Marshal(&rec)
			ops = append(ops, StoreOperation{
				Type: OpSaveStats, Config: "cfg", Group: "G", Target: target, Node: node, Data: data,
			})
		}
	}
	if err := s.BatchSave(ops); err != nil {
		b.Fatal(err)
	}
	groupIndex.clear()
	return s
}

func BenchmarkGetBestProxyNoASN200x30(b *testing.B) {
	s := setupBenchStore(b, 200, 30, "64512")
	if _, _, err := s.GetBestProxyForTarget("G", "cfg", "*.target000.example.com", "", false); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		target := fmt.Sprintf("*.target%03d.example.com", i%200)
		if _, _, err := s.GetBestProxyForTarget("G", "cfg", target, "", false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetBestProxyASN200x30(b *testing.B) {
	s := setupBenchStore(b, 200, 30, "64512")
	if _, _, err := s.GetBestProxyForTarget("G", "cfg", "*.target000.example.com", "64512", false); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := s.GetBestProxyForTarget("G", "cfg", "*.target000.example.com", "64512", false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetPrefetchResultHit(b *testing.B) {
	s := setupBenchStore(b, 200, 30, "")
	nodes := make([]string, 30)
	weights := make([]float64, 30)
	for i := range nodes {
		nodes[i] = fmt.Sprintf("node-%02d", i)
		weights[i] = 0.5
	}
	s.StorePrefetchResult("G", "cfg", "*.target000.example.com", "", false, nodes, weights)
	s.FlushQueue(true)
	groupIndex.clear()
	if n, _ := s.GetPrefetchResult("G", "cfg", "*.target000.example.com", "", false); len(n) != 30 {
		b.Fatal("prefetch seed failed")
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if n, _ := s.GetPrefetchResult("G", "cfg", "*.target000.example.com", "", false); len(n) != 30 {
			b.Fatal("prefetch missing")
		}
	}
}

func BenchmarkGetStatsForTargetExisting(b *testing.B) {
	s := setupBenchStore(b, 200, 30, "")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.GetStatsForTarget("G", "cfg", "*.target000.example.com", "node-01"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetStatsForTargetMissing(b *testing.B) {
	s := setupBenchStore(b, 200, 30, "")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.GetStatsForTarget("G", "cfg", "*.target000.example.com", "missing-node"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetAllStats200x30(b *testing.B) {
	s := setupBenchStore(b, 200, 30, "")
	if _, err := s.GetAllStats("G", "cfg"); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.GetAllStats("G", "cfg"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRunPrefetch200x30(b *testing.B) {
	runPrefetchBench(b, 200, 30)
}

func BenchmarkRunPrefetch500x30(b *testing.B) {
	runPrefetchBench(b, 500, 30)
}

func runPrefetchBench(b *testing.B, targets, nodes int) {
	s := setupBenchStore(b, targets, nodes, "")
	proxyMap := make(map[string]bool, nodes)
	for i := 0; i < nodes; i++ {
		proxyMap[fmt.Sprintf("node-%02d", i)] = true
	}
	// warmup so the group index/cache is loaded once
	s.RunPrefetch("G", "cfg", proxyMap)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.RunPrefetch("G", "cfg", proxyMap)
	}
}

func BenchmarkOperationQueueAppend(b *testing.B) {
	q := newOperationQueue()
	op := StoreOperation{Type: OpSaveStats, Config: "cfg", Group: "G", Target: "t", Node: "n", Data: make([]byte, 256)}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.append([]StoreOperation{op}, 1<<30)
		// keep queue bounded
		if i%300 == 0 {
			q.reset()
		}
	}
}

var _ = os.Stdout
