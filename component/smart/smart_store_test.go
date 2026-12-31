package smart

import (
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
)

func setupTestStore(t *testing.T) (*Store, func()) {
	t.Helper()
	d, err := bbolt.Open(filepath.Join(t.TempDir(), "smart.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	oldDB := db
	db = d
	InitCache()
	InitQueue()
	targetCache.Clear()
	unwrapCache.Clear()
	recordCache.Clear()
	dbResultCache.Clear()
	blockedNodesCache.Clear()
	hostStatusCache.Clear()
	groupIndex.clear()
	globalQueue.reset()

	return &Store{}, func() {
		_ = d.Close()
		db = oldDB
	}
}

func TestGetAllStatsAndNodeStatesGroupPrefixIsolation(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	statsKey := FormatDBKey(KeyTypeStats, "cfg", "Smart2", "t1", "node1")
	if err := s.DBBatchPutItem(statsKey, []byte(`{"success":1}`)); err != nil {
		t.Fatal(err)
	}
	nodeKey := FormatDBKey(KeyTypeNode, "cfg", "Smart2", "node1")
	if err := s.DBBatchPutItem(nodeKey, []byte(`{"name":"node1"}`)); err != nil {
		t.Fatal(err)
	}

	all, err := s.GetAllStats("Smart", "cfg")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 0 {
		t.Fatalf("GetAllStats leaked sibling group data: %v", all)
	}

	states, err := s.GetNodeStates("Smart", "cfg")
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 0 {
		t.Fatalf("GetNodeStates leaked sibling group data: %v", states)
	}
}

func TestFlushByGroupDoesNotDeleteSiblingGroup(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	aKey := FormatDBKey(KeyTypeStats, "cfg", "A", "t", "n")
	abKey := FormatDBKey(KeyTypeStats, "cfg", "AB", "t", "n")
	if err := s.DBBatchPutItem(aKey, []byte(`{"success":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := s.DBBatchPutItem(abKey, []byte(`{"success":1}`)); err != nil {
		t.Fatal(err)
	}

	if err := s.FlushByGroup("A", "cfg"); err != nil {
		t.Fatal(err)
	}

	if _, err := s.DBViewGetItem(aKey); err == nil {
		t.Fatal("expected group A data to be deleted")
	}
	if _, err := s.DBViewGetItem(abKey); err != nil {
		t.Fatalf("group AB data must not be deleted when flushing group A: %v", err)
	}
}

func TestRemoveNodesDataDoesNotTouchSiblingGroup(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	aKey := FormatDBKey(KeyTypeStats, "cfg", "A", "t", "node1")
	abKey := FormatDBKey(KeyTypeStats, "cfg", "AB", "t", "node1")
	if err := s.DBBatchPutItem(aKey, []byte(`{"success":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := s.DBBatchPutItem(abKey, []byte(`{"success":1}`)); err != nil {
		t.Fatal(err)
	}

	if err := s.RemoveNodesData("A", "cfg", []string{"node1"}); err != nil {
		t.Fatal(err)
	}

	if _, err := s.DBViewGetItem(aKey); err == nil {
		t.Fatal("expected group A node stats to be deleted")
	}
	if _, err := s.DBViewGetItem(abKey); err != nil {
		t.Fatalf("group AB node stats must not be deleted: %v", err)
	}
}

func TestDBKeysEscapeSegmentSeparators(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	target := "IP-CIDR [10.0.0.0/8]"
	node := "node/1"
	key := FormatDBKey(KeyTypeStats, "cfg", "G", target, node)
	if err := s.DBBatchPutItem(key, []byte(`{"success":1}`)); err != nil {
		t.Fatal(err)
	}
	nodeKey := FormatDBKey(KeyTypeNode, "cfg", "G", node)
	if err := s.DBBatchPutItem(nodeKey, []byte(`{"name":"node/1"}`)); err != nil {
		t.Fatal(err)
	}

	all, err := s.GetAllStats("G", "cfg")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := all[target]; !ok {
		t.Fatalf("expected escaped target %q in %v", target, all)
	}
	if _, ok := all[target][node]; !ok {
		t.Fatalf("expected escaped node %q in %v", node, all[target])
	}

	states, err := s.GetNodeStates("G", "cfg")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := states[node]; !ok {
		t.Fatalf("expected node %q in %v", node, states)
	}

	if got := UnescapeKeySegment(EscapeKeySegment("a/b%2Fc%25")); got != "a/b%2Fc%25" {
		t.Fatalf("escape round trip failed: %q", got)
	}
}

func TestStorePrefetchResultMergesProtocols(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	const (
		group  = "G"
		config = "cfg"
		target = "target"
		asn    = "64512"
	)

	s.StorePrefetchResult(group, config, target, asn, false, []string{"tcp-node"}, []float64{0.9})
	s.StorePrefetchResult(group, config, target, asn, true, []string{"udp-node"}, []float64{0.8})

	tcpNodes, tcpWeights := s.GetPrefetchResult(group, config, target, asn, false)
	if len(tcpNodes) != 1 || tcpNodes[0] != "tcp-node" || len(tcpWeights) != 1 || tcpWeights[0] != 0.9 {
		t.Fatalf("TCP prefetch result was clobbered: nodes=%v weights=%v", tcpNodes, tcpWeights)
	}
	udpNodes, udpWeights := s.GetPrefetchResult(group, config, target, asn, true)
	if len(udpNodes) != 1 || udpNodes[0] != "udp-node" || len(udpWeights) != 1 || udpWeights[0] != 0.8 {
		t.Fatalf("UDP prefetch result mismatch: nodes=%v weights=%v", udpNodes, udpWeights)
	}

	asnPm, ok := s.loadPrefetchMap(FormatDBKey(KeyTypePrefetch, config, group, asn))
	if !ok {
		t.Fatal("ASN prefetch record missing")
	}
	expectedRef := FormatDBKey(KeyTypePrefetch, config, group, target)
	if asnPm.RefTCP != expectedRef || asnPm.RefUDP != expectedRef {
		t.Fatalf("ASN refs were clobbered: tcp=%q udp=%q", asnPm.RefTCP, asnPm.RefUDP)
	}
}

func TestUpdateBlockedNodesCacheDoesNotMutateCachedMap(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	future := time.Now().Add(time.Hour).Unix()
	s.UpdateBlockedNodesCache("G", "cfg", map[string]*NodeState{"n1": {BlockedUntil: future}})
	snapshot := s.GetBlockedNodes("G", "cfg")

	s.UpdateBlockedNodesCache("G", "cfg", map[string]*NodeState{"n2": {BlockedUntil: future}})
	if snapshot["n2"] {
		t.Fatal("previously returned blocked nodes map was mutated in place")
	}
	latest := s.GetBlockedNodes("G", "cfg")
	if !latest["n1"] || !latest["n2"] {
		t.Fatalf("unexpected latest blocked nodes: %v", latest)
	}

	// empty updates on an empty cache must not panic
	s.UpdateBlockedNodesCache("G2", "cfg", map[string]*NodeState{"n1": {BlockedUntil: 0}})
	if blocked := s.GetBlockedNodes("G2", "cfg"); blocked["n1"] {
		t.Fatalf("unexpected blocked node after unblock: %v", blocked)
	}
}

func TestGetHostStatusIgnoresExpiredEntries(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	const (
		group  = "GH"
		config = "cfg"
		target = "*.expired.example.com"
	)
	now := time.Now().Unix()
	hs := &HostStatus{
		Blocked: true,
		Codes: map[int]*CodeNodeSet{
			4: {Nodes: map[string]int64{
				"a": now - 10,
				"b": now - 10,
				"c": now - 10,
				"d": now - 10,
			}},
		},
	}
	hostStatusCache.Set(FormatDBKey(KeyTypeHostFailures, config, group, target), hs)

	failNodes, _, _, blocked := s.GetHostStatus(group, config, target, 2)
	if blocked {
		t.Fatal("expired node failures must not keep the host blocked")
	}
	if len(failNodes) != 0 {
		t.Fatalf("expired node failures leaked: %v", failNodes)
	}
}

func TestCheckHostStatusIncludesBlockedHost(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	const (
		group  = "GH2"
		config = "cfg"
		target = "*.blocked.example.com"
	)
	future := time.Now().Add(time.Hour).Unix()
	hs := HostStatus{
		Blocked: true,
		Codes: map[int]*CodeNodeSet{
			2: {
				Nodes:     map[string]int64{"node1": future},
				NodeHosts: map[string]string{"node1": "blocked.example.com"},
			},
		},
	}
	data, err := json.Marshal(&hs)
	if err != nil {
		t.Fatal(err)
	}
	key := FormatDBKey(KeyTypeHostFailures, config, group, target)
	if err := s.DBBatchPutItem(key, data); err != nil {
		t.Fatal(err)
	}

	toCheck, err := s.CheckHostStatus(group, config)
	if err != nil {
		t.Fatal(err)
	}
	if got := toCheck[target]["node1"]; got != "blocked.example.com" {
		t.Fatalf("blocked host was skipped by CheckHostStatus: %v", toCheck)
	}
}

func TestGetSubBytesByPathConcurrentMerge(t *testing.T) {
	s, cleanup := setupTestStore(t)
	defer cleanup()

	const target = "*.concurrent.example.com"
	if err := s.DBBatchPutItem(FormatDBKey(KeyTypeStats, "cfg", "G", target, "old-node"), []byte(`{"success":1}`)); err != nil {
		t.Fatal(err)
	}
	// prime dbResultCache
	if _, err := s.GetAllStats("G", "cfg"); err != nil {
		t.Fatal(err)
	}
	s.AppendToGlobalQueue(StoreOperation{
		Type:   OpSaveStats,
		Group:  "G",
		Config: "cfg",
		Target: target,
		Node:   "new-node",
		Data:   []byte(`{"success":2}`),
	})

	var wg sync.WaitGroup
	errCh := make(chan string, 32)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				all, err := s.GetAllStats("G", "cfg")
				if err != nil {
					errCh <- err.Error()
					return
				}
				nodes := all[target]
				if len(nodes) != 2 {
					errCh <- "missing merged stats entries"
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Fatal(msg)
	}
}
