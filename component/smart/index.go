package smart

import (
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultIndexBudgetBytes = 64 << 20
	defaultMaxEntryBytes    = 1 << 20
)

type groupKey struct {
	config string
	group  string
}

type statsEntry struct {
	lastUsed int64
	weights  map[string]float64
	raw      []byte
	size     int64
}

type asnBucket struct {
	weightSum float64
	count     int64
}

type asnAgg struct {
	buckets map[int64]*asnBucket
}

type asnQueryKey struct {
	asn   string
	isUDP bool
}

type nodeEntry struct {
	node  string
	entry *statsEntry
}

type groupState struct {
	mu     sync.RWMutex
	loaded bool
	stats  map[string]map[string]*statsEntry
	asn    map[asnQueryKey]map[string]*asnAgg
	// prefetch caches parsed prefetch maps by raw target key. A nil value marks
	// a known-missing entry.
	prefetch   map[string]*PrefetchMap
	bytes      atomic.Int64
	lastAccess atomic.Int64
}

func newGroupState() *groupState {
	st := &groupState{
		stats:    make(map[string]map[string]*statsEntry),
		asn:      make(map[asnQueryKey]map[string]*asnAgg),
		prefetch: make(map[string]*PrefetchMap),
	}
	st.touch()
	return st
}

func (st *groupState) touch() {
	st.lastAccess.Store(time.Now().UnixNano())
}

func (st *groupState) addBytes(delta int64) int64 {
	if delta == 0 {
		return st.bytes.Load()
	}
	return st.bytes.Add(delta)
}

type groupIndexStore struct {
	mu            sync.RWMutex
	groups        map[groupKey]*groupState
	budgetBytes   int64
	maxEntryBytes int64
}

var groupIndex = newGroupIndexStore()

func newGroupIndexStore() *groupIndexStore {
	return &groupIndexStore{
		groups:        make(map[groupKey]*groupState),
		budgetBytes:   defaultIndexBudgetBytes,
		maxEntryBytes: defaultMaxEntryBytes,
	}
}

func (g *groupIndexStore) peek(key groupKey) *groupState {
	g.mu.RLock()
	st := g.groups[key]
	g.mu.RUnlock()
	if st != nil {
		st.touch()
	}
	return st
}

func (g *groupIndexStore) get(key groupKey) *groupState {
	if st := g.peek(key); st != nil {
		return st
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if st, ok := g.groups[key]; ok {
		st.touch()
		return st
	}
	st := newGroupState()
	g.groups[key] = st
	return st
}

func (g *groupIndexStore) invalidate(key groupKey) {
	g.mu.Lock()
	delete(g.groups, key)
	g.mu.Unlock()
}

func (g *groupIndexStore) clear() {
	g.mu.Lock()
	g.groups = make(map[groupKey]*groupState)
	g.mu.Unlock()
}

func (g *groupIndexStore) invalidateMatching(level, config, group string) {
	if level == "all" {
		g.clear()
		return
	}
	g.mu.Lock()
	for key := range g.groups {
		if level == "config" && key.config == config {
			delete(g.groups, key)
		} else if level == "group" && key.config == config && key.group == group {
			delete(g.groups, key)
		}
	}
	g.mu.Unlock()
}

func (g *groupIndexStore) setBudget(bytes int64) (old int64) {
	g.mu.Lock()
	old = g.budgetBytes
	if bytes > 0 {
		g.budgetBytes = bytes
	} else {
		g.budgetBytes = defaultIndexBudgetBytes
	}
	g.mu.Unlock()
	return old
}

func (g *groupIndexStore) enforceBudget(keep groupKey) {
	g.mu.RLock()
	budget := g.budgetBytes
	g.mu.RUnlock()
	if budget <= 0 {
		return
	}

	type groupUsage struct {
		key    groupKey
		bytes  int64
		access int64
	}
	g.mu.RLock()
	var total int64
	usage := make([]groupUsage, 0, len(g.groups))
	for key, st := range g.groups {
		b := st.bytes.Load()
		total += b
		usage = append(usage, groupUsage{key: key, bytes: b, access: st.lastAccess.Load()})
	}
	g.mu.RUnlock()
	if total <= budget {
		return
	}

	sort.Slice(usage, func(i, j int) bool { return usage[i].access < usage[j].access })
	g.mu.Lock()
	for _, u := range usage {
		if total <= budget {
			break
		}
		if u.key == keep {
			continue
		}
		if _, ok := g.groups[u.key]; !ok {
			continue
		}
		delete(g.groups, u.key)
		total -= u.bytes
	}
	g.mu.Unlock()
}

func estimateStatsEntrySize(data []byte, weights map[string]float64) int64 {
	return int64(len(data)) + int64(len(weights))*48 + 96
}

func parseStatsEntry(data []byte) *statsEntry {
	raw := make([]byte, len(data))
	copy(raw, data)
	e := &statsEntry{raw: raw}
	var record StatsRecord
	if json.Unmarshal(data, &record) == nil {
		e.lastUsed = record.LastUsed
		if len(record.Weights) > 0 {
			e.weights = make(map[string]float64, len(record.Weights))
			for k, v := range record.Weights {
				e.weights[k] = v
			}
		}
	}
	e.size = estimateStatsEntrySize(raw, e.weights)
	return e
}

func parseASNWeightKey(key string) (asnQueryKey, bool) {
	if strings.HasPrefix(key, WeightTypeTCPASN+":") {
		asn := key[len(WeightTypeTCPASN)+1:]
		if asn == "" || asn == "unknown" {
			return asnQueryKey{}, false
		}
		return asnQueryKey{asn: asn, isUDP: false}, true
	}
	if strings.HasPrefix(key, WeightTypeUDPASN+":") {
		asn := key[len(WeightTypeUDPASN)+1:]
		if asn == "" || asn == "unknown" {
			return asnQueryKey{}, false
		}
		return asnQueryKey{asn: asn, isUDP: true}, true
	}
	return asnQueryKey{}, false
}

func (st *groupState) removeASNEntryLocked(node string, e *statsEntry) {
	if e == nil || len(e.weights) == 0 {
		return
	}
	bucketStart := (e.lastUsed / 3600) * 3600
	for k, w := range e.weights {
		if w <= 0 {
			continue
		}
		ak, ok := parseASNWeightKey(k)
		if !ok {
			continue
		}
		nodes := st.asn[ak]
		if nodes == nil {
			continue
		}
		agg := nodes[node]
		if agg == nil {
			continue
		}
		if b := agg.buckets[bucketStart]; b != nil {
			b.weightSum -= w
			b.count--
			if b.count <= 0 {
				delete(agg.buckets, bucketStart)
			}
		}
		if len(agg.buckets) == 0 {
			delete(nodes, node)
			if len(nodes) == 0 {
				delete(st.asn, ak)
			}
		}
	}
}

func (st *groupState) addASNEntryLocked(node string, e *statsEntry) {
	if e == nil || len(e.weights) == 0 {
		return
	}
	bucketStart := (e.lastUsed / 3600) * 3600
	for k, w := range e.weights {
		if w <= 0 {
			continue
		}
		ak, ok := parseASNWeightKey(k)
		if !ok {
			continue
		}
		nodes := st.asn[ak]
		if nodes == nil {
			nodes = make(map[string]*asnAgg)
			st.asn[ak] = nodes
		}
		agg := nodes[node]
		if agg == nil {
			agg = &asnAgg{buckets: make(map[int64]*asnBucket)}
			nodes[node] = agg
		}
		b := agg.buckets[bucketStart]
		if b == nil {
			b = &asnBucket{}
			agg.buckets[bucketStart] = b
		}
		b.weightSum += w
		b.count++
	}
}

// replaceStatsEntryLocked replaces (or adds) a stats entry and updates the ASN
// aggregation index incrementally.
func (st *groupState) replaceStatsEntryLocked(target, node string, data []byte) {
	targetMap := st.stats[target]
	if targetMap == nil {
		targetMap = make(map[string]*statsEntry)
		st.stats[target] = targetMap
	}
	old := targetMap[node]
	if old != nil {
		st.removeASNEntryLocked(node, old)
		st.addBytes(-old.size)
	}
	entry := parseStatsEntry(data)
	targetMap[node] = entry
	st.addBytes(entry.size)
	st.addASNEntryLocked(node, entry)
}

func (st *groupState) removeStatsEntryLocked(target, node string) {
	targetMap := st.stats[target]
	if targetMap == nil {
		return
	}
	old := targetMap[node]
	if old == nil {
		return
	}
	st.removeASNEntryLocked(node, old)
	st.addBytes(-old.size)
	delete(targetMap, node)
	if len(targetMap) == 0 {
		delete(st.stats, target)
	}
}

func (st *groupState) snapshotTargetEntries(target string) []nodeEntry {
	st.mu.RLock()
	defer st.mu.RUnlock()
	targetMap := st.stats[target]
	if len(targetMap) == 0 {
		return nil
	}
	res := make([]nodeEntry, 0, len(targetMap))
	for node, entry := range targetMap {
		res = append(res, nodeEntry{node: node, entry: entry})
	}
	return res
}

func (st *groupState) statsNodeExists(target, node string) bool {
	st.mu.RLock()
	defer st.mu.RUnlock()
	if targetMap, ok := st.stats[target]; ok {
		_, exists := targetMap[node]
		return exists
	}
	return false
}

// GetAllStats builds the public stats map from the index. Raw values are
// copied so callers cannot mutate cached bytes.
func (st *groupState) allStatsCopy() map[string]map[string][]byte {
	st.mu.RLock()
	defer st.mu.RUnlock()
	result := make(map[string]map[string][]byte, len(st.stats))
	for target, nodes := range st.stats {
		nodeMap := make(map[string][]byte, len(nodes))
		for node, entry := range nodes {
			data := make([]byte, len(entry.raw))
			copy(data, entry.raw)
			nodeMap[node] = data
		}
		if len(nodeMap) > 0 {
			result[target] = nodeMap
		}
	}
	return result
}

func (st *groupState) computeASNWeights(asn string, isUDP bool, now int64, minDecay float64) map[string]float64 {
	ak := asnQueryKey{asn: asn, isUDP: isUDP}
	st.mu.RLock()
	defer st.mu.RUnlock()
	nodes := st.asn[ak]
	if len(nodes) == 0 {
		return nil
	}
	result := make(map[string]float64, len(nodes))
	for node, agg := range nodes {
		var sum float64
		var count int64
		for bucketStart, b := range agg.buckets {
			if b.count <= 0 {
				continue
			}
			sum += b.weightSum * GetTimeDecayWithCache(bucketStart, now, minDecay)
			count += b.count
		}
		if count > 0 {
			result[node] = sum / float64(count)
		}
	}
	return result
}

// applyOperationsToIndex writes queued operations through to already loaded
// index state so queries immediately observe pending values.
func applyOperationsToIndex(operations []StoreOperation) {
	for i := range operations {
		op := &operations[i]
		gk := groupKey{config: op.Config, group: op.Group}
		st := groupIndex.peek(gk)
		if st == nil {
			continue
		}
		switch op.Type {
		case OpSaveStats:
			if op.Target == "" || op.Node == "" {
				continue
			}
			st.mu.Lock()
			_, targetCached := st.stats[op.Target]
			if st.loaded || targetCached {
				st.replaceStatsEntryLocked(op.Target, op.Node, op.Data)
			}
			st.mu.Unlock()
		case OpSavePrefetch:
			if op.Target == "" {
				continue
			}
			if len(op.Data) > int(groupIndex.maxEntryBytes) {
				st.mu.Lock()
				if old, ok := st.prefetch[op.Target]; ok && old != nil {
					st.addBytes(-int64(256 + len(old.TCP.Nodes)*24 + len(old.UDP.Nodes)*24))
				}
				delete(st.prefetch, op.Target)
				st.mu.Unlock()
				continue
			}
			var pm PrefetchMap
			if json.Unmarshal(op.Data, &pm) != nil {
				continue
			}
			st.mu.Lock()
			st.setPrefetchLocked(op.Target, &pm, int64(len(op.Data)))
			st.mu.Unlock()
		}
	}
}

func (st *groupState) setPrefetchLocked(target string, pm *PrefetchMap, size int64) {
	if st.prefetch == nil {
		st.prefetch = make(map[string]*PrefetchMap)
	}
	if old, ok := st.prefetch[target]; ok && old != nil {
		// approximate replacement; recompute roughly
		st.addBytes(-int64(256 + len(old.TCP.Nodes)*24 + len(old.UDP.Nodes)*24))
	}
	if pm == nil {
		st.prefetch[target] = nil
		return
	}
	st.prefetch[target] = pm
	st.addBytes(int64(256+len(pm.TCP.Nodes)*24+len(pm.UDP.Nodes)*24) + size/8)
}

func (s *Store) queueStatsOps(gk groupKey, target string) []StoreOperation {
	ops := globalQueue.snapshot()
	var result []StoreOperation
	for _, op := range ops {
		if op.Type != OpSaveStats || op.Config != gk.config || op.Group != gk.group {
			continue
		}
		if target != "" && op.Target != target {
			continue
		}
		if op.Target == "" || op.Node == "" {
			continue
		}
		result = append(result, op)
	}
	return result
}

func (s *Store) ensureFullGroupStats(gk groupKey) (*groupState, error) {
	st := groupIndex.get(gk)
	st.touch()
	st.mu.RLock()
	loaded := st.loaded
	st.mu.RUnlock()
	if loaded {
		return st, nil
	}

	st.mu.Lock()
	if st.loaded {
		st.mu.Unlock()
		return st, nil
	}

	stats := make(map[string]map[string]*statsEntry)
	asn := make(map[asnQueryKey]map[string]*asnAgg)
	tmp := &groupState{stats: stats, asn: asn}

	prefix := FormatDBKey(KeyTypeStats, gk.config, gk.group)
	raw, err := s.DBViewPrefixScan(prefix, -1, true)
	if err != nil {
		st.mu.Unlock()
		return nil, err
	}
	restPrefix := prefix + "/"
	for fullPath, data := range raw {
		if !strings.HasPrefix(fullPath, restPrefix) {
			continue
		}
		rest := fullPath[len(restPrefix):]
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 || slash == len(rest)-1 {
			continue
		}
		target := UnescapeKeySegment(rest[:slash])
		node := UnescapeKeySegment(rest[slash+1:])
		if target == "" || node == "" {
			continue
		}
		tmp.replaceStatsEntryLocked(target, node, data)
	}

	for _, op := range s.queueStatsOps(gk, "") {
		tmp.replaceStatsEntryLocked(op.Target, op.Node, op.Data)
	}

	st.stats = stats
	st.asn = asn
	st.loaded = true
	var total int64
	for _, nodes := range stats {
		for _, e := range nodes {
			total += e.size
		}
	}
	st.bytes.Store(total)
	st.mu.Unlock()
	groupIndex.enforceBudget(gk)
	return st, nil
}

// getTargetEntries returns a snapshot of the stats entries for a single
// target. It only loads that target's keys instead of scanning the whole
// group.
func (s *Store) getTargetEntries(gk groupKey, target string) ([]nodeEntry, error) {
	st := groupIndex.get(gk)
	st.touch()
	st.mu.RLock()
	if st.loaded || st.stats[target] != nil {
		res := st.snapshotTargetEntriesLocked(target)
		st.mu.RUnlock()
		return res, nil
	}
	st.mu.RUnlock()

	st.mu.Lock()
	if st.loaded || st.stats[target] != nil {
		res := st.snapshotTargetEntriesLocked(target)
		st.mu.Unlock()
		return res, nil
	}

	entriesMap := make(map[string]*statsEntry)
	prefix := FormatDBKey(KeyTypeStats, gk.config, gk.group, target)
	raw, err := s.DBViewPrefixScan(prefix, -1, true)
	if err != nil {
		st.mu.Unlock()
		return nil, err
	}
	restPrefix := prefix + "/"
	for fullPath, data := range raw {
		if !strings.HasPrefix(fullPath, restPrefix) {
			continue
		}
		nodePart := fullPath[len(restPrefix):]
		if strings.Contains(nodePart, "/") {
			continue
		}
		node := UnescapeKeySegment(nodePart)
		if node == "" {
			continue
		}
		entriesMap[node] = parseStatsEntry(data)
	}
	for _, op := range s.queueStatsOps(gk, target) {
		entriesMap[op.Node] = parseStatsEntry(op.Data)
	}
	if st.stats == nil {
		st.stats = make(map[string]map[string]*statsEntry)
	}
	st.stats[target] = entriesMap
	var added int64
	for _, e := range entriesMap {
		added += e.size
	}
	st.addBytes(added)
	res := st.snapshotTargetEntriesLocked(target)
	st.mu.Unlock()
	groupIndex.enforceBudget(gk)
	return res, nil
}

func (st *groupState) snapshotTargetEntriesLocked(target string) []nodeEntry {
	targetMap := st.stats[target]
	if len(targetMap) == 0 {
		return nil
	}
	res := make([]nodeEntry, 0, len(targetMap))
	for node, entry := range targetMap {
		res = append(res, nodeEntry{node: node, entry: entry})
	}
	return res
}

func (s *Store) statsNodeExists(gk groupKey, target, node string) bool {
	st, err := s.ensureFullGroupStats(gk)
	if err != nil {
		return false
	}
	return st.statsNodeExists(target, node)
}

func clonePrefetchMap(pm *PrefetchMap) PrefetchMap {
	if pm == nil {
		return PrefetchMap{}
	}
	res := PrefetchMap{
		RefTCP:      pm.RefTCP,
		RefUDP:      pm.RefUDP,
		UpdatedTime: pm.UpdatedTime,
	}
	res.TCP.Nodes = append([]string(nil), pm.TCP.Nodes...)
	res.TCP.Weights = append([]float64(nil), pm.TCP.Weights...)
	res.UDP.Nodes = append([]string(nil), pm.UDP.Nodes...)
	res.UDP.Weights = append([]float64(nil), pm.UDP.Weights...)
	return res
}

// loadPrefetchCached returns the parsed prefetch map for a raw target inside a
// group. Results are cached in the group index; hits are O(1).
func (s *Store) loadPrefetchCached(gk groupKey, target string) (*PrefetchMap, bool) {
	if target == "" {
		return nil, false
	}
	st := groupIndex.get(gk)
	st.touch()
	st.mu.RLock()
	pm, cached := st.prefetch[target]
	st.mu.RUnlock()
	if cached && pm != nil {
		return pm, true
	}

	var data []byte
	key := FormatDBKey(KeyTypePrefetch, gk.config, gk.group, target)
	if op, ok := globalQueue.get(key); ok && op.Type == OpSavePrefetch {
		data = op.Data
	} else if d, err := s.DBViewGetItem(key); err == nil {
		data = d
	}

	var parsed *PrefetchMap
	if len(data) > 0 {
		var pm PrefetchMap
		if json.Unmarshal(data, &pm) == nil {
			parsed = &pm
		}
	}
	oversized := len(data) > int(groupIndex.maxEntryBytes)
	if oversized {
		// Do not cache extremely large single values; still return the value.
		return parsed, parsed != nil
	}
	if parsed == nil {
		return nil, false
	}
	st.mu.Lock()
	if existing, ok := st.prefetch[target]; ok && existing != nil {
		st.mu.Unlock()
		return existing, true
	}
	st.setPrefetchLocked(target, parsed, int64(len(data)))
	st.mu.Unlock()
	groupIndex.enforceBudget(gk)
	return parsed, true
}

// loadPrefetchByFullKey loads a prefetch entry addressed by its full DB key
// (used for ASN ref entries).
func (s *Store) loadPrefetchByFullKey(fullKey string) (*PrefetchMap, bool) {
	parts := strings.Split(fullKey, "/")
	// smart/prefetch/config/group/target
	if len(parts) < 5 || parts[0] != "smart" || parts[1] != KeyTypePrefetch {
		return nil, false
	}
	config := UnescapeKeySegment(parts[2])
	group := UnescapeKeySegment(parts[3])
	target := UnescapeKeySegment(strings.Join(parts[4:], "/"))
	return s.loadPrefetchCached(groupKey{config: config, group: group}, target)
}
