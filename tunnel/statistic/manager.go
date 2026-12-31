package statistic

import (
	"os"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/xsync"
	"github.com/metacubex/mihomo/component/memory"
)

var DefaultManager *Manager

func init() {
	DefaultManager = &Manager{
		uploadTemp:    atomic.NewInt64(0),
		downloadTemp:  atomic.NewInt64(0),
		uploadBlip:    atomic.NewInt64(0),
		downloadBlip:  atomic.NewInt64(0),
		uploadTotal:   atomic.NewInt64(0),
		downloadTotal: atomic.NewInt64(0),
		pid:           int32(os.Getpid()),
	}

	go DefaultManager.handle()
}

type smartConnKeys struct {
	mu     sync.Mutex
	target string
	asns   map[string]bool
}

type Manager struct {
	connections   xsync.Map[string, Tracker]
	smartTarget   xsync.Map[string, *xsync.Map[string, bool]]
	smartASN      xsync.Map[string, *xsync.Map[string, bool]]
	smartConnKeys xsync.Map[string, *smartConnKeys]
	uploadTemp    atomic.Int64
	downloadTemp  atomic.Int64
	uploadBlip    atomic.Int64
	downloadBlip  atomic.Int64
	uploadTotal   atomic.Int64
	downloadTotal atomic.Int64
	pid           int32
	memory        uint64
}

// NormalizeASNCode extracts the pure ASN code (e.g. "13335" from
// "13335 Cloudflare"). Empty and "unknown" values normalize to "".
func NormalizeASNCode(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.EqualFold(raw, "unknown") {
		return ""
	}
	if idx := strings.IndexByte(raw, ' '); idx >= 0 {
		raw = raw[:idx]
	}
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.EqualFold(raw, "unknown") {
		return ""
	}
	return raw
}

func (m *Manager) Join(c Tracker) {
	m.connections.Store(c.ID(), c)
	m.joinSmartTarget(c)
}

func (m *Manager) Leave(c Tracker) {
	m.connections.Delete(c.ID())
	m.leaveSmartTarget(c)
}

func (m *Manager) Get(id string) (c Tracker) {
	if value, ok := m.connections.Load(id); ok {
		c = value
	}
	return
}

func (m *Manager) Range(f func(c Tracker) bool) {
	m.connections.Range(func(key string, value Tracker) bool {
		return f(value)
	})
}

func (m *Manager) PushUploaded(size int64) {
	m.uploadTemp.Add(size)
	m.uploadTotal.Add(size)
}

func (m *Manager) PushDownloaded(size int64) {
	m.downloadTemp.Add(size)
	m.downloadTotal.Add(size)
}

func (m *Manager) Now() (up int64, down int64) {
	return m.uploadBlip.Load(), m.downloadBlip.Load()
}

func (m *Manager) Total() (up, down int64) {
	return m.uploadTotal.Load(), m.downloadTotal.Load()
}

func (m *Manager) Memory() uint64 {
	m.updateMemory()
	return m.memory
}

func (m *Manager) Snapshot() *Snapshot {
	var connections []*TrackerInfo
	m.Range(func(c Tracker) bool {
		connections = append(connections, c.Info())
		return true
	})
	return &Snapshot{
		UploadTotal:   m.uploadTotal.Load(),
		DownloadTotal: m.downloadTotal.Load(),
		Connections:   connections,
		Memory:        m.memory,
	}
}

func (m *Manager) updateMemory() {
	stat, err := memory.GetMemoryInfo(m.pid)
	if err != nil {
		return
	}
	m.memory = stat.RSS
}

func (m *Manager) ResetStatistic() {
	m.uploadTemp.Store(0)
	m.uploadBlip.Store(0)
	m.uploadTotal.Store(0)
	m.downloadTemp.Store(0)
	m.downloadBlip.Store(0)
	m.downloadTotal.Store(0)
}

func (m *Manager) handle() {
	ticker := time.NewTicker(time.Second)

	for range ticker.C {
		m.uploadBlip.Store(m.uploadTemp.Swap(0))
		m.downloadBlip.Store(m.downloadTemp.Swap(0))
	}
}

type Snapshot struct {
	DownloadTotal int64          `json:"downloadTotal"`
	UploadTotal   int64          `json:"uploadTotal"`
	Connections   []*TrackerInfo `json:"connections"`
	Memory        uint64         `json:"memory"`
}

func (m *Manager) ensureConnKeys(id string) *smartConnKeys {
	if value, ok := m.smartConnKeys.Load(id); ok {
		return value
	}
	keys := &smartConnKeys{asns: make(map[string]bool)}
	value, _ := m.smartConnKeys.LoadOrStore(id, keys)
	return value
}

func (m *Manager) addIndex(index *xsync.Map[string, *xsync.Map[string, bool]], key, id string) {
	result, ok := index.Load(key)
	if !ok {
		result, _ = index.LoadOrStore(key, xsync.NewMap[string, bool]())
	}
	result.Store(id, true)
}

func (m *Manager) removeIndex(index *xsync.Map[string, *xsync.Map[string, bool]], key, id string) {
	index.Compute(key, func(result *xsync.Map[string, bool], loaded bool) (*xsync.Map[string, bool], xsync.ComputeOp) {
		if !loaded || result == nil {
			return result, xsync.CancelOp
		}
		result.Delete(id)
		if result.Size() == 0 {
			return result, xsync.DeleteOp
		}
		return result, xsync.UpdateOp
	})
}

func (m *Manager) joinSmartTarget(c Tracker) {
	info := c.Info()
	if info == nil || info.Metadata == nil {
		return
	}
	meta := info.Metadata
	target := meta.GetSmartTarget()
	asn := NormalizeASNCode(meta.GetDstIPASN())
	if target == "" && asn == "" {
		return
	}
	id := c.ID()
	ck := m.ensureConnKeys(id)
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if target != "" {
		ck.target = target
		m.addIndex(&m.smartTarget, target, id)
	}
	if asn != "" {
		if ck.asns == nil {
			ck.asns = make(map[string]bool)
		}
		ck.asns[asn] = true
		m.addIndex(&m.smartASN, asn, id)
	}
}

func (m *Manager) leaveSmartTarget(c Tracker) {
	id := c.ID()
	var ck *smartConnKeys
	if value, ok := m.smartConnKeys.LoadAndDelete(id); ok {
		ck = value
	}

	if ck != nil {
		ck.mu.Lock()
		if ck.target != "" {
			m.removeIndex(&m.smartTarget, ck.target, id)
			ck.target = ""
		}
		for asn := range ck.asns {
			m.removeIndex(&m.smartASN, asn, id)
		}
		ck.asns = nil
		ck.mu.Unlock()
		return
	}

	// Fallback when no join bookkeeping exists: clean up using the metadata
	// snapshot.
	info := c.Info()
	if info == nil || info.Metadata == nil {
		return
	}
	meta := info.Metadata
	if target := meta.GetSmartTarget(); target != "" {
		m.removeIndex(&m.smartTarget, target, id)
	}
	if asn := NormalizeASNCode(meta.GetDstIPASN()); asn != "" {
		m.removeIndex(&m.smartASN, asn, id)
	}
}

// IndexSmartASN adds a connection to the ASN index when the ASN becomes
// available after Join (e.g. delayed DNS/ASN resolution). It is idempotent.
func (m *Manager) IndexSmartASN(id, rawASN string) {
	asn := NormalizeASNCode(rawASN)
	if asn == "" || id == "" {
		return
	}
	ck := m.ensureConnKeys(id)
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if ck.asns == nil {
		ck.asns = make(map[string]bool)
	}
	if ck.asns[asn] {
		return
	}
	ck.asns[asn] = true
	m.addIndex(&m.smartASN, asn, id)
}

// GetSmartTargetIDs returns connection IDs associated with the target and/or
// the pure ASN code. Both full ("13335 Cloudflare") and pure ("13335") ASN
// inputs are accepted.
func (m *Manager) GetSmartTargetIDs(target, asn string) map[string]bool {
	targetIDs := make(map[string]bool)

	if target != "" {
		if result, ok := m.smartTarget.Load(target); ok {
			result.Range(func(id string, _ bool) bool {
				targetIDs[id] = true
				return true
			})
		}
	}

	if pureASN := NormalizeASNCode(asn); pureASN != "" {
		if result, ok := m.smartASN.Load(pureASN); ok {
			result.Range(func(id string, _ bool) bool {
				targetIDs[id] = true
				return true
			})
		}
	}

	return targetIDs
}
