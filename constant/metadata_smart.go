package constant

import (
	"net/netip"
	"sync"
)

// metadataSmartState holds the connection-level Smart related fields. It is
// shared between Metadata copies created by Pure() (which represent the same
// connection) and is copied independently by Clone() (which represents a new
// connection/packet).
type metadataSmartState struct {
	mu sync.RWMutex

	uuid                string
	originalHost        string
	dstIPASN            string
	smartTarget         string
	smartDistribution   string
	smartCandidateCount int
	smartBlock          string

	decMu     sync.Mutex
	decisions map[string]any
}

// StatsMetadata is an immutable snapshot of the metadata fields required by
// the asynchronous statistics pipeline. Worker goroutines only ever touch this
// snapshot, never the shared Metadata instance.
type StatsMetadata struct {
	UUID                string
	Host                string
	OriginalHost        string
	DstIPASN            string
	SmartTarget         string
	SmartDistribution   string
	SmartCandidateCount int
	SmartBlock          string
	DstIP               netip.Addr
	DstPort             uint16
	NetWork             NetWork
	DstGeoIP            []string
	SniffHost           string
}

var metadataSmartInitMu sync.Mutex

func newMetadataSmartState(m *Metadata) *metadataSmartState {
	return &metadataSmartState{
		uuid:                m.UUID,
		originalHost:        m.Host,
		dstIPASN:            m.DstIPASN,
		smartTarget:         m.SmartTarget,
		smartDistribution:   m.SmartDistribution,
		smartCandidateCount: m.SmartCandidateCount,
		smartBlock:          m.SmartBlock,
	}
}

func (m *Metadata) smartState() *metadataSmartState {
	metadataSmartInitMu.Lock()
	s := m.smart
	if s == nil {
		s = newMetadataSmartState(m)
		m.smart = s
	}
	metadataSmartInitMu.Unlock()
	return s
}

func (s *metadataSmartState) clone() *metadataSmartState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &metadataSmartState{
		uuid:                s.uuid,
		originalHost:        s.originalHost,
		dstIPASN:            s.dstIPASN,
		smartTarget:         s.smartTarget,
		smartDistribution:   s.smartDistribution,
		smartCandidateCount: s.smartCandidateCount,
		smartBlock:          s.smartBlock,
	}
}

func (m *Metadata) GetUUID() string {
	if m == nil {
		return ""
	}
	s := m.smartState()
	s.mu.RLock()
	v := s.uuid
	s.mu.RUnlock()
	return v
}

func (m *Metadata) SetUUID(value string) {
	if m == nil {
		return
	}
	s := m.smartState()
	s.mu.Lock()
	s.uuid = value
	s.mu.Unlock()
}

func (m *Metadata) GetDstIPASN() string {
	if m == nil {
		return ""
	}
	s := m.smartState()
	s.mu.RLock()
	v := s.dstIPASN
	s.mu.RUnlock()
	return v
}

func (m *Metadata) SetDstIPASN(value string) {
	if m == nil {
		return
	}
	s := m.smartState()
	s.mu.Lock()
	s.dstIPASN = value
	s.mu.Unlock()
}

func (m *Metadata) GetSmartTarget() string {
	if m == nil {
		return ""
	}
	s := m.smartState()
	s.mu.RLock()
	v := s.smartTarget
	s.mu.RUnlock()
	return v
}

func (m *Metadata) SetSmartTarget(value string) {
	if m == nil {
		return
	}
	s := m.smartState()
	s.mu.Lock()
	s.smartTarget = value
	s.mu.Unlock()
}

func (m *Metadata) GetSmartDistribution() string {
	if m == nil {
		return ""
	}
	s := m.smartState()
	s.mu.RLock()
	v := s.smartDistribution
	s.mu.RUnlock()
	return v
}

func (m *Metadata) SetSmartDistribution(value string) {
	if m == nil {
		return
	}
	s := m.smartState()
	s.mu.Lock()
	s.smartDistribution = value
	s.mu.Unlock()
}

func (m *Metadata) GetSmartCandidateCount() int {
	if m == nil {
		return 0
	}
	s := m.smartState()
	s.mu.RLock()
	v := s.smartCandidateCount
	s.mu.RUnlock()
	return v
}

func (m *Metadata) SetSmartCandidateCount(value int) {
	if m == nil {
		return
	}
	s := m.smartState()
	s.mu.Lock()
	s.smartCandidateCount = value
	s.mu.Unlock()
}

// GetSmartBlock returns SmartBlock in a concurrency-safe way.
func (m *Metadata) GetSmartBlock() string {
	if m == nil {
		return ""
	}
	s := m.smartState()
	s.mu.RLock()
	v := s.smartBlock
	s.mu.RUnlock()
	return v
}

// SetSmartBlock updates SmartBlock in a concurrency-safe way. SmartBlock may be
// modified from API handlers while connection snapshots are being serialized.
func (m *Metadata) SetSmartBlock(value string) {
	if m == nil {
		return
	}
	s := m.smartState()
	s.mu.Lock()
	s.smartBlock = value
	s.mu.Unlock()
}

// OriginalHost returns the real domain of the connection even when Host was
// cleared on a Pure() copy used for dialing.
func (m *Metadata) OriginalHost() string {
	if m == nil {
		return ""
	}
	s := m.smartState()
	s.mu.RLock()
	v := s.originalHost
	s.mu.RUnlock()
	if v != "" {
		return v
	}
	return m.Host
}

// DoDecision computes and remembers a per-connection selection decision. The
// callback is only executed once per key; subsequent calls (retries, repeated
// dials of the same connection) receive the stored result.
func (m *Metadata) DoDecision(key string, fn func() any) any {
	if m == nil {
		return fn()
	}
	s := m.smartState()
	s.decMu.Lock()
	defer s.decMu.Unlock()
	if s.decisions == nil {
		s.decisions = make(map[string]any)
	}
	if v, ok := s.decisions[key]; ok {
		return v
	}
	v := fn()
	s.decisions[key] = v
	return v
}

// SnapshotForStats returns an immutable snapshot of the fields required by the
// statistics pipeline.
func (m *Metadata) SnapshotForStats() StatsMetadata {
	if m == nil {
		return StatsMetadata{}
	}
	s := m.smartState()
	s.mu.RLock()
	snap := StatsMetadata{
		UUID:                s.uuid,
		OriginalHost:        s.originalHost,
		DstIPASN:            s.dstIPASN,
		SmartTarget:         s.smartTarget,
		SmartDistribution:   s.smartDistribution,
		SmartCandidateCount: s.smartCandidateCount,
		SmartBlock:          s.smartBlock,
		DstIP:               m.DstIP,
		DstPort:             m.DstPort,
		NetWork:             m.NetWork,
		DstGeoIP:            m.DstGeoIP,
		SniffHost:           m.SniffHost,
	}
	host := m.Host
	s.mu.RUnlock()
	if host != "" {
		snap.Host = host
	}
	if snap.OriginalHost == "" {
		snap.OriginalHost = snap.Host
	} else if snap.Host == "" {
		snap.Host = snap.OriginalHost
	}
	return snap
}

// ToMetadata rebuilds a private Metadata instance from the snapshot. It is used
// by workers that still need the legacy Metadata shape (e.g. model features)
// without touching the shared connection metadata.
func (s StatsMetadata) ToMetadata() *Metadata {
	m := &Metadata{
		NetWork:   s.NetWork,
		SrcGeoIP:  nil,
		DstGeoIP:  s.DstGeoIP,
		DstIP:     s.DstIP,
		DstPort:   s.DstPort,
		SniffHost: s.SniffHost,
		Host:      s.OriginalHost,
	}
	if m.Host == "" {
		m.Host = s.Host
	}
	if s.OriginalHost != "" {
		m.smart = &metadataSmartState{
			uuid:                s.UUID,
			originalHost:        s.OriginalHost,
			dstIPASN:            s.DstIPASN,
			smartTarget:         s.SmartTarget,
			smartDistribution:   s.SmartDistribution,
			smartCandidateCount: s.SmartCandidateCount,
			smartBlock:          s.SmartBlock,
		}
		m.SmartTarget = s.SmartTarget
		m.SmartDistribution = s.SmartDistribution
		m.SmartCandidateCount = s.SmartCandidateCount
		m.SmartBlock = s.SmartBlock
		m.UUID = s.UUID
		m.DstIPASN = s.DstIPASN
	} else {
		m.smart = &metadataSmartState{
			uuid:                s.UUID,
			dstIPASN:            s.DstIPASN,
			smartTarget:         s.SmartTarget,
			smartDistribution:   s.SmartDistribution,
			smartCandidateCount: s.SmartCandidateCount,
			smartBlock:          s.SmartBlock,
		}
		m.SmartTarget = s.SmartTarget
		m.SmartDistribution = s.SmartDistribution
		m.SmartCandidateCount = s.SmartCandidateCount
		m.SmartBlock = s.SmartBlock
		m.UUID = s.UUID
		m.DstIPASN = s.DstIPASN
	}
	return m
}
