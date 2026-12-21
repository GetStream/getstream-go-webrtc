package signalv2

import (
	"sync"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"google.golang.org/protobuf/proto"
)

const (
	maxPendingChunks       = 256
	maxTrackedParticipants = 10000
)

func cloneParticipantView(p ParticipantView) ParticipantView {
	if p.Tracks != nil {
		tracks := make([]*signalv2pb.Track, len(p.Tracks))
		for i, tr := range p.Tracks {
			if tr != nil {
				tracks[i] = proto.Clone(tr).(*signalv2pb.Track)
			}
		}
		p.Tracks = tracks
	}
	if p.Metadata != nil {
		p.Metadata = proto.Clone(p.Metadata).(*signalv2pb.ParticipantMetadata)
	}
	return p
}

// TrackRoute identifies the participant, track, and layer bound to an RTP or RTX SSRC.
type TrackRoute struct {
	ParticipantID uint32
	TrackID       uint32
	LayerIndex    uint32
	IsRTX         bool
}

// ParticipantView is an immutable materialized participant entry in CallSnapshot.
type ParticipantView struct {
	ParticipantID uint32
	Backstage     bool
	UserID        string
	SessionID     string
	Tracks        []*signalv2pb.Track
	Metadata      *signalv2pb.ParticipantMetadata
}

// CallSnapshot is an immutable materialized view of the call state.
type CallSnapshot struct {
	Epoch        uint32
	Version      uint32
	Truncated    bool
	Total        uint32
	Anonymous    uint32
	Pins         []uint32
	Participants []ParticipantView
}

// CallStateStore applies chunked CallState snapshots and deltas atomically.
type CallStateStore struct {
	mu sync.RWMutex

	epoch     uint32
	ver       uint32
	truncated bool
	total     uint32
	anonymous uint32
	pins      []uint32
	byID      map[uint32]ParticipantView
	bySSRC    map[uint32]TrackRoute

	// Partial multi-chunk accumulation buffer.
	hasPending  bool
	pendEpoch   uint32
	pendVer     uint32
	pendSnap    bool
	pendNextIdx uint32
	pendChunks  []*signalv2pb.CallState
}

// NewCallStateStore creates an empty CallStateStore.
func NewCallStateStore() *CallStateStore {
	return &CallStateStore{
		byID:   make(map[uint32]ParticipantView),
		bySSRC: make(map[uint32]TrackRoute),
	}
}

// Epoch returns the committed state_epoch.
func (s *CallStateStore) Epoch() uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epoch
}

// Version returns the committed state version.
func (s *CallStateStore) Version() uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ver
}

// ResolveSSRC maps an inbound RTP or RTX SSRC to its materialized track route.
func (s *CallStateStore) ResolveSSRC(ssrc uint32) (TrackRoute, bool) {
	if ssrc == 0 {
		return TrackRoute{}, false
	}
	s.mu.RLock()
	r, ok := s.bySSRC[ssrc]
	s.mu.RUnlock()
	return r, ok
}

// Participant looks up a participant by compact participant_id.
func (s *CallStateStore) Participant(id uint32) (ParticipantView, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.byID[id]
	if !ok {
		return ParticipantView{}, false
	}
	return cloneParticipantView(p), true
}

// ParticipantBySession looks up a participant by SFU sessionID.
func (s *CallStateStore) ParticipantBySession(sessionID string) (ParticipantView, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, p := range s.byID {
		if p.SessionID == sessionID {
			return cloneParticipantView(p), true
		}
	}
	return ParticipantView{}, false
}

// Snapshot returns a copy of the currently committed materialized call state.
func (s *CallStateStore) Snapshot() CallSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	parts := make([]ParticipantView, 0, len(s.byID))
	for _, p := range s.byID {
		parts = append(parts, cloneParticipantView(p))
	}
	var pins []uint32
	if len(s.pins) > 0 {
		pins = append([]uint32(nil), s.pins...)
	}
	return CallSnapshot{
		Epoch:        s.epoch,
		Version:      s.ver,
		Truncated:    s.truncated,
		Total:        s.total,
		Anonymous:    s.anonymous,
		Pins:         pins,
		Participants: parts,
	}
}

// Apply ingests one CallState frame. Returns (committed, epochChanged).
// Chunk sequences start at chunk_index == 0 (discarding any older partial
// buffer) and commit atomically when more_chunks == false.
func (s *CallStateStore) Apply(cs *signalv2pb.CallState) (committed bool, epochChanged bool) {
	if cs == nil || cs.Epoch == 0 {
		return false, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if cs.ChunkIndex == 0 {
		clear(s.pendChunks)
		s.hasPending = true
		s.pendEpoch = cs.Epoch
		s.pendVer = cs.Version
		s.pendSnap = cs.IsSnapshot
		s.pendNextIdx = 1
		s.pendChunks = append(s.pendChunks[:0], cs)
	} else {
		if !s.hasPending ||
			cs.Epoch != s.pendEpoch ||
			cs.Version != s.pendVer ||
			cs.IsSnapshot != s.pendSnap ||
			cs.ChunkIndex != s.pendNextIdx ||
			len(s.pendChunks) >= maxPendingChunks {
			s.clearPendingLocked()
			return false, false
		}
		s.pendNextIdx++
		s.pendChunks = append(s.pendChunks, cs)
	}
	if cs.MoreChunks {
		return false, false
	}

	chunks := s.pendChunks
	s.hasPending = false
	s.pendNextIdx = 0

	if s.epoch != 0 && cs.Epoch != s.epoch {
		epochChanged = true
	}
	if cs.IsSnapshot {
		s.byID = make(map[uint32]ParticipantView)
		s.pins = nil
		s.total = 0
		s.anonymous = 0
		s.truncated = false
	} else if epochChanged || (cs.Version != 0 && cs.Version <= s.ver) {
		// Stale delta or delta from a new epoch without snapshot: ignore.
		clear(chunks)
		s.pendChunks = chunks[:0]
		return false, epochChanged
	}

	s.epoch = cs.Epoch
	s.ver = cs.Version
	routesDirty := cs.IsSnapshot
	for _, ch := range chunks {
		if ch.Truncated {
			s.truncated = true
		}
		if ch.ParticipantCount != nil {
			s.total = ch.ParticipantCount.Total
			s.anonymous = ch.ParticipantCount.Anonymous
		}
		if ch.Pins != nil {
			if len(ch.Pins.ParticipantIds) == 0 {
				s.pins = nil
			} else {
				s.pins = append([]uint32(nil), ch.Pins.ParticipantIds...)
			}
		}
		for _, id := range ch.RemovedParticipantIds {
			if prev, ok := s.byID[id]; ok && len(prev.Tracks) > 0 {
				routesDirty = true
			}
			delete(s.byID, id)
		}
		for _, p := range ch.Participants {
			if p == nil || p.ParticipantId == 0 {
				continue
			}
			cur, exists := s.byID[p.ParticipantId]
			if !exists && len(s.byID) >= maxTrackedParticipants {
				s.truncated = true
				continue
			}
			if p.UserId != "" || !exists {
				if exists && len(cur.Tracks) > 0 {
					routesDirty = true
				}
				cur = ParticipantView{
					ParticipantID: p.ParticipantId,
					Backstage:     p.Backstage,
					UserID:        p.UserId,
					SessionID:     p.SessionId,
				}
			} else {
				cur.Backstage = p.Backstage
			}
			if p.Tracks != nil {
				routesDirty = true
				if len(p.Tracks.Tracks) == 0 {
					cur.Tracks = nil
				} else {
					tracks := make([]*signalv2pb.Track, len(p.Tracks.Tracks))
					for i, tr := range p.Tracks.Tracks {
						if tr != nil {
							tracks[i] = proto.Clone(tr).(*signalv2pb.Track)
						}
					}
					cur.Tracks = tracks
				}
			}
			if p.Metadata != nil {
				if isEmptyMetadata(p.Metadata) {
					cur.Metadata = nil
				} else {
					cur.Metadata = proto.Clone(p.Metadata).(*signalv2pb.ParticipantMetadata)
				}
			}
			s.byID[p.ParticipantId] = cur
		}
	}
	if routesDirty {
		s.rebuildSSRCIndexLocked()
	}
	clear(chunks)
	s.pendChunks = chunks[:0]
	return true, epochChanged
}

func (s *CallStateStore) rebuildSSRCIndexLocked() {
	clear(s.bySSRC)
	for _, p := range s.byID {
		for _, tr := range p.Tracks {
			if tr == nil || tr.TrackId == 0 {
				continue
			}
			for li, layer := range tr.Layers {
				if layer == nil {
					continue
				}
				if layer.Ssrc != 0 {
					s.bySSRC[layer.Ssrc] = TrackRoute{
						ParticipantID: p.ParticipantID,
						TrackID:       tr.TrackId,
						LayerIndex:    uint32(li),
					}
				}
				if layer.RtxSsrc != 0 {
					s.bySSRC[layer.RtxSsrc] = TrackRoute{
						ParticipantID: p.ParticipantID,
						TrackID:       tr.TrackId,
						LayerIndex:    uint32(li),
						IsRTX:         true,
					}
				}
			}
		}
	}
}

func isEmptyMetadata(m *signalv2pb.ParticipantMetadata) bool {
	return m.Name == "" && m.Image == "" && len(m.Roles) == 0 && len(m.Custom) == 0 && m.JoinedAtOffsetSeconds == 0
}

func (s *CallStateStore) clearPendingLocked() {
	s.hasPending = false
	s.pendNextIdx = 0
	clear(s.pendChunks)
	s.pendChunks = s.pendChunks[:0]
}
