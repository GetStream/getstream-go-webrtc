package signalv2

import (
	"cmp"
	"slices"
	"sync"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"google.golang.org/protobuf/proto"
)

const (
	maxPendingChunks       = 256
	maxTrackedParticipants = 10000
	maxTrackedReceivers    = 1024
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

// TrackRoute identifies the participant, track, and optional receiver slot or
// simulcast layer bound to an inbound RTP or RTX SSRC.
type TrackRoute struct {
	ParticipantID uint32
	TrackID       uint32
	ReceiverID    uint32
	LayerIndex    uint32
	IsRTX         bool
}

// InboundTrackView is a materialized subscriber downlink receiver binding.
type InboundTrackView struct {
	ReceiverID    uint32
	ParticipantID uint32
	TrackID       uint32
	Paused        bool
	SSRC          uint32
	RTXSSRC       uint32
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

	epoch        uint32
	ver          uint32
	truncated    bool
	total        uint32
	anonymous    uint32
	pins         []uint32
	byID         map[uint32]ParticipantView
	inboundEpoch uint32
	inbound      map[uint32]InboundTrackView
	bySSRC       map[uint32]TrackRoute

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
		byID:    make(map[uint32]ParticipantView),
		inbound: make(map[uint32]InboundTrackView),
		bySSRC:  make(map[uint32]TrackRoute),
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
// Per-subscriber InboundTracks bindings take precedence over CallState
// publisher SSRCs.
func (s *CallStateStore) ResolveSSRC(ssrc uint32) (TrackRoute, bool) {
	if ssrc == 0 {
		return TrackRoute{}, false
	}
	s.mu.RLock()
	r, ok := s.bySSRC[ssrc]
	s.mu.RUnlock()
	return r, ok
}

// InboundTrack looks up a downlink receiver slot binding by receiver_id.
func (s *CallStateStore) InboundTrack(receiverID uint32) (InboundTrackView, bool) {
	if receiverID == 0 {
		return InboundTrackView{}, false
	}
	s.mu.RLock()
	tr, ok := s.inbound[receiverID]
	s.mu.RUnlock()
	return tr, ok
}

// InboundTracks returns all active downlink receiver bindings sorted by receiver_id.
func (s *CallStateStore) InboundTracks() []InboundTrackView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.inbound) == 0 {
		return nil
	}
	out := make([]InboundTrackView, 0, len(s.inbound))
	for _, tr := range s.inbound {
		out = append(out, tr)
	}
	slices.SortFunc(out, func(a, b InboundTrackView) int {
		return cmp.Compare(a.ReceiverID, b.ReceiverID)
	})
	return out
}

// ApplyAttached atomically transitions the store on a new Attached event.
// When epoch is non-zero and differs from the committed epoch, all stale call
// state (participants, pins, counts, pending chunks, publisher and inbound
// routes) is cleared before applying upd.
func (s *CallStateStore) ApplyAttached(epoch uint32, upd *signalv2pb.InboundTracks) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	routesDirty := false
	if epoch != 0 && s.epoch != 0 && epoch != s.epoch {
		s.byID = make(map[uint32]ParticipantView)
		s.pins = nil
		s.total = 0
		s.anonymous = 0
		s.truncated = false
		s.ver = 0
		s.clearPendingLocked()
		clear(s.inbound)
		s.epoch = epoch
		s.inboundEpoch = epoch
		routesDirty = true
	} else if epoch != 0 {
		if s.inboundEpoch != 0 && epoch != s.inboundEpoch && len(s.inbound) > 0 {
			clear(s.inbound)
			routesDirty = true
		}
		if s.epoch == 0 {
			s.epoch = epoch
		}
		s.inboundEpoch = epoch
	}
	if s.applyInboundLocked(upd) {
		routesDirty = true
	}
	if routesDirty {
		s.rebuildSSRCIndexLocked()
	}
	return routesDirty
}

// ApplyInboundTracks applies a snapshot or incremental delta of downlink
// receiver bindings. If epoch is non-zero and differs from the previous inbound
// epoch, existing bindings are cleared before applying upd.
func (s *CallStateStore) ApplyInboundTracks(epoch uint32, upd *signalv2pb.InboundTracks) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	routesDirty := false
	if epoch != 0 && s.inboundEpoch != 0 && epoch != s.inboundEpoch {
		if len(s.inbound) > 0 {
			clear(s.inbound)
			routesDirty = true
		}
	}
	if epoch != 0 {
		s.inboundEpoch = epoch
	}
	if s.applyInboundLocked(upd) {
		routesDirty = true
	}
	if routesDirty {
		s.rebuildSSRCIndexLocked()
	}
	return routesDirty
}

func (s *CallStateStore) applyInboundLocked(upd *signalv2pb.InboundTracks) bool {
	if upd == nil {
		return false
	}
	routesDirty := false
	if upd.IsSnapshot {
		if len(s.inbound) > 0 {
			clear(s.inbound)
			routesDirty = true
		}
	}
	for _, id := range upd.RemovedReceiverIds {
		if _, ok := s.inbound[id]; ok {
			delete(s.inbound, id)
			routesDirty = true
		}
	}
	for _, tr := range upd.Tracks {
		if tr == nil || tr.ReceiverId == 0 {
			continue
		}
		if tr.ParticipantId == 0 || tr.TrackId == 0 {
			if _, ok := s.inbound[tr.ReceiverId]; ok {
				delete(s.inbound, tr.ReceiverId)
				routesDirty = true
			}
			continue
		}
		prev, exists := s.inbound[tr.ReceiverId]
		if !exists && len(s.inbound) >= maxTrackedReceivers {
			continue
		}
		next := InboundTrackView{
			ReceiverID:    tr.ReceiverId,
			ParticipantID: tr.ParticipantId,
			TrackID:       tr.TrackId,
			Paused:        tr.Paused,
			SSRC:          tr.Ssrc,
			RTXSSRC:       tr.RtxSsrc,
		}
		s.inbound[tr.ReceiverId] = next
		// Skip full SSRC index rebuild for redundant or pause-only updates.
		if !exists ||
			prev.ParticipantID != next.ParticipantID ||
			prev.TrackID != next.TrackID ||
			prev.SSRC != next.SSRC ||
			prev.RTXSSRC != next.RTXSSRC {
			routesDirty = true
		}
	}
	return routesDirty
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
	} else if epochChanged || (s.ver > 0 && cs.Version <= s.ver) {
		// Stale delta (including version=0 rollback) or delta from a new epoch without snapshot: ignore.
		clear(chunks)
		s.pendChunks = chunks[:0]
		return false, epochChanged
	}

	s.epoch = cs.Epoch
	s.ver = cs.Version
	routesDirty := cs.IsSnapshot
	if s.inboundEpoch != 0 && cs.Epoch != s.inboundEpoch {
		if len(s.inbound) > 0 {
			clear(s.inbound)
		}
		s.inboundEpoch = cs.Epoch
		routesDirty = true
	}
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
	setPubRoute := func(ssrc uint32, route TrackRoute) {
		if prev, exists := s.bySSRC[ssrc]; exists && prev.ParticipantID > route.ParticipantID {
			return
		}
		s.bySSRC[ssrc] = route
	}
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
					setPubRoute(layer.Ssrc, TrackRoute{
						ParticipantID: p.ParticipantID,
						TrackID:       tr.TrackId,
						LayerIndex:    uint32(li),
					})
				}
				if layer.RtxSsrc != 0 {
					setPubRoute(layer.RtxSsrc, TrackRoute{
						ParticipantID: p.ParticipantID,
						TrackID:       tr.TrackId,
						LayerIndex:    uint32(li),
						IsRTX:         true,
					})
				}
			}
		}
	}
	if len(s.inbound) == 0 {
		return
	}
	ids := make([]uint32, 0, len(s.inbound))
	for id := range s.inbound {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		tr := s.inbound[id]
		if tr.SSRC != 0 {
			s.bySSRC[tr.SSRC] = TrackRoute{
				ParticipantID: tr.ParticipantID,
				TrackID:       tr.TrackID,
				ReceiverID:    tr.ReceiverID,
			}
		}
		if tr.RTXSSRC != 0 {
			s.bySSRC[tr.RTXSSRC] = TrackRoute{
				ParticipantID: tr.ParticipantID,
				TrackID:       tr.TrackID,
				ReceiverID:    tr.ReceiverID,
				IsRTX:         true,
			}
		}
		if tr.SSRC == 0 || tr.RTXSSRC == 0 {
			if p, ok := s.byID[tr.ParticipantID]; ok {
				for _, pt := range p.Tracks {
					if pt == nil || pt.TrackId != tr.TrackID {
						continue
					}
					for li, layer := range pt.Layers {
						if layer == nil {
							continue
						}
						if tr.SSRC == 0 && layer.Ssrc != 0 {
							s.bySSRC[layer.Ssrc] = TrackRoute{
								ParticipantID: tr.ParticipantID,
								TrackID:       tr.TrackID,
								ReceiverID:    tr.ReceiverID,
								LayerIndex:    uint32(li),
							}
						}
						if tr.RTXSSRC == 0 && layer.RtxSsrc != 0 {
							s.bySSRC[layer.RtxSsrc] = TrackRoute{
								ParticipantID: tr.ParticipantID,
								TrackID:       tr.TrackID,
								ReceiverID:    tr.ReceiverID,
								LayerIndex:    uint32(li),
								IsRTX:         true,
							}
						}
					}
					break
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
