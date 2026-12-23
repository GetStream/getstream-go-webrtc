package piccolo

import (
	"cmp"
	"slices"
	"sync"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"google.golang.org/protobuf/proto"
)

const (
	maxPendingChunks       = 256
	maxPendingBytes        = 2 << 20 // 2 MiB aggregate pending chunk budget
	maxTrackedParticipants = 10000
	maxTrackedReceivers    = 1024
	maxParticipantTracks   = 32
	maxTrackEncodings      = 16
	maxTrackLayers         = 8
	maxMetadataRoles       = 64
	maxMetadataCustomBytes = 4096
	maxPins                = 256
)

// ApplyResult distinguishes incomplete, committed, rejected, and resync-needed outcomes.
type ApplyResult uint8

const (
	ApplyIncomplete ApplyResult = iota
	ApplyCommitted
	ApplyRejected
	ApplyResyncNeeded
)

func cloneParticipantView(p ParticipantView) ParticipantView {
	if p.Tracks != nil {
		tracks := make([]*piccolopb.Track, len(p.Tracks))
		for i, tr := range p.Tracks {
			if tr != nil {
				tracks[i] = proto.Clone(tr).(*piccolopb.Track)
			}
		}
		p.Tracks = tracks
	}
	if p.Metadata != nil {
		p.Metadata = proto.Clone(p.Metadata).(*piccolopb.ParticipantMetadata)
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

// ResolvedMediaRoute is the zero-allocation resolved inbound media route
// including negotiated track type, codec, and RTP payload classification
// (primary / RTX / RED).
type ResolvedMediaRoute struct {
	ParticipantID uint32
	TrackID       uint32
	ReceiverID    uint32
	LayerIndex    uint32
	IsRTX         bool
	IsRED         bool
	TrackType     piccolopb.TrackType
	Codec         piccolopb.CodecId
	PayloadType   uint8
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
	Tracks        []*piccolopb.Track
	Metadata      *piccolopb.ParticipantMetadata
	hasTrackList  bool
}

// CallSnapshot is an immutable point-in-time materialized view of the call state.
// Participants share immutable protobuf records via copy-on-write and must not
// be mutated by callers.
type CallSnapshot struct {
	Epoch        uint32
	Version      uint32
	Truncated    bool
	Total        uint32
	Anonymous    uint32
	Pins         []uint32
	Participants []ParticipantView
}

// CallStateDelta describes the atomic O(Δ) change produced by a committed CallState.
// Participants contain only entries added or updated in this commit (immutable COW
// records). Callers must not mutate the returned slices or protobuf pointers.
type CallStateDelta struct {
	Epoch        uint32
	Version      uint32
	IsSnapshot   bool
	Truncated    bool
	Total        uint32
	Anonymous    uint32
	PinsChanged  bool
	Pins         []uint32
	Participants []ParticipantView
	RemovedIDs   []uint32
}

// CallStateStore applies chunked CallState snapshots and deltas atomically.
type CallStateStore struct {
	mu sync.RWMutex

	epoch        uint32
	ver          uint32
	hasSnapshot  bool
	needsResync  bool
	sessionID    string
	truncated    bool
	total        uint32
	anonymous    uint32
	pins         []uint32
	byID         map[uint32]ParticipantView
	bySession    map[string]uint32
	inboundEpoch uint32
	inbound      map[uint32]InboundTrackView
	bySSRC       map[uint32]TrackRoute

	// Copy-on-write cached immutable snapshot, patched incrementally for small deltas.
	snapDirty    bool
	snapRebuild  bool
	pinsDirty    bool
	snapDirtyIDs []uint32
	snapIdx      map[uint32]int
	snapCache    CallSnapshot

	// Partial multi-chunk accumulation buffer.
	hasPending  bool
	pendEpoch   uint32
	pendVer     uint32
	pendSnap    bool
	pendNextIdx uint32
	pendBytes   int
	pendChunks  []*piccolopb.CallState
}

// NewCallStateStore creates an empty CallStateStore.
func NewCallStateStore() *CallStateStore {
	return &CallStateStore{
		byID:        make(map[uint32]ParticipantView),
		bySession:   make(map[string]uint32),
		inbound:     make(map[uint32]InboundTrackView),
		bySSRC:      make(map[uint32]TrackRoute),
		snapDirty:   true,
		snapRebuild: true,
	}
}

// Cursor returns the committed (state_epoch, state_version) atomically.
// Returns (0, 0) when no complete snapshot has been committed for the current
// epoch or when resynchronization is required.
func (s *CallStateStore) Cursor() (epoch, version uint32) {
	s.mu.RLock()
	if s.hasSnapshot && !s.needsResync {
		epoch, version = s.epoch, s.ver
	}
	s.mu.RUnlock()
	return epoch, version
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

func (s *CallStateStore) stateMeta() (epoch uint32, hasSnapshot, needsResync bool) {
	s.mu.RLock()
	epoch, hasSnapshot, needsResync = s.epoch, s.hasSnapshot, s.needsResync
	s.mu.RUnlock()
	return epoch, hasSnapshot, needsResync
}

func (s *CallStateStore) inboundEmpty() bool {
	s.mu.RLock()
	empty := len(s.inbound) == 0
	s.mu.RUnlock()
	return empty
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

// ResolveSSRCMedia maps an inbound (ssrc, payloadType) pair to its full media
// route classification (participant, track, receiver slot, codec, RTX/RED) with
// zero heap allocations.
//
// When the track advertises explicit encodings, payloadType must match one of
// payload_type (with PT 0 permitted only for PCMU), rtx_payload_type, or
// red_payload_type. For Audio tracks with no explicit encodings, canonical SFU
// Opus payload types (96 and 111) are accepted. If InboundTracks arrived before
// the CallState snapshot, canonical audio PTs (96 and 111) are permitted with
// TrackType Unspecified so 1-RTT audio is not dropped during migration.
func (s *CallStateStore) ResolveSSRCMedia(ssrc uint32, payloadType uint8) (ResolvedMediaRoute, bool) {
	if ssrc == 0 {
		return ResolvedMediaRoute{}, false
	}
	s.mu.RLock()
	r, ok := resolveMediaFromMaps(s.bySSRC, s.byID, ssrc, payloadType)
	s.mu.RUnlock()
	return r, ok
}

type routeSnapshot struct {
	bySSRC map[uint32]TrackRoute
	byID   map[uint32]ParticipantView
}

func (s *CallStateStore) snapshotRoutes() routeSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.bySSRC) == 0 {
		return routeSnapshot{}
	}
	bySSRC := make(map[uint32]TrackRoute, len(s.bySSRC))
	byID := make(map[uint32]ParticipantView, len(s.bySSRC))
	for ssrc, r := range s.bySSRC {
		bySSRC[ssrc] = r
		if p, ok := s.byID[r.ParticipantID]; ok {
			byID[r.ParticipantID] = p
		}
	}
	return routeSnapshot{bySSRC: bySSRC, byID: byID}
}

func (rs routeSnapshot) resolveSSRC(ssrc uint32) (TrackRoute, bool) {
	if ssrc == 0 || len(rs.bySSRC) == 0 {
		return TrackRoute{}, false
	}
	r, ok := rs.bySSRC[ssrc]
	return r, ok
}

func (rs routeSnapshot) resolveMedia(ssrc uint32, payloadType uint8) (ResolvedMediaRoute, bool) {
	if ssrc == 0 || len(rs.bySSRC) == 0 {
		return ResolvedMediaRoute{}, false
	}
	return resolveMediaFromMaps(rs.bySSRC, rs.byID, ssrc, payloadType)
}

func resolveMediaFromMaps(bySSRC map[uint32]TrackRoute, byID map[uint32]ParticipantView, ssrc uint32, payloadType uint8) (ResolvedMediaRoute, bool) {
	route, ok := bySSRC[ssrc]
	if !ok {
		return ResolvedMediaRoute{}, false
	}
	var track *piccolopb.Track
	if p, hasP := byID[route.ParticipantID]; hasP {
		for _, tr := range p.Tracks {
			if tr != nil && tr.TrackId == route.TrackID {
				track = tr
				break
			}
		}
	}
	if track == nil {
		if route.ReceiverID != 0 && (payloadType == 96 || payloadType == 111) {
			return ResolvedMediaRoute{
				ParticipantID: route.ParticipantID,
				TrackID:       route.TrackID,
				ReceiverID:    route.ReceiverID,
				LayerIndex:    route.LayerIndex,
				IsRTX:         route.IsRTX,
				TrackType:     piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED,
				Codec:         piccolopb.CodecId_CODEC_ID_OPUS,
				PayloadType:   payloadType,
			}, true
		}
		return ResolvedMediaRoute{}, false
	}
	if len(track.Encodings) > 0 {
		pt32 := uint32(payloadType)
		for _, enc := range track.Encodings {
			if enc == nil {
				continue
			}
			if (enc.PayloadType != 0 || enc.Codec == piccolopb.CodecId_CODEC_ID_PCMU) && pt32 == enc.PayloadType {
				return ResolvedMediaRoute{
					ParticipantID: route.ParticipantID,
					TrackID:       route.TrackID,
					ReceiverID:    route.ReceiverID,
					LayerIndex:    route.LayerIndex,
					TrackType:     track.TrackType,
					Codec:         enc.Codec,
					PayloadType:   payloadType,
				}, true
			}
			if enc.RtxPayloadType != 0 && pt32 == enc.RtxPayloadType {
				return ResolvedMediaRoute{
					ParticipantID: route.ParticipantID,
					TrackID:       route.TrackID,
					ReceiverID:    route.ReceiverID,
					LayerIndex:    route.LayerIndex,
					IsRTX:         true,
					TrackType:     track.TrackType,
					Codec:         enc.Codec,
					PayloadType:   payloadType,
				}, true
			}
			if enc.RedPayloadType != 0 && pt32 == enc.RedPayloadType {
				return ResolvedMediaRoute{
					ParticipantID: route.ParticipantID,
					TrackID:       route.TrackID,
					ReceiverID:    route.ReceiverID,
					LayerIndex:    route.LayerIndex,
					IsRTX:         route.IsRTX,
					IsRED:         true,
					TrackType:     track.TrackType,
					Codec:         enc.Codec,
					PayloadType:   payloadType,
				}, true
			}
		}
		return ResolvedMediaRoute{}, false
	}
	if track.TrackType == piccolopb.TrackType_TRACK_TYPE_AUDIO {
		if payloadType == 96 || payloadType == 111 {
			return ResolvedMediaRoute{
				ParticipantID: route.ParticipantID,
				TrackID:       route.TrackID,
				ReceiverID:    route.ReceiverID,
				LayerIndex:    route.LayerIndex,
				IsRTX:         route.IsRTX,
				TrackType:     piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Codec:         piccolopb.CodecId_CODEC_ID_OPUS,
				PayloadType:   payloadType,
			}, true
		}
		return ResolvedMediaRoute{}, false
	}
	return ResolvedMediaRoute{
		ParticipantID: route.ParticipantID,
		TrackID:       route.TrackID,
		ReceiverID:    route.ReceiverID,
		LayerIndex:    route.LayerIndex,
		IsRTX:         route.IsRTX,
		TrackType:     track.TrackType,
		Codec:         piccolopb.CodecId_CODEC_ID_UNSPECIFIED,
		PayloadType:   payloadType,
	}, true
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

// HasInboundTrack reports whether a downlink receiver binding currently exists
// for the given (participantID, trackID).
func (s *CallStateStore) HasInboundTrack(participantID, trackID uint32) bool {
	if participantID == 0 || trackID == 0 {
		return false
	}
	s.mu.RLock()
	for _, tr := range s.inbound {
		if tr.ParticipantID == participantID && tr.TrackID == trackID {
			s.mu.RUnlock()
			return true
		}
	}
	s.mu.RUnlock()
	return false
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

// MarkResyncNeeded forces subsequent deltas to be rejected until a fresh
// complete snapshot commits (e.g., after pre-attachment staging overflow).
func (s *CallStateStore) MarkResyncNeeded() {
	s.mu.Lock()
	s.clearPendingLocked()
	s.needsResync = true
	s.mu.Unlock()
}

// ApplyAttached atomically transitions the store on a new Attached event.
// Pending chunks are always cleared. When epoch is non-zero and differs from
// the committed epoch, all stale call state is cleared before applying upd.
func (s *CallStateStore) ApplyAttached(epoch uint32, upd *piccolopb.InboundTracks) bool {
	return s.ApplyAttachedSession(epoch, "", upd)
}

// ApplyAttachedSession atomically transitions the store on a new Attached event,
// also wiping inbound receiver bindings when sessionID changes within the same epoch.
func (s *CallStateStore) ApplyAttachedSession(epoch uint32, sessionID string, upd *piccolopb.InboundTracks) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearPendingLocked()
	routesDirty := false
	epochChanged := epoch != 0 && s.epoch != 0 && epoch != s.epoch
	sessionChanged := sessionID != "" && s.sessionID != "" && sessionID != s.sessionID
	if epochChanged {
		s.byID = make(map[uint32]ParticipantView)
		s.bySession = make(map[string]uint32)
		s.pins = nil
		s.total = 0
		s.anonymous = 0
		s.truncated = false
		s.ver = 0
		s.hasSnapshot = false
		s.needsResync = false
		clear(s.inbound)
		s.epoch = epoch
		s.inboundEpoch = epoch
		s.snapDirty = true
		s.snapRebuild = true
		s.pinsDirty = true
		s.snapDirtyIDs = s.snapDirtyIDs[:0]
		routesDirty = true
	} else {
		if sessionChanged {
			if len(s.inbound) > 0 {
				clear(s.inbound)
				routesDirty = true
			}
		}
		if epoch != 0 {
			if s.inboundEpoch != 0 && epoch != s.inboundEpoch && len(s.inbound) > 0 {
				clear(s.inbound)
				routesDirty = true
			}
			if s.epoch == 0 {
				s.epoch = epoch
				s.snapDirty = true
			}
			s.inboundEpoch = epoch
		}
	}
	if sessionID != "" {
		s.sessionID = sessionID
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
func (s *CallStateStore) ApplyInboundTracks(epoch uint32, upd *piccolopb.InboundTracks) bool {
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

func (s *CallStateStore) applyInboundLocked(upd *piccolopb.InboundTracks) bool {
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

// ParticipantBySession looks up a participant by SFU sessionID in O(1).
func (s *CallStateStore) ParticipantBySession(sessionID string) (ParticipantView, bool) {
	if sessionID == "" {
		return ParticipantView{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.bySession[sessionID]
	if !ok {
		return ParticipantView{}, false
	}
	p, ok := s.byID[id]
	if !ok || p.SessionID != sessionID {
		return ParticipantView{}, false
	}
	return cloneParticipantView(p), true
}

// ForEachParticipant iterates over an immutable snapshot of committed
// ParticipantView records without holding any lock during fn, so callbacks may
// safely call store readers (including Snapshot). Returning false stops early.
// Callers must not mutate the view.
func (s *CallStateStore) ForEachParticipant(fn func(ParticipantView) bool) {
	if fn == nil {
		return
	}
	snap := s.Snapshot()
	for _, p := range snap.Participants {
		if !fn(p) {
			break
		}
	}
}

// Snapshot returns an immutable copy-on-write view of the currently committed
// call state. Repeated reads with no intervening write perform zero allocations;
// reads after a small delta copy the cached slice and patch only modified entries
// without iterating the map or cloning participant protobuf records. Callers must
// not mutate the returned slice or protobuf pointers.
func (s *CallStateStore) Snapshot() CallSnapshot {
	s.mu.RLock()
	if !s.snapDirty {
		snap := s.snapCache
		s.mu.RUnlock()
		return snap
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.snapDirty {
		return s.snapCache
	}
	var parts []ParticipantView
	if s.snapRebuild || s.snapIdx == nil {
		if len(s.byID) > 0 {
			parts = make([]ParticipantView, 0, len(s.byID))
			idx := make(map[uint32]int, len(s.byID))
			for id, p := range s.byID {
				idx[id] = len(parts)
				parts = append(parts, p)
			}
			s.snapIdx = idx
		} else {
			s.snapIdx = nil
		}
		s.snapRebuild = false
		s.snapDirtyIDs = s.snapDirtyIDs[:0]
	} else if len(s.snapDirtyIDs) == 0 {
		// Pins-only or count-only delta: reuse immutable participant slice without copying.
		parts = s.snapCache.Participants
	} else {
		old := s.snapCache.Participants
		parts = make([]ParticipantView, len(old), len(old)+len(s.snapDirtyIDs))
		copy(parts, old)
		for _, id := range s.snapDirtyIDs {
			p, ok := s.byID[id]
			if !ok {
				continue
			}
			if idx, exists := s.snapIdx[id]; exists {
				parts[idx] = p
			} else {
				s.snapIdx[id] = len(parts)
				parts = append(parts, p)
			}
		}
		s.snapDirtyIDs = s.snapDirtyIDs[:0]
	}
	pins := s.snapCache.Pins
	if s.pinsDirty {
		if len(s.pins) > 0 {
			pins = append([]uint32(nil), s.pins...)
		} else {
			pins = nil
		}
		s.pinsDirty = false
	}
	s.snapCache = CallSnapshot{
		Epoch:        s.epoch,
		Version:      s.ver,
		Truncated:    s.truncated,
		Total:        s.total,
		Anonymous:    s.anonymous,
		Pins:         pins,
		Participants: parts,
	}
	s.snapDirty = false
	return s.snapCache
}

// Apply ingests one CallState frame. Returns (committed, epochChanged).
// Chunk sequences start at chunk_index == 0 (discarding any older partial
// buffer) and commit atomically when more_chunks == false.
func (s *CallStateStore) Apply(cs *piccolopb.CallState) (committed bool, epochChanged bool) {
	res, changed, _ := s.apply(cs, false)
	return res == ApplyCommitted, changed
}

// ApplyWithResult ingests one CallState frame and distinguishes incomplete,
// committed, rejected, and resync-needed outcomes.
func (s *CallStateStore) ApplyWithResult(cs *piccolopb.CallState) (ApplyResult, bool) {
	res, changed, _ := s.apply(cs, false)
	return res, changed
}

// ApplyWithDelta ingests one CallState frame and, when committed, returns the
// O(Δ) CallStateDelta containing only added/updated/removed participants and metadata.
func (s *CallStateStore) ApplyWithDelta(cs *piccolopb.CallState) (ApplyResult, bool, CallStateDelta) {
	return s.apply(cs, true)
}

func (s *CallStateStore) apply(cs *piccolopb.CallState, wantDelta bool) (ApplyResult, bool, CallStateDelta) {
	if cs == nil || cs.Epoch == 0 {
		return ApplyRejected, false, CallStateDelta{}
	}
	chunkBytes := cs.SizeVT()
	s.mu.Lock()
	defer s.mu.Unlock()

	var singleChunk [1]*piccolopb.CallState
	var chunks []*piccolopb.CallState
	if cs.ChunkIndex == 0 {
		s.clearPendingLocked()
		if chunkBytes > maxPendingBytes {
			s.needsResync = true
			return ApplyResyncNeeded, false, CallStateDelta{}
		}
		if cs.MoreChunks {
			cloned := proto.Clone(cs).(*piccolopb.CallState)
			s.hasPending = true
			s.pendEpoch = cs.Epoch
			s.pendVer = cs.Version
			s.pendSnap = cs.IsSnapshot
			s.pendNextIdx = 1
			s.pendBytes = chunkBytes
			s.pendChunks = append(s.pendChunks[:0], cloned)
			return ApplyIncomplete, false, CallStateDelta{}
		}
		singleChunk[0] = cs
		chunks = singleChunk[:]
	} else {
		if !s.hasPending ||
			cs.Epoch != s.pendEpoch ||
			cs.Version != s.pendVer ||
			cs.IsSnapshot != s.pendSnap ||
			cs.ChunkIndex != s.pendNextIdx ||
			len(s.pendChunks) >= maxPendingChunks ||
			s.pendBytes+chunkBytes > maxPendingBytes {
			s.clearPendingLocked()
			s.needsResync = true
			return ApplyResyncNeeded, false, CallStateDelta{}
		}
		if cs.MoreChunks {
			cloned := proto.Clone(cs).(*piccolopb.CallState)
			s.pendNextIdx++
			s.pendBytes += chunkBytes
			s.pendChunks = append(s.pendChunks, cloned)
			return ApplyIncomplete, false, CallStateDelta{}
		}
		chunks = append(s.pendChunks, cs)
		s.hasPending = false
		s.pendNextIdx = 0
		s.pendBytes = 0
		defer func() {
			clear(chunks)
			s.pendChunks = chunks[:0]
		}()
	}

	epochChanged := s.epoch != 0 && cs.Epoch != s.epoch
	if cs.IsSnapshot {
		// Reject lower-version snapshots in the same epoch; preserve == for view updates.
		if !epochChanged && s.hasSnapshot && cs.Version < s.ver {
			return ApplyRejected, false, CallStateDelta{}
		}
		s.byID = make(map[uint32]ParticipantView)
		s.bySession = make(map[string]uint32)
		s.pins = nil
		s.total = 0
		s.anonymous = 0
		s.truncated = false
		s.hasSnapshot = true
		s.needsResync = false
		s.snapRebuild = true
		s.pinsDirty = true
		s.snapDirtyIDs = s.snapDirtyIDs[:0]
	} else {
		if epochChanged {
			// Delta from a new epoch without a fresh snapshot: wait for snapshot.
			s.needsResync = true
			return ApplyResyncNeeded, true, CallStateDelta{}
		}
		if !s.hasSnapshot || s.needsResync {
			return ApplyResyncNeeded, false, CallStateDelta{}
		}
		if cs.Version <= s.ver {
			// Stale delta (including version=0 rollback): ignore.
			return ApplyRejected, false, CallStateDelta{}
		}
	}

	s.epoch = cs.Epoch
	s.ver = cs.Version
	s.snapDirty = true
	routesDirty := cs.IsSnapshot
	if s.inboundEpoch != 0 && cs.Epoch != s.inboundEpoch {
		if len(s.inbound) > 0 {
			clear(s.inbound)
		}
		s.inboundEpoch = cs.Epoch
		routesDirty = true
	}

	var delta CallStateDelta
	var deltaIdx map[uint32]int
	if wantDelta {
		delta.Epoch = cs.Epoch
		delta.Version = cs.Version
		delta.IsSnapshot = cs.IsSnapshot
		if cs.IsSnapshot {
			// A snapshot replaces pins unconditionally, including clearing when Pins is omitted.
			delta.PinsChanged = true
		}
	}
	const maxSmallDirtyIDs = 64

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
				ids := ch.Pins.ParticipantIds
				if len(ids) > maxPins {
					ids = ids[:maxPins]
					s.truncated = true
				}
				s.pins = append([]uint32(nil), ids...)
			}
			s.pinsDirty = true
			if wantDelta {
				delta.PinsChanged = true
				delta.Pins = s.pins
			}
		}
		for _, id := range ch.RemovedParticipantIds {
			if id == 0 {
				continue
			}
			if prev, ok := s.byID[id]; ok {
				if len(prev.Tracks) > 0 {
					routesDirty = true
				}
				if prev.SessionID != "" && s.bySession[prev.SessionID] == id {
					delete(s.bySession, prev.SessionID)
				}
				delete(s.byID, id)
				s.snapRebuild = true
				s.snapDirtyIDs = s.snapDirtyIDs[:0]
				if wantDelta {
					delta.RemovedIDs = append(delta.RemovedIDs, id)
				}
			}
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
			oldSessionID := cur.SessionID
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
				cur.hasTrackList = true
				routesDirty = true
				if len(p.Tracks.Tracks) == 0 {
					cur.Tracks = nil
				} else {
					inTracks := p.Tracks.Tracks
					if len(inTracks) > maxParticipantTracks {
						inTracks = inTracks[:maxParticipantTracks]
						s.truncated = true
					}
					tracks := make([]*piccolopb.Track, len(inTracks))
					for i, tr := range inTracks {
						if tr != nil {
							cp := &piccolopb.Track{
								TrackId:   tr.TrackId,
								TrackType: tr.TrackType,
								Muted:     tr.Muted,
								Paused:    tr.Paused,
							}
							if len(tr.Encodings) > 0 {
								inEnc := tr.Encodings
								if len(inEnc) > maxTrackEncodings {
									inEnc = inEnc[:maxTrackEncodings]
									s.truncated = true
								}
								encs := make([]*piccolopb.Encoding, len(inEnc))
								for j, enc := range inEnc {
									if enc != nil {
										encs[j] = proto.Clone(enc).(*piccolopb.Encoding)
									}
								}
								cp.Encodings = encs
							}
							if len(tr.Layers) > 0 {
								inLayers := tr.Layers
								if len(inLayers) > maxTrackLayers {
									inLayers = inLayers[:maxTrackLayers]
									s.truncated = true
								}
								layers := make([]*piccolopb.Layer, len(inLayers))
								for j, l := range inLayers {
									if l != nil {
										layers[j] = proto.Clone(l).(*piccolopb.Layer)
									}
								}
								cp.Layers = layers
							}
							tracks[i] = cp
						}
					}
					cur.Tracks = tracks
				}
			}
			if p.Metadata != nil {
				if isEmptyMetadata(p.Metadata) {
					cur.Metadata = nil
				} else {
					cp := &piccolopb.ParticipantMetadata{
						Name:                  p.Metadata.Name,
						Image:                 p.Metadata.Image,
						JoinedAtOffsetSeconds: p.Metadata.JoinedAtOffsetSeconds,
					}
					if len(p.Metadata.Roles) > 0 {
						inRoles := p.Metadata.Roles
						if len(inRoles) > maxMetadataRoles {
							inRoles = inRoles[:maxMetadataRoles]
							s.truncated = true
						}
						roles := make([]string, len(inRoles))
						copy(roles, inRoles)
						cp.Roles = roles
					}
					if len(p.Metadata.Custom) > 0 {
						if len(p.Metadata.Custom) > maxMetadataCustomBytes {
							s.truncated = true
						} else {
							custom := make([]byte, len(p.Metadata.Custom))
							copy(custom, p.Metadata.Custom)
							cp.Custom = custom
						}
					}
					cur.Metadata = cp
				}
			}
			s.byID[p.ParticipantId] = cur
			if oldSessionID != "" && oldSessionID != cur.SessionID && s.bySession[oldSessionID] == p.ParticipantId {
				delete(s.bySession, oldSessionID)
			}
			if cur.SessionID != "" {
				s.bySession[cur.SessionID] = p.ParticipantId
			}
			if !s.snapRebuild {
				if len(s.snapDirtyIDs) >= maxSmallDirtyIDs {
					s.snapRebuild = true
					s.snapDirtyIDs = s.snapDirtyIDs[:0]
				} else {
					s.snapDirtyIDs = append(s.snapDirtyIDs, p.ParticipantId)
				}
			}
			if wantDelta {
				if deltaIdx != nil {
					if idx, seen := deltaIdx[p.ParticipantId]; seen {
						delta.Participants[idx] = cur
						continue
					}
				} else if len(delta.Participants) > 0 {
					found := false
					for i := range delta.Participants {
						if delta.Participants[i].ParticipantID == p.ParticipantId {
							delta.Participants[i] = cur
							found = true
							break
						}
					}
					if found {
						continue
					}
					if len(delta.Participants) >= 8 {
						deltaIdx = make(map[uint32]int, len(delta.Participants)*2)
						for i := range delta.Participants {
							deltaIdx[delta.Participants[i].ParticipantID] = i
						}
					}
				}
				if deltaIdx != nil {
					deltaIdx[p.ParticipantId] = len(delta.Participants)
				}
				delta.Participants = append(delta.Participants, cur)
			}
		}
	}
	if wantDelta {
		// Coalesce same-commit upsert+remove against final membership.
		if len(delta.RemovedIDs) > 0 && len(delta.Participants) > 0 {
			n := 0
			for _, pv := range delta.Participants {
				if _, ok := s.byID[pv.ParticipantID]; ok {
					delta.Participants[n] = pv
					n++
				}
			}
			delta.Participants = delta.Participants[:n]
			m := 0
			for _, id := range delta.RemovedIDs {
				if _, ok := s.byID[id]; !ok {
					delta.RemovedIDs[m] = id
					m++
				}
			}
			delta.RemovedIDs = delta.RemovedIDs[:m]
		}
		delta.Truncated = s.truncated
		delta.Total = s.total
		delta.Anonymous = s.anonymous
	}
	if routesDirty {
		s.rebuildSSRCIndexLocked()
	}
	return ApplyCommitted, epochChanged, delta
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
	// Deterministic winner comparison preserving receiver-over-publisher precedence
	// (ReceiverID > 0 always beats publisher ReceiverID == 0; highest ReceiverID wins ties)
	// without allocating or sorting a temporary ID slice.
	setInboundRoute := func(ssrc uint32, route TrackRoute) {
		if prev, exists := s.bySSRC[ssrc]; exists && prev.ReceiverID > route.ReceiverID {
			return
		}
		s.bySSRC[ssrc] = route
	}
	for _, tr := range s.inbound {
		if tr.SSRC != 0 {
			setInboundRoute(tr.SSRC, TrackRoute{
				ParticipantID: tr.ParticipantID,
				TrackID:       tr.TrackID,
				ReceiverID:    tr.ReceiverID,
			})
		}
		if tr.RTXSSRC != 0 {
			setInboundRoute(tr.RTXSSRC, TrackRoute{
				ParticipantID: tr.ParticipantID,
				TrackID:       tr.TrackID,
				ReceiverID:    tr.ReceiverID,
				IsRTX:         true,
			})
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
							setInboundRoute(layer.Ssrc, TrackRoute{
								ParticipantID: tr.ParticipantID,
								TrackID:       tr.TrackID,
								ReceiverID:    tr.ReceiverID,
								LayerIndex:    uint32(li),
							})
						}
						if tr.RTXSSRC == 0 && layer.RtxSsrc != 0 {
							setInboundRoute(layer.RtxSsrc, TrackRoute{
								ParticipantID: tr.ParticipantID,
								TrackID:       tr.TrackID,
								ReceiverID:    tr.ReceiverID,
								LayerIndex:    uint32(li),
								IsRTX:         true,
							})
						}
					}
					break
				}
			}
		}
	}
}

func isEmptyMetadata(m *piccolopb.ParticipantMetadata) bool {
	return m.Name == "" && m.Image == "" && len(m.Roles) == 0 && len(m.Custom) == 0 && m.JoinedAtOffsetSeconds == 0
}

func (s *CallStateStore) clearPendingLocked() {
	s.hasPending = false
	s.pendNextIdx = 0
	s.pendBytes = 0
	clear(s.pendChunks)
	s.pendChunks = s.pendChunks[:0]
}
