package rtc

import (
	"strings"
	"sync/atomic"

	sfu_models "github.com/GetStream/protocol/protobuf/video/sfu/models"
	"github.com/thesyncim/skipset"
)

// anonymousUserID is the user ID the coordinator assigns to anonymous
// participants; they are counted separately from named ones.
const anonymousUserID = "!anon"

type ParticipantStore struct {
	pByID          *skipset.SkipSet[*Participant]
	pByTrackPrefix *skipset.SkipSet[*Participant]
	Total          atomic.Int32
	Anonymous      atomic.Int32
}

func NewParticipantStore(call *Call, callState *sfu_models.CallState) *ParticipantStore {
	s := &ParticipantStore{
		pByID: skipset.New[*Participant](func(a, b *Participant) bool {
			if a.UserID != b.UserID {
				return a.UserID < b.UserID
			}
			return a.SessionID < b.SessionID
		}),
		pByTrackPrefix: skipset.New[*Participant](func(a, b *Participant) bool {
			return a.TrackLookupPrefix < b.TrackLookupPrefix
		}),
	}
	// Read the call state through the generated getters: protobuf has no
	// required fields, so a join response that omits the call state or the
	// counts is a message this client has to survive, not crash on.
	for _, p := range callState.GetParticipants() {
		pp := NewParticipant(call, p)
		s.Set(pp)
	}
	s.Total.Store(int32(callState.GetParticipantCount().GetTotal()))
	s.Anonymous.Store(int32(callState.GetParticipantCount().GetAnonymous()))
	return s
}

func (s *ParticipantStore) LookupParticipantByTrack(streamID string) (*Participant, sfu_models.TrackType) {
	parts := strings.Split(streamID, ":")
	if len(parts) < 2 {
		return nil, 0
	}
	p := s.GetByTrackPrefix(parts[0])
	if p == nil {
		return nil, 0
	}
	return p, sfu_models.TrackType(sfu_models.TrackType_value[parts[1]])
}

func (s *ParticipantStore) GetByID(id ParticipantID) *Participant {
	p, _ := s.pByID.Load(&Participant{ParticipantID: id})
	return p
}

func (s *ParticipantStore) GetByTrackPrefix(prefix string) *Participant {
	p, _ := s.pByTrackPrefix.Load(&Participant{TrackLookupPrefix: prefix})
	return p
}

func (s *ParticipantStore) Set(p *Participant) {
	existing, exists := s.pByID.Load(p)
	if exists && existing.TrackLookupPrefix != "" && existing.TrackLookupPrefix != p.TrackLookupPrefix {
		s.pByTrackPrefix.Remove(existing)
	}
	s.pByID.Set(p)
	if p.TrackLookupPrefix != "" {
		s.pByTrackPrefix.Set(p)
	}
	if !exists {
		s.Total.Add(1)
		if p.UserID == anonymousUserID {
			s.Anonymous.Add(1)
		}
	}
}

func (s *ParticipantStore) Remove(p *Participant) {
	existing, exists := s.pByID.Load(p)
	if !exists {
		if p.TrackLookupPrefix != "" {
			s.pByTrackPrefix.Remove(p)
		}
		return
	}
	s.pByID.Remove(existing)
	if existing.TrackLookupPrefix != "" {
		s.pByTrackPrefix.Remove(existing)
	}
	s.Total.Add(-1)
	if existing.UserID == anonymousUserID {
		s.Anonymous.Add(-1)
	}
}
