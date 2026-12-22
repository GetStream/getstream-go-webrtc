package signalv2

import (
	"bufio"
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
)

func FuzzWireAndActivity(f *testing.F) {
	f.Add([]byte{0x02, 0x08, 0x01}, uint32(1), uint8(3), true, uint8(31))
	f.Add([]byte{}, uint32(0), uint8(0), false, uint8(0))
	f.Add([]byte{0xff, 0xff, 0xff}, uint32((1<<24)-1), uint8(2), true, uint8(15))
	f.Fuzz(func(t *testing.T, data []byte, pid uint32, q uint8, speaking bool, level uint8) {
		_, _ = ReadVarintFrame(bufio.NewReader(bytes.NewReader(data)), nil)
		_, _ = UnmarshalRequest(data)
		_, _ = UnmarshalEvent(data)

		packed := PackParticipantState(pid, q, speaking, level)
		if pid > maxParticipantID {
			if packed != 0 {
				t.Fatalf("expected out-of-range pid %d rejected with 0, got %#x", pid, packed)
			}
			return
		}
		gotPID, gotQ, gotSpk, gotLvl := UnpackParticipantState(packed)
		if gotPID != pid || gotQ != (q&0x03) || gotSpk != speaking || gotLvl != (level&0x1f) {
			t.Fatalf("activity round-trip mismatch: got (%d,%d,%v,%d)", gotPID, gotQ, gotSpk, gotLvl)
		}
	})
}

func FuzzCallStateStore(f *testing.F) {
	f.Add([]byte{0, 1, 1, 0, 1, 2, 1, 3, 2, 1, 4, 2, 5, 1})
	f.Add([]byte{0, 0, 0, 1, 0, 2, 2, 2, 3, 2, 4, 2})
	f.Fuzz(func(t *testing.T, ops []byte) {
		s := NewCallStateStore()
		var lastEpoch, lastVer uint32
		hasSnapByEpoch := make(map[uint32]bool)
		for i := 0; i+1 < len(ops) && i < 2*48; i += 2 {
			op := ops[i] % 8
			arg := ops[i+1]
			prevEpoch := s.Epoch()
			prevVer := s.Version()
			switch op {
			case 0: // single-chunk snapshot
				lastEpoch = uint32(arg%4) + 1
				lastVer = uint32(i) + 1
				res, _ := s.ApplyWithResult(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer,
					IsSnapshot:       true,
					ChunkIndex:       0,
					MoreChunks:       false,
					ParticipantCount: &signalv2pb.ParticipantCount{Total: 1},
					Participants:     []*signalv2pb.Participant{{ParticipantId: uint32(arg%5) + 1, UserId: "u", SessionId: "s"}},
				})
				if res == ApplyCommitted {
					hasSnapByEpoch[lastEpoch] = true
				}
			case 1: // chunk 0 start
				lastEpoch = uint32(arg%4) + 1
				lastVer++
				s.ApplyWithResult(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer,
					IsSnapshot: arg&1 != 0,
					ChunkIndex: 0,
					MoreChunks: true,
					Participants: []*signalv2pb.Participant{{
						ParticipantId: uint32(arg%5) + 1,
						UserId:        "u",
						Tracks:        &signalv2pb.TrackList{},
					}},
				})
			case 2: // chunk 1 finish
				res, _ := s.ApplyWithResult(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer,
					IsSnapshot: arg&1 != 0,
					ChunkIndex: 1,
					MoreChunks: false,
				})
				if res == ApplyCommitted && arg&1 != 0 {
					hasSnapByEpoch[lastEpoch] = true
				}
			case 3: // delta update with PinList
				res, _ := s.ApplyWithResult(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer + 1,
					Pins:                  &signalv2pb.PinList{ParticipantIds: []uint32{uint32(arg%5) + 1}},
					RemovedParticipantIds: []uint32{uint32((arg + 1) % 5)},
				})
				if res == ApplyCommitted && !hasSnapByEpoch[s.Epoch()] {
					t.Fatalf("delta committed without baseline snapshot in epoch %d", s.Epoch())
				}
				lastVer++
			case 4: // malformed out-of-order chunk
				s.ApplyWithResult(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer,
					ChunkIndex: uint32(arg%4) + 2,
				})
			case 5: // clear pins
				s.ApplyWithResult(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer + 1,
					Pins: &signalv2pb.PinList{},
				})
				lastVer++
			case 6: // attempted same-epoch snapshot rollback
				if prevEpoch != 0 && prevVer > 1 {
					res, _ := s.ApplyWithResult(&signalv2pb.CallState{
						Epoch: prevEpoch, Version: prevVer - 1, IsSnapshot: true,
					})
					if res == ApplyCommitted {
						t.Fatalf("same-epoch snapshot rolled back version from %d to %d", prevVer, prevVer-1)
					}
				}
			case 7: // ApplyAttached with possibly new epoch
				ep := uint32(arg%4) + 1
				s.ApplyAttachedSession(ep, "sess-"+string(rune('a'+(arg%3))), nil)
				if ep != prevEpoch {
					hasSnapByEpoch[ep] = false
				}
			}
			curEpoch := s.Epoch()
			curVer := s.Version()
			if curEpoch == prevEpoch && prevVer > 0 && curVer < prevVer {
				t.Fatalf("same-epoch version rolled back: epoch=%d %d -> %d", curEpoch, prevVer, curVer)
			}
			snap := s.Snapshot()
			seen := make(map[uint32]bool, len(snap.Participants))
			for _, p := range snap.Participants {
				if p.ParticipantID == 0 {
					t.Fatal("participant_id 0 committed")
				}
				if seen[p.ParticipantID] {
					t.Fatalf("duplicate participant_id %d", p.ParticipantID)
				}
				seen[p.ParticipantID] = true
			}
		}
	})
}

type fuzzListener struct {
	NopListener
	mu           sync.Mutex
	closed       bool
	closedCount  int
	afterClose   bool
	eventHistory []string
}

func (l *fuzzListener) OnAttached(AttachedInfo) {
	l.mu.Lock()
	if l.closed {
		l.afterClose = true
	}
	l.eventHistory = append(l.eventHistory, "attached")
	l.mu.Unlock()
}

func (l *fuzzListener) OnSessionUpdate(*signalv2pb.SessionUpdate) {
	l.mu.Lock()
	if l.closed {
		l.afterClose = true
	}
	l.eventHistory = append(l.eventHistory, "session_update")
	l.mu.Unlock()
}

func (l *fuzzListener) OnStateChanged(CallSnapshot) {
	l.mu.Lock()
	if l.closed {
		l.afterClose = true
	}
	l.eventHistory = append(l.eventHistory, "state")
	l.mu.Unlock()
}

func (l *fuzzListener) OnClosed(signalv2pb.CloseCode) {
	l.mu.Lock()
	l.closed = true
	l.closedCount++
	l.eventHistory = append(l.eventHistory, "closed")
	l.mu.Unlock()
}

func FuzzClientStateMachine(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 2, 4, 5, 5, 0, 1, 2})
	f.Fuzz(func(t *testing.T, ops []byte) {
		state := StateIdle
		for _, b := range ops {
			next := ClientState(b % 6)
			wasClosed := state == StateClosed
			ok := validClientTransition(state, next)
			if wasClosed && ok {
				t.Fatalf("allowed transition out of StateClosed to %s", next)
			}
			if ok {
				state = next
			}
		}

		// Drive an actual Client with deterministic mock links and assert invariants.
		var mu sync.Mutex
		var activeSrv *pipeFrameConn
		lis := &fuzzListener{}
		cli := NewClient(ClientConfig{
			URL:              "sfu-a",
			Tokens:           staticToken("jwt"),
			Listener:         lis,
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       10 * time.Millisecond,
			MaxRetries:       2,
			Connector: funcConnector(func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
				c, s := newPipePair()
				mu.Lock()
				activeSrv = s
				mu.Unlock()
				go func() {
					b, err := s.ReadFrame(ctx, nil)
					if err != nil {
						return
					}
					if _, err := UnmarshalRequest(b); err != nil {
						return
					}
					raw, err := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_Attached{
						Attached: &signalv2pb.Attached{
							SessionId: "s1", ResumeToken: []byte("r1"),
							SelfParticipantId: 1, Epoch: 1, StateVersion: 1,
						},
					}})
					if err == nil {
						_ = s.WriteFrame(ctx, raw)
					}
				}()
				return c, nil, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		_ = cli.Join(ctx)
		for i, b := range ops {
			if i >= 16 {
				break
			}
			switch b % 4 {
			case 0: // duplicate Join must fail once no longer idle
				if cli.State() != StateIdle && cli.Join(ctx) == nil {
					t.Fatal("duplicate public Join succeeded")
				}
			case 1: // push snapshot
				mu.Lock()
				s := activeSrv
				mu.Unlock()
				if s != nil {
					raw, _ := MarshalFrame(&signalv2pb.SfuEvent{Payload: &signalv2pb.SfuEvent_CallState{
						CallState: &signalv2pb.CallState{Epoch: 1, Version: uint32(i + 2), IsSnapshot: true},
					}})
					_ = s.WriteFrame(ctx, raw)
				}
			case 2: // Leave
				_ = cli.Leave(ctx, nil)
			case 3: // Publish small track
				_ = cli.Publish(ctx, []*signalv2pb.Track{{TrackId: uint32(i + 1)}})
			}
		}
		_ = cli.Leave(ctx, nil)
		lis.mu.Lock()
		defer lis.mu.Unlock()
		if lis.afterClose {
			t.Fatalf("reliable callback fired after OnClosed: %v", lis.eventHistory)
		}
		if lis.closedCount != 1 {
			t.Fatalf("expected OnClosed exactly once, got %d (%v)", lis.closedCount, lis.eventHistory)
		}
	})
}
