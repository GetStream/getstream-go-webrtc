package signalv2

import (
	"bufio"
	"bytes"
	"testing"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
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
		gotPID, gotQ, gotSpk, gotLvl := UnpackParticipantState(packed)
		if gotPID != (pid&maxParticipantID) || gotQ != (q&0x03) || gotSpk != speaking || gotLvl != (level&0x1f) {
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
		for i := 0; i+1 < len(ops) && i < 2*48; i += 2 {
			op := ops[i] % 6
			arg := ops[i+1]
			switch op {
			case 0: // single-chunk snapshot
				lastEpoch = uint32(arg%4) + 1
				lastVer = uint32(i) + 1
				s.Apply(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer,
					IsSnapshot:       true,
					ChunkIndex:       0,
					MoreChunks:       false,
					ParticipantCount: &signalv2pb.ParticipantCount{Total: 1},
					Participants:     []*signalv2pb.Participant{{ParticipantId: uint32(arg%5) + 1, UserId: "u", SessionId: "s"}},
				})
			case 1: // chunk 0 start
				lastEpoch = uint32(arg%4) + 1
				lastVer++
				s.Apply(&signalv2pb.CallState{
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
				s.Apply(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer,
					IsSnapshot: arg&1 != 0,
					ChunkIndex: 1,
					MoreChunks: false,
				})
			case 3: // delta update with PinList
				s.Apply(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer + 1,
					Pins:                  &signalv2pb.PinList{ParticipantIds: []uint32{uint32(arg%5) + 1}},
					RemovedParticipantIds: []uint32{uint32((arg + 1) % 5)},
				})
				lastVer++
			case 4: // malformed out-of-order chunk
				s.Apply(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer,
					ChunkIndex: uint32(arg%4) + 2,
				})
			case 5: // clear pins
				s.Apply(&signalv2pb.CallState{
					Epoch: lastEpoch, Version: lastVer + 1,
					Pins: &signalv2pb.PinList{},
				})
				lastVer++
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
	})
}
