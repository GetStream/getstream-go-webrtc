package signalv2

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
)

const (
	// MaxCustomEventName bounds CustomEvent.name in bytes (non-empty UTF-8, no NUL).
	MaxCustomEventName = 64
	// MaxCustomEventSingleData bounds a single-frame reliable CustomEvent payload on Stream 0 (16 KiB).
	MaxCustomEventSingleData = 16 * 1024
	// MaxTunnelCustomEventChunkData bounds one chunk payload when chunking over TCP/WSS (4 KiB).
	MaxTunnelCustomEventChunkData = 4 * 1024
	// MaxCustomEventData bounds one complete reliable CustomEvent payload (256 KiB).
	MaxCustomEventData = 256 * 1024
	// MaxUnreliableCustomEventData bounds one unreliable (FlowEphemeral) CustomEvent payload.
	MaxUnreliableCustomEventData = 1100
	// MaxCustomEventChunks bounds the number of chunks allowed for a single msg_id on TCP/WSS.
	MaxCustomEventChunks = 64
	// MaxInflightCustomEvents bounds concurrent active reassemblies per link.
	MaxInflightCustomEvents = 4
	// MaxInflightCustomEventBytes bounds total buffered bytes across active reassemblies per link.
	MaxInflightCustomEventBytes = 512 * 1024
	// MaxUniStreamMessageBytes bounds one serialized SfuRequest/SfuEvent sent on a QUIC uni-stream.
	MaxUniStreamMessageBytes = MaxCustomEventData + 256
	// MaxIncomingUniStreams bounds concurrent inbound QUIC unidirectional streams per connection.
	MaxIncomingUniStreams = 16
	// UniStreamReadTimeout bounds reading or writing one QUIC unidirectional CustomEvent stream.
	UniStreamReadTimeout = 10 * time.Second
	// InternalEventPrefix reserves "sys.*" event names for SFU <-> SDK internal use.
	InternalEventPrefix = "sys."
)

// ErrCustomEventAssembly indicates an invalid, overflowing, or out-of-order chunk.
var ErrCustomEventAssembly = errors.New("signalv2: invalid custom event chunk")

// IsInternalEventName reports whether name uses the reserved "sys." internal namespace.
func IsInternalEventName(name string) bool {
	return strings.HasPrefix(name, InternalEventPrefix)
}

func validateEventName(name string) error {
	if len(name) == 0 || len(name) > MaxCustomEventName || !utf8.ValidString(name) || strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: invalid custom event name", ErrInvalid)
	}
	return nil
}

// ValidateCustomEvent validates full (reassembled) CustomEvent name and data bounds.
// Allows reserved "sys.*" names (use ValidateClientCustomEvent for client-originated events).
func ValidateCustomEvent(name string, data []byte, reliable bool) error {
	if err := validateEventName(name); err != nil {
		return err
	}
	maxData := MaxUnreliableCustomEventData
	if reliable {
		maxData = MaxCustomEventData
	}
	if len(data) > maxData {
		return fmt.Errorf("%w: custom event data size %d exceeds %d", ErrInvalid, len(data), maxData)
	}
	return nil
}

// ValidateClientCustomEvent validates a client-originated CustomEvent, rejecting reserved "sys.*" names.
func ValidateClientCustomEvent(name string, data []byte, reliable bool) error {
	if err := ValidateCustomEvent(name, data, reliable); err != nil {
		return err
	}
	if IsInternalEventName(name) {
		return fmt.Errorf("%w: event name prefix %q is reserved", ErrInvalid, InternalEventPrefix)
	}
	return nil
}

// IsSingleFrameCustomEvent reports whether ev carries no chunking metadata.
func IsSingleFrameCustomEvent(ev *signalv2pb.CustomEvent) bool {
	return ev != nil && ev.MsgId == 0 && ev.ChunkIndex == 0 && !ev.MoreChunks
}

// SplitCustomEvent encodes (name, data) into one wire frame (msg_id=0, zero overhead)
// when len(data) <= MaxCustomEventSingleData, or contiguous <= chunkSize chunks with a
// non-zero msg_id obtained from nextMsgID. When chunkSize <= 0 or > MaxTunnelCustomEventChunkData,
// MaxTunnelCustomEventChunkData (4 KiB) is used.
func SplitCustomEvent(name string, data []byte, chunkSize int, nextMsgID func() uint32) ([]*signalv2pb.CustomEvent, error) {
	if err := ValidateCustomEvent(name, data, true); err != nil {
		return nil, err
	}
	if len(data) <= MaxCustomEventSingleData {
		return []*signalv2pb.CustomEvent{{Name: name, Data: data}}, nil
	}
	if chunkSize <= 0 || chunkSize > MaxTunnelCustomEventChunkData {
		chunkSize = MaxTunnelCustomEventChunkData
	}
	if nextMsgID == nil {
		return nil, fmt.Errorf("%w: missing message id generator for chunked event", ErrInvalid)
	}
	id := nextMsgID()
	if id == 0 {
		id = nextMsgID()
	}
	if id == 0 {
		return nil, fmt.Errorf("%w: invalid zero custom event msg_id", ErrInvalid)
	}
	numChunks := (len(data) + chunkSize - 1) / chunkSize
	if numChunks > MaxCustomEventChunks {
		return nil, fmt.Errorf("%w: custom event chunk count %d exceeds %d", ErrInvalid, numChunks, MaxCustomEventChunks)
	}
	out := make([]*signalv2pb.CustomEvent, numChunks)
	for i := range numChunks {
		start := i * chunkSize
		end := min(start+chunkSize, len(data))
		ev := &signalv2pb.CustomEvent{
			Data:       data[start:end],
			MsgId:      id,
			ChunkIndex: uint32(i),
			MoreChunks: i < numChunks-1,
		}
		if i == 0 {
			ev.Name = name
		}
		out[i] = ev
	}
	return out, nil
}

type inflightCustomEvent struct {
	name      string
	data      []byte
	nextIndex uint32
}

// CustomEventAssembler reassembles chunked reliable CustomEvent frames per link
// with strict ordering, count, and memory caps. Safe for concurrent Push/Reset.
type CustomEventAssembler struct {
	mu            sync.Mutex
	maxTotalBytes int
	rejectSys     bool
	inflight      map[uint32]*inflightCustomEvent
	inflightBytes int
}

// NewCustomEventAssembler creates a per-link assembler capped at maxTotalBytes
// (defaults to MaxCustomEventData when <= 0 or > MaxCustomEventData).
// When rejectSys is true, reserved "sys.*" names are rejected on ingress.
func NewCustomEventAssembler(maxTotalBytes int, rejectSys bool) *CustomEventAssembler {
	if maxTotalBytes <= 0 || maxTotalBytes > MaxCustomEventData {
		maxTotalBytes = MaxCustomEventData
	}
	return &CustomEventAssembler{
		maxTotalBytes: maxTotalBytes,
		rejectSys:     rejectSys,
	}
}

// Reset discards all incomplete reassemblies (call on link close, handover, or reconnect).
func (a *CustomEventAssembler) Reset() {
	if a == nil {
		return
	}
	a.mu.Lock()
	clear(a.inflight)
	a.inflightBytes = 0
	a.mu.Unlock()
}

// Push feeds one reliable wire CustomEvent frame. Returns the completed event once
// the final chunk arrives, (nil, nil) when buffered awaiting more chunks, or an error
// when the frame violates protocol or budget invariants (dropping that msg_id).
func (a *CustomEventAssembler) Push(ev *signalv2pb.CustomEvent) (*signalv2pb.CustomEvent, error) {
	if a == nil || ev == nil {
		return nil, ErrCustomEventAssembly
	}
	// Single-frame fast path (zero overhead, no reassembly state).
	if ev.MsgId == 0 {
		if ev.ChunkIndex != 0 || ev.MoreChunks || len(ev.Data) > MaxCustomEventSingleData {
			return nil, ErrCustomEventAssembly
		}
		if err := validateEventName(ev.Name); err != nil {
			return nil, err
		}
		if a.rejectSys && IsInternalEventName(ev.Name) {
			return nil, ErrCustomEventAssembly
		}
		if len(ev.Data) > a.maxTotalBytes {
			return nil, ErrCustomEventAssembly
		}
		return &signalv2pb.CustomEvent{Name: ev.Name, Data: ev.Data}, nil
	}

	if len(ev.Data) > MaxTunnelCustomEventChunkData {
		a.dropIfActive(ev.MsgId)
		return nil, ErrCustomEventAssembly
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if ev.ChunkIndex == 0 {
		// Duplicate active msg_id: drop stale entry and reject.
		if old, exists := a.inflight[ev.MsgId]; exists {
			a.inflightBytes -= len(old.data)
			delete(a.inflight, ev.MsgId)
			return nil, ErrCustomEventAssembly
		}
		// Multi-chunk messages must set more_chunks=true on chunk 0.
		if !ev.MoreChunks {
			return nil, ErrCustomEventAssembly
		}
		if err := validateEventName(ev.Name); err != nil {
			return nil, err
		}
		if a.rejectSys && IsInternalEventName(ev.Name) {
			return nil, ErrCustomEventAssembly
		}
		if len(a.inflight) >= MaxInflightCustomEvents {
			return nil, ErrCustomEventAssembly
		}
		if len(ev.Data) > a.maxTotalBytes || a.inflightBytes+len(ev.Data) > MaxInflightCustomEventBytes {
			return nil, ErrCustomEventAssembly
		}
		buf := make([]byte, len(ev.Data))
		copy(buf, ev.Data)
		if a.inflight == nil {
			a.inflight = make(map[uint32]*inflightCustomEvent, MaxInflightCustomEvents)
		}
		a.inflight[ev.MsgId] = &inflightCustomEvent{
			name:      ev.Name,
			data:      buf,
			nextIndex: 1,
		}
		a.inflightBytes += len(buf)
		return nil, nil
	}

	// Continuation chunk (chunk_index > 0).
	entry, exists := a.inflight[ev.MsgId]
	if !exists {
		return nil, ErrCustomEventAssembly
	}
	drop := func() (*signalv2pb.CustomEvent, error) {
		a.inflightBytes -= len(entry.data)
		delete(a.inflight, ev.MsgId)
		return nil, ErrCustomEventAssembly
	}
	if ev.Name != "" || ev.ChunkIndex != entry.nextIndex || ev.ChunkIndex >= MaxCustomEventChunks {
		return drop()
	}
	newLen := len(entry.data) + len(ev.Data)
	if newLen > a.maxTotalBytes || a.inflightBytes+len(ev.Data) > MaxInflightCustomEventBytes {
		return drop()
	}
	entry.data = append(entry.data, ev.Data...)
	a.inflightBytes += len(ev.Data)
	entry.nextIndex++

	if !ev.MoreChunks {
		completed := &signalv2pb.CustomEvent{Name: entry.name, Data: entry.data}
		a.inflightBytes -= len(entry.data)
		delete(a.inflight, ev.MsgId)
		return completed, nil
	}
	return nil, nil
}

func (a *CustomEventAssembler) dropIfActive(msgID uint32) {
	if msgID == 0 {
		return
	}
	a.mu.Lock()
	if old, exists := a.inflight[msgID]; exists {
		a.inflightBytes -= len(old.data)
		delete(a.inflight, msgID)
	}
	a.mu.Unlock()
}
