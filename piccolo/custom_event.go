package piccolo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Universal 1-byte wire frame type registry shared across QUIC datagrams,
// QUIC Stream 0, TLS/TCP, WSS, and QUIC unidirectional streams.
//   - 0x00..0x03: media & ephemeral datagrams (identical to 1-byte QUIC flow IDs)
//   - 0x10..0x14: client -> SFU reliable control & CustomEvent
//   - 0x20..0x25: SFU -> client reliable control & CustomEvent
//   - 0x30:       TCP/WSS Stream-0 wire fragment envelope (never nested)
const (
	FrameRTP           byte = 0x00
	FrameRTCP          byte = 0x01
	FrameStats         byte = 0x02
	FrameEphemeral     byte = 0x03
	FrameAttach        byte = 0x10
	FramePublish       byte = 0x11
	FrameSubscribe     byte = 0x12
	FrameClientClose   byte = 0x13
	FrameClientEvent   byte = 0x14
	FrameAttached      byte = 0x20
	FrameCallState     byte = 0x21
	FrameSessionUpdate byte = 0x22
	FrameMigrate       byte = 0x23
	FrameServerClose   byte = 0x24
	FrameServerEvent   byte = 0x25
	FrameFragment      byte = 0x30
)

const (
	// FragmentHeaderBytes is the fixed header size after FrameFragment (0x30):
	// [u32 BE msg_id][u8 chunk_idx][u8 flags].
	FragmentHeaderBytes = 6
	// FragmentFlagMore marks non-final chunks in a FrameFragment sequence.
	FragmentFlagMore byte = 0x01

	// MaxCustomEventName bounds CustomEvent.Name in bytes (non-empty UTF-8, no NUL).
	MaxCustomEventName = 64
	// MaxCustomEventSingleData bounds a single-frame reliable CustomEvent payload on Stream 0 (4 KiB).
	MaxCustomEventSingleData = 4 * 1024
	// MaxTunnelFragmentPayload bounds one FrameFragment slice payload on TCP/WSS (4 KiB).
	MaxTunnelFragmentPayload = 4 * 1024
	// MaxCustomEventData bounds one complete reliable CustomEvent payload (256 KiB).
	MaxCustomEventData = 256 * 1024
	// MaxUnreliableCustomEventData bounds one unreliable (FlowEphemeral) CustomEvent payload.
	MaxUnreliableCustomEventData = 1100
	// MaxWireFragments bounds the number of chunks allowed for a single msg_id on TCP/WSS.
	MaxWireFragments = 65
	// MaxInflightFragments bounds concurrent active wire fragment reassemblies per link.
	MaxInflightFragments = 4
	// MaxInflightFragmentBytes bounds total buffered bytes across active fragment reassemblies per link.
	MaxInflightFragmentBytes = 512 * 1024
	// MaxCustomEventWireBytes bounds [type][u8 name_len][name][data] for a max-size reliable event.
	MaxCustomEventWireBytes = 1 + 1 + MaxCustomEventName + MaxCustomEventData
	// MaxUniStreamMessageBytes bounds one raw [type][payload] carried on a QUIC uni-stream.
	MaxUniStreamMessageBytes = MaxCustomEventData + 128
	// MaxIncomingUniStreams bounds concurrent inbound QUIC unidirectional streams per connection.
	MaxIncomingUniStreams = 16
	// UniStreamReadTimeout bounds reading or writing one QUIC unidirectional stream.
	UniStreamReadTimeout = 10 * time.Second
)

// CustomEvent is a lightweight opaque app event carried directly on the wire as
// [u8 name_len][utf8 name][data] without any protobuf envelope.
type CustomEvent struct {
	Name string
	Data []byte
}

// ErrWireFragment indicates an invalid, overflowing, or out-of-order FrameFragment.
var ErrWireFragment = errors.New("piccolo: invalid wire fragment")

func validateEventName(name string) error {
	if len(name) == 0 || len(name) > MaxCustomEventName || !utf8.ValidString(name) || strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: invalid custom event name", ErrInvalid)
	}
	return nil
}

// ValidateCustomEvent validates CustomEvent name and data bounds for reliable or unreliable delivery.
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

// EncodeCustomEventPayloadInto writes [u8 name_len][utf8 name][data] into dst[:0].
func EncodeCustomEventPayloadInto(dst []byte, name string, data []byte, reliable bool) ([]byte, error) {
	if err := ValidateCustomEvent(name, data, reliable); err != nil {
		return nil, err
	}
	total := 1 + len(name) + len(data)
	buf := reuseOrGrow(dst, total)
	buf[0] = byte(len(name))
	copy(buf[1:], name)
	copy(buf[1+len(name):], data)
	return buf[:total], nil
}

// EncodeCustomEventInto writes [frameType][u8 name_len][utf8 name][data] into dst[:0].
func EncodeCustomEventInto(dst []byte, frameType byte, name string, data []byte) ([]byte, error) {
	if frameType != FrameClientEvent && frameType != FrameServerEvent {
		return nil, fmt.Errorf("%w: invalid custom event frame type 0x%02x", ErrInvalid, frameType)
	}
	if err := ValidateCustomEvent(name, data, true); err != nil {
		return nil, err
	}
	total := 2 + len(name) + len(data)
	buf := reuseOrGrow(dst, total)
	buf[0] = frameType
	buf[1] = byte(len(name))
	copy(buf[2:], name)
	copy(buf[2+len(name):], data)
	return buf[:total], nil
}

// DecodeCustomEvent decodes [u8 name_len][utf8 name][data] (without the leading frame type byte).
// Returned Data is an owned copy so callers may safely retain it across reusable read buffers.
func DecodeCustomEvent(payload []byte, reliable bool) (CustomEvent, error) {
	if len(payload) < 2 {
		return CustomEvent{}, fmt.Errorf("%w: truncated custom event", ErrInvalid)
	}
	nameLen := int(payload[0])
	if nameLen == 0 || nameLen > MaxCustomEventName || 1+nameLen > len(payload) {
		return CustomEvent{}, fmt.Errorf("%w: invalid custom event name length %d", ErrInvalid, nameLen)
	}
	name := string(payload[1 : 1+nameLen])
	data := payload[1+nameLen:]
	if err := ValidateCustomEvent(name, data, reliable); err != nil {
		return CustomEvent{}, err
	}
	return CustomEvent{Name: name, Data: bytes.Clone(data)}, nil
}

// SplitWireFragments splits raw ([inner_type][inner_payload]) into contiguous
// FrameFragment (0x30) frames of at most chunkSize payload bytes each.
func SplitWireFragments(raw []byte, chunkSize int, nextMsgID func() uint32) ([][]byte, error) {
	if len(raw) == 0 || len(raw) > MaxUniStreamMessageBytes {
		return nil, fmt.Errorf("%w: fragmented frame size %d out of range", ErrInvalid, len(raw))
	}
	if raw[0] == FrameFragment {
		return nil, fmt.Errorf("%w: nested fragment forbidden", ErrInvalid)
	}
	if chunkSize <= 0 || chunkSize > MaxTunnelFragmentPayload {
		chunkSize = MaxTunnelFragmentPayload
	}
	if nextMsgID == nil {
		return nil, fmt.Errorf("%w: missing message id generator", ErrInvalid)
	}
	id := nextMsgID()
	if id == 0 {
		id = nextMsgID()
	}
	if id == 0 {
		return nil, fmt.Errorf("%w: invalid zero fragment msg_id", ErrInvalid)
	}
	numChunks := (len(raw) + chunkSize - 1) / chunkSize
	if numChunks > MaxWireFragments {
		return nil, fmt.Errorf("%w: fragment count %d exceeds %d", ErrInvalid, numChunks, MaxWireFragments)
	}
	if numChunks == 1 {
		return nil, fmt.Errorf("%w: single-chunk payload should not be fragmented", ErrInvalid)
	}
	out := make([][]byte, numChunks)
	for i := range numChunks {
		start := i * chunkSize
		end := min(start+chunkSize, len(raw))
		slice := raw[start:end]
		frame := make([]byte, 1+FragmentHeaderBytes+len(slice))
		frame[0] = FrameFragment
		binary.BigEndian.PutUint32(frame[1:5], id)
		frame[5] = byte(i)
		if i < numChunks-1 {
			frame[6] = FragmentFlagMore
		}
		copy(frame[7:], slice)
		out[i] = frame
	}
	return out, nil
}

type inflightFragment struct {
	data      []byte
	nextIndex uint8
}

// WireFragmentAssembler reassembles FrameFragment (0x30) frames per link with
// strict ordering, count, and memory bounds. Safe for concurrent Push/Reset.
type WireFragmentAssembler struct {
	mu            sync.Mutex
	maxTotalBytes int
	allowedType   byte
	inflight      map[uint32]*inflightFragment
	inflightBytes int
}

// NewWireFragmentAssembler creates a per-link fragment assembler capped at maxTotalBytes
// (defaults to MaxUniStreamMessageBytes when <= 0 or > MaxUniStreamMessageBytes).
// When allowedType != 0, only fragments whose reassembled byte 0 equals allowedType are accepted.
func NewWireFragmentAssembler(maxTotalBytes int, allowedType byte) *WireFragmentAssembler {
	if maxTotalBytes <= 0 || maxTotalBytes > MaxUniStreamMessageBytes {
		maxTotalBytes = MaxUniStreamMessageBytes
	}
	return &WireFragmentAssembler{
		maxTotalBytes: maxTotalBytes,
		allowedType:   allowedType,
	}
}

// Reset discards all incomplete reassemblies (call on link close or reconnect).
func (a *WireFragmentAssembler) Reset() {
	if a == nil {
		return
	}
	a.mu.Lock()
	clear(a.inflight)
	a.inflightBytes = 0
	a.mu.Unlock()
}

// Push feeds one FrameFragment payload (excluding the leading 0x30 byte).
// Returns the completed raw [inner_type][inner_payload] when the final chunk arrives,
// (nil, nil) while awaiting more chunks, or ErrWireFragment on any protocol violation.
func (a *WireFragmentAssembler) Push(body []byte) ([]byte, error) {
	if a == nil || len(body) < FragmentHeaderBytes {
		return nil, ErrWireFragment
	}
	msgID := binary.BigEndian.Uint32(body[0:4])
	idx := body[4]
	flags := body[5]
	slice := body[6:]
	if msgID == 0 || (flags&^FragmentFlagMore) != 0 || len(slice) > MaxTunnelFragmentPayload {
		a.dropIfActive(msgID)
		return nil, ErrWireFragment
	}
	more := (flags & FragmentFlagMore) != 0

	a.mu.Lock()
	defer a.mu.Unlock()

	if idx == 0 {
		if old, exists := a.inflight[msgID]; exists {
			a.inflightBytes -= len(old.data)
			delete(a.inflight, msgID)
			return nil, ErrWireFragment
		}
		if !more || len(slice) == 0 {
			return nil, ErrWireFragment
		}
		if slice[0] == FrameFragment || (a.allowedType != 0 && slice[0] != a.allowedType) {
			return nil, ErrWireFragment
		}
		if len(a.inflight) >= MaxInflightFragments {
			return nil, ErrWireFragment
		}
		if len(slice) > a.maxTotalBytes || a.inflightBytes+len(slice) > MaxInflightFragmentBytes {
			return nil, ErrWireFragment
		}
		buf := make([]byte, len(slice))
		copy(buf, slice)
		if a.inflight == nil {
			a.inflight = make(map[uint32]*inflightFragment, MaxInflightFragments)
		}
		a.inflight[msgID] = &inflightFragment{data: buf, nextIndex: 1}
		a.inflightBytes += len(buf)
		return nil, nil
	}

	entry, exists := a.inflight[msgID]
	if !exists {
		return nil, ErrWireFragment
	}
	drop := func() ([]byte, error) {
		a.inflightBytes -= len(entry.data)
		delete(a.inflight, msgID)
		return nil, ErrWireFragment
	}
	if idx != entry.nextIndex || int(idx) >= MaxWireFragments || (more && int(idx) == MaxWireFragments-1) {
		return drop()
	}
	if len(entry.data)+len(slice) > a.maxTotalBytes || a.inflightBytes+len(slice) > MaxInflightFragmentBytes {
		return drop()
	}
	entry.data = append(entry.data, slice...)
	a.inflightBytes += len(slice)
	entry.nextIndex++

	if !more {
		out := entry.data
		a.inflightBytes -= len(entry.data)
		delete(a.inflight, msgID)
		return out, nil
	}
	return nil, nil
}

func (a *WireFragmentAssembler) dropIfActive(msgID uint32) {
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
