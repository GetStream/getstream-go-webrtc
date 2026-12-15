// Package quicaudio implements a Go client for the QuicAudio media transport
// (ALPN "quic-audio/1"), supporting reliable unidirectional QUIC RTP streams
// ("stream-v1") with automatic fallback to QUIC DATAGRAM framing ("datagram-v1").
package quicaudio

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/quic-go/quic-go/quicvarint"
)

// Wire constants matching the QuicAudio protocol specification and SFU implementations.
const (
	ALPN               = "quic-audio/1"
	PlainDevProfile    = "qa-plain-dev/0"
	MinAudioRTP        = 13
	MaxAudioRTP        = 1100
	MaxControlJSON     = 16 * 1024
	MaxQUICVarint      = (1 << 62) - 1
	DefaultPayloadType = 96
	REDPayloadType     = 63
	FlowRTP            = 0
	FlowRTCP           = 1

	RTPModeDatagram  = "datagram-v1"
	RTPModeStream    = "stream-v1"
	StreamMagic      = "QAS1"
	StreamPrefaceLen = 16
	TypeMediaCancel  = "MEDIA_CANCEL"

	StreamObsolete = 0x5101
	StreamRetired  = 0x5102
	StreamInvalid  = 0x5103
	StreamOverload = 0x5104
)

var (
	ErrTooLong        = errors.New("frame exceeds limit")
	ErrTruncated      = errors.New("truncated")
	ErrInvalidPreface = errors.New("invalid stream preface")
	ErrInvalidRecord  = errors.New("invalid stream RTP record")
	ErrInvalidFlow    = errors.New("flow ID exceeds QUIC varint maximum")
)

// StreamPreface is the 16-byte header at the start of a unidirectional QUIC RTP stream.
type StreamPreface struct {
	TrackID     uint32
	SourceEpoch uint32
	SpeechEpoch uint32
}

// AppendStreamPreface appends the 16-byte stream preface to dst.
func AppendStreamPreface(dst []byte, p StreamPreface) []byte {
	dst = append(dst, StreamMagic...)
	dst = binary.BigEndian.AppendUint32(dst, p.TrackID)
	dst = binary.BigEndian.AppendUint32(dst, p.SourceEpoch)
	dst = binary.BigEndian.AppendUint32(dst, p.SpeechEpoch)
	return dst
}

// ReadStreamPreface reads and validates the 16-byte stream preface from r.
// It preserves underlying stream reset errors rather than masking them as ErrUnexpectedEOF.
func ReadStreamPreface(r io.Reader) (StreamPreface, error) {
	var buf [StreamPrefaceLen]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return StreamPreface{}, err
	}
	if string(buf[0:4]) != StreamMagic {
		return StreamPreface{}, ErrInvalidPreface
	}
	return StreamPreface{
		TrackID:     binary.BigEndian.Uint32(buf[4:8]),
		SourceEpoch: binary.BigEndian.Uint32(buf[8:12]),
		SpeechEpoch: binary.BigEndian.Uint32(buf[12:16]),
	}, nil
}

// IsRTCP reports whether p is an RTCP packet per RFC 5761 demultiplexing.
func IsRTCP(p []byte) bool {
	return len(p) >= 2 && p[1] >= 192 && p[1] <= 223
}

// ValidAudioRTP checks RTP v2 header, CSRC list, extension, padding, non-RTCP,
// non-empty payload, and bounds [MinAudioRTP, maxLen].
func ValidAudioRTP(pkt []byte, maxLen int) bool {
	if maxLen <= 0 || maxLen > MaxAudioRTP {
		maxLen = MaxAudioRTP
	}
	if len(pkt) < MinAudioRTP || len(pkt) > maxLen {
		return false
	}
	if IsRTCP(pkt) || pkt[0]>>6 != 2 {
		return false
	}
	off := 12 + 4*int(pkt[0]&0x0f)
	if off > len(pkt) {
		return false
	}
	if pkt[0]&0x10 != 0 {
		if off+4 > len(pkt) {
			return false
		}
		off += 4 + 4*int(binary.BigEndian.Uint16(pkt[off+2:off+4]))
		if off > len(pkt) {
			return false
		}
	}
	end := len(pkt)
	if pkt[0]&0x20 != 0 {
		pad := int(pkt[end-1])
		if pad == 0 || pad > end-off {
			return false
		}
		end -= pad
	}
	return off < end
}

// ValidStreamRTP checks RTP v2 structure and bounds [MinAudioRTP, MaxAudioRTP]
// for a stream-v1 RTP record.
func ValidStreamRTP(pkt []byte) bool {
	return ValidAudioRTP(pkt, MaxAudioRTP)
}

// AppendFlowDatagram builds `varint flow_id | packet`, returning ErrInvalidFlow if
// flow exceeds MaxQUICVarint (2^62 - 1).
func AppendFlowDatagram(dst []byte, flow uint64, pkt []byte) ([]byte, error) {
	if flow > MaxQUICVarint {
		return dst, ErrInvalidFlow
	}
	return append(quicvarint.Append(dst, flow), pkt...), nil
}

// ParseFlowDatagram splits a QUIC DATAGRAM into flow ID and packet.
func ParseFlowDatagram(d []byte) (uint64, []byte, error) {
	v, n, err := quicvarint.Parse(d)
	if err != nil {
		return 0, nil, ErrTruncated
	}
	if n == len(d) {
		return 0, nil, ErrTruncated
	}
	return v, d[n:], nil
}

// AppendControlRecord appends `u32be len | json` for the QUIC control stream.
func AppendControlRecord(dst, js []byte) ([]byte, error) {
	if len(js) == 0 || len(js) > MaxControlJSON {
		return dst, ErrTooLong
	}
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(js)))
	return append(dst, js...), nil
}

// ReadControlRecord reads one `u32be len | json` record from the QUIC control stream.
func ReadControlRecord(r io.Reader) ([]byte, error) {
	var l [4]byte
	if _, err := io.ReadFull(r, l[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(l[:])
	if n == 0 || n > MaxControlJSON {
		return nil, ErrTooLong
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return b, nil
}

// AppendRFC4571 appends `u16be len | packet`.
func AppendRFC4571(dst, pkt []byte) ([]byte, error) {
	if len(pkt) > 0xffff {
		return dst, ErrTooLong
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(pkt)))
	return append(dst, pkt...), nil
}

// readRFC4571Range reads the next non-null RFC 4571 frame with length in [minLen, maxLen],
// enforcing bounds before allocation and preserving underlying stream reset errors.
func readRFC4571Range(r io.Reader, minLen, maxLen int, outOfRangeErr error) ([]byte, error) {
	for {
		var l [2]byte
		if _, err := io.ReadFull(r, l[:]); err != nil {
			return nil, err
		}
		n := int(binary.BigEndian.Uint16(l[:]))
		if n == 0 {
			continue
		}
		if n < minLen || n > maxLen {
			return nil, outOfRangeErr
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(r, b); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		return b, nil
	}
}

// ReadRFC4571 reads the next non-null RFC 4571 frame, enforcing maxLen before allocation.
// It preserves underlying stream reset errors rather than masking them as ErrUnexpectedEOF.
func ReadRFC4571(r io.Reader, maxLen int) ([]byte, error) {
	return readRFC4571Range(r, 1, maxLen, ErrTooLong)
}

// ReadStreamRecord reads the next non-null RFC 4571 RTP record from a stream-v1
// unidirectional stream, rejecting lengths below MinAudioRTP or above MaxAudioRTP
// before allocation and preserving stream reset errors.
func ReadStreamRecord(r io.Reader) ([]byte, error) {
	return readRFC4571Range(r, MinAudioRTP, MaxAudioRTP, ErrInvalidRecord)
}

// Envelope is the JSON control envelope.
type Envelope struct {
	V         int             `json:"v"`
	Type      string          `json:"type"`
	RequestID string          `json:"request_id,omitempty"`
	Body      json.RawMessage `json:"body"`
}

// ParseControl parses and version-checks a control envelope.
func ParseControl(b []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(b, &e); err != nil {
		return e, err
	}
	if e.V != 1 {
		return e, fmt.Errorf("unsupported version %d", e.V)
	}
	if e.Type == "" {
		return e, errors.New("missing type")
	}
	return e, nil
}

// MarshalControl builds a JSON control envelope.
func MarshalControl(typ, requestID string, body any) ([]byte, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return json.Marshal(Envelope{V: 1, Type: typ, RequestID: requestID, Body: b})
}

// Capabilities describes codecs and features offered by a client.
type Capabilities struct {
	Codecs       []string `json:"codecs"`
	DredProfiles []string `json:"dred_profiles"`
	E2EEProfiles []string `json:"e2ee_profiles"`
	RTCPFB       []string `json:"rtcp_fb,omitempty"`
}

// TrackInfo describes a published audio track.
type TrackInfo struct {
	TrackID       uint32  `json:"track_id"`
	ParticipantID string  `json:"participant_id"`
	DeviceID      string  `json:"device_id"`
	SourceEpoch   uint32  `json:"source_epoch"`
	SSRC          uint32  `json:"ssrc"`
	PayloadType   uint8   `json:"payload_type"`
	Codec         string  `json:"codec"`
	DredProfile   *string `json:"dred_profile"`
}

// RTPExtensionMap maps an RTP header extension ID to its URI.
type RTPExtensionMap struct {
	ID      uint8  `json:"id"`
	URI     string `json:"uri"`
	Mutable bool   `json:"mutable"`
}

// Flows carries QUIC datagram flow IDs for RTP and RTCP.
type Flows struct {
	RTP  uint64 `json:"rtp"`
	RTCP uint64 `json:"rtcp"`
}

// Join is the body of MEDIA_JOIN.
type Join struct {
	Token           string       `json:"token"`
	Room            string       `json:"room"`
	Nonce           string       `json:"nonce"`
	Transport       string       `json:"transport"`
	Capabilities    Capabilities `json:"capabilities"`
	Publish         bool         `json:"publish"`
	SSRC            uint32       `json:"ssrc"`
	RTPMode         string       `json:"rtp_mode,omitempty"`
	UplinkRTPMode   string       `json:"uplink_rtp_mode,omitempty"`
	DownlinkRTPMode string       `json:"downlink_rtp_mode,omitempty"`
}

// Joined is the body of MEDIA_JOINED.
type Joined struct {
	SessionID            string     `json:"session_id"`
	MediaSessionID       string     `json:"media_session_id"`
	RoomIncarnation      string     `json:"room_incarnation"`
	ParticipantID        string     `json:"participant_id"`
	DeviceID             string     `json:"device_id"`
	EventsURL            string     `json:"events_url"`
	Grant                string     `json:"grant"`
	GrantExpiresAt       string     `json:"grant_expires_at"`
	EndpointGeneration   string     `json:"endpoint_generation"`
	AttachmentID         string     `json:"attachment_id"`
	AttachmentGeneration string     `json:"attachment_generation"`
	Track                *TrackInfo `json:"track"`
	Flows                *Flows     `json:"flows,omitempty"`
	MaxAudioMessage      uint32     `json:"max_audio_message"`
	LivenessIntervalMs   uint32     `json:"liveness_interval_ms"`
	RTCPFB               []string   `json:"rtcp_fb,omitempty"`
	RedUplink            bool       `json:"red_uplink,omitempty"`
	RTPMode              string     `json:"rtp_mode,omitempty"`
	UplinkRTPMode        string     `json:"uplink_rtp_mode,omitempty"`
	DownlinkRTPMode      string     `json:"downlink_rtp_mode,omitempty"`
}

// Hello is the body of MEDIA_HELLO (one-step re-attachment using a saved grant).
type Hello struct {
	MediaSessionID       string       `json:"media_session_id"`
	Grant                string       `json:"grant"`
	AttemptID            string       `json:"attempt_id"`
	EndpointGeneration   string       `json:"endpoint_generation"`
	Transport            string       `json:"transport"`
	Capabilities         Capabilities `json:"capabilities"`
	Publish              bool         `json:"publish"`
	AttachmentGeneration string       `json:"attachment_generation,omitempty"`
	SSRC                 uint32       `json:"ssrc,omitempty"`
	RTPMode              string       `json:"rtp_mode,omitempty"`
	UplinkRTPMode        string       `json:"uplink_rtp_mode,omitempty"`
	DownlinkRTPMode      string       `json:"downlink_rtp_mode,omitempty"`
}

// Ready is the body of MEDIA_READY.
type Ready struct {
	AttachmentID         string     `json:"attachment_id"`
	AttachmentGeneration string     `json:"attachment_generation"`
	SourceEpoch          uint32     `json:"source_epoch"`
	Track                *TrackInfo `json:"track"`
	MaxAudioMessage      uint32     `json:"max_audio_message"`
	LivenessIntervalMs   uint32     `json:"liveness_interval_ms"`
	RTCPFB               []string   `json:"rtcp_fb,omitempty"`
	RedUplink            bool       `json:"red_uplink,omitempty"`
	Flows                *Flows     `json:"flows,omitempty"`
	RTPMode              string     `json:"rtp_mode,omitempty"`
	UplinkRTPMode        string     `json:"uplink_rtp_mode,omitempty"`
	DownlinkRTPMode      string     `json:"downlink_rtp_mode,omitempty"`
}

// TrackConfig is the body of TRACK_CONFIG.
type TrackConfig struct {
	State         string            `json:"state"`
	TrackID       uint32            `json:"track_id"`
	SourceEpoch   uint32            `json:"source_epoch"`
	SSRC          uint32            `json:"ssrc"`
	PayloadType   uint8             `json:"payload_type"`
	RTPExtensions []RTPExtensionMap `json:"rtp_extensions"`
	RTCPCName     string            `json:"rtcp_cname"`
	ParticipantID string            `json:"participant_id"`
	DeviceID      string            `json:"device_id"`
	Codec         string            `json:"codec"`
	SampleRate    uint32            `json:"sample_rate"`
	Channels      uint32            `json:"channels"`
	FrameMs       uint32            `json:"frame_ms"`
	DTX           bool              `json:"dtx"`
	DredProfile   *string           `json:"dred_profile"`
	E2EEProfile   string            `json:"e2ee_profile"`
}

// MediaCancel is the body of MEDIA_CANCEL.
type MediaCancel struct {
	TrackID     uint32 `json:"track_id"`
	SourceEpoch uint32 `json:"source_epoch"`
	SpeechEpoch uint32 `json:"speech_epoch"`
}

// parseMediaCancel decodes MediaCancel and checks presence of all three required fields,
// since 0 is a legal value for each field.
func parseMediaCancel(raw json.RawMessage) (MediaCancel, error) {
	var fields struct {
		TrackID     *uint32 `json:"track_id"`
		SourceEpoch *uint32 `json:"source_epoch"`
		SpeechEpoch *uint32 `json:"speech_epoch"`
	}
	if err := json.Unmarshal(raw, &fields); err != nil {
		return MediaCancel{}, err
	}
	if fields.TrackID == nil || fields.SourceEpoch == nil || fields.SpeechEpoch == nil {
		return MediaCancel{}, errors.New("MEDIA_CANCEL missing required field")
	}
	return MediaCancel{
		TrackID:     *fields.TrackID,
		SourceEpoch: *fields.SourceEpoch,
		SpeechEpoch: *fields.SpeechEpoch,
	}, nil
}

// Nonce is the body of PING and PONG.
type Nonce struct {
	Nonce string `json:"nonce"`
}

// Error is the body of ERROR.
type Error struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// Close is the body of CLOSE.
type Close struct {
	Reason string `json:"reason"`
}

// Replaced is the body of REPLACED.
type Replaced struct {
	AttachmentGeneration string `json:"attachment_generation"`
}
