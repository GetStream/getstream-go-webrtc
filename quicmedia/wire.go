// Package quicmedia implements the codec-agnostic, datagram-only QUIC media
// and QST1 stats multiplexer shared with QCS1 signaling on one QUIC connection.
package quicmedia

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go/quicvarint"
)

const (
	// Flow IDs multiplexed on QUIC DATAGRAM frames (`varint flow_id | payload`).
	FlowRTP       = 0
	FlowRTCP      = 1
	FlowStats     = 2
	FlowEphemeral = 3 // Unreliable, drop-oldest ephemeral frames (e.g., unreliable CustomEvent).
	maxFlowID     = FlowEphemeral

	MinRTP             = 12
	MaxRTPDatagram     = 1400
	DefaultPayloadType = 96
	REDPayloadType     = 63

	StatsVersion        = 1
	StatsFlagFinal      = 1 << 0
	StatsFlagHasExt     = 1 << 1
	StatsExtAudioHealth = 1
	MaxStatsTracks      = 16
	MaxStatsFrame       = 600
)

var (
	ErrTooLong      = errors.New("quicmedia: frame exceeds limit")
	ErrTruncated    = errors.New("quicmedia: truncated")
	ErrInvalidStats = errors.New("quicmedia: invalid stats frame")
	ErrInvalidFlow  = errors.New("quicmedia: invalid flow id")
)

// IsRTCP implements RFC 5761 RTP/RTCP demultiplexing.
func IsRTCP(p []byte) bool { return len(p) >= 2 && p[1] >= 192 && p[1] <= 223 }

func parseRED(red []byte) ([]byte, int, bool) {
	if len(red) <= MinRTP || len(red) > MaxRTPDatagram {
		return nil, 0, false
	}
	body, ok := RTPPayload(red)
	if !ok {
		return nil, 0, false
	}
	const maxRedundantBlocks = 3
	n := 0
	for 4*n < len(body) && body[4*n]&0x80 != 0 {
		n++
		if n > maxRedundantBlocks {
			return nil, 0, false
		}
	}
	checkAt := 4*n + 1
	if checkAt > len(body) {
		return nil, 0, false
	}
	for i := range n {
		size := int(binary.BigEndian.Uint32(body[4*i:]) & 0x3ff)
		if size == 0 || size >= len(body)-checkAt {
			return nil, 0, false
		}
		checkAt += size
	}
	if checkAt >= len(body) {
		return nil, 0, false
	}
	return body, n, true
}

// ValidRED reports whether red is a valid RFC 2198 RED RTP packet with at most
// 3 redundant blocks, non-zero redundant block lengths, and a non-empty primary
// payload. Handles arbitrary negotiated RED payload types, CSRCs, extensions,
// and padding. Zero allocations.
func ValidRED(red []byte) bool {
	_, _, ok := parseRED(red)
	return ok
}

// SplitRED returns the RTP packets of an RFC 2198 RED packet, oldest first.
// When pt != 0, every embedded block payload type must match pt (0..127);
// when pt == 0, each block preserves its embedded payload type.
// Returns nil if red is malformed or any embedded payload type fails validation.
func SplitRED(red []byte, pt uint8) [][]byte {
	if pt > 0x7f {
		return nil
	}
	body, n, ok := parseRED(red)
	if !ok {
		return nil
	}
	if pt != 0 {
		for i := range n {
			if body[4*i]&0x7f != pt {
				return nil
			}
		}
		if body[4*n]&0x7f != pt {
			return nil
		}
	}
	at := 4*n + 1
	out := make([][]byte, 0, n+1)
	block := func(marker uint8, blockPT uint8, back uint16, offset uint32, data []byte) {
		p := make([]byte, MinRTP+len(data))
		copy(p, red[:MinRTP])
		p[0] = 0x80 // clean RTP v2 header without dangling P/X/CC bits
		p[1] = marker | blockPT
		binary.BigEndian.PutUint16(p[2:], binary.BigEndian.Uint16(red[2:])-back)
		binary.BigEndian.PutUint32(p[4:], binary.BigEndian.Uint32(red[4:])-offset)
		copy(p[MinRTP:], data)
		out = append(out, p)
	}
	for i := range n {
		h := binary.BigEndian.Uint32(body[4*i:])
		size := int(h & 0x3ff)
		blockPT := body[4*i] & 0x7f
		block(0, blockPT, uint16(n-i), h>>10&0x3fff, body[at:at+size])
		at += size
	}
	block(red[1]&0x80, body[4*n]&0x7f, 0, 0, body[at:])
	return out
}

// REDPrimaryPayload returns the primary (last) block of an RFC 2198 RED payload.
func REDPrimaryPayload(b []byte) []byte {
	off, skip := 0, 0
	for {
		if off >= len(b) {
			return nil
		}
		if b[off]&0x80 == 0 {
			off++
			break
		}
		if off+4 > len(b) {
			return nil
		}
		blockLen := int(binary.BigEndian.Uint16(b[off+2:off+4]) & 0x03ff)
		if blockLen > len(b)-off-4-skip {
			return nil
		}
		skip += blockLen
		off += 4
	}
	if skip >= len(b)-off {
		return nil
	}
	return b[off+skip:]
}

// AppendFlowDatagram builds `flow_id (1 byte 0x00..0x03) | packet`.
// Returns dst unchanged if flow is not a registered flow ID.
func AppendFlowDatagram(dst []byte, flow uint64, pkt []byte) []byte {
	if flow > maxFlowID {
		return dst
	}
	return append(append(dst, byte(flow)), pkt...)
}

// ParseFlowDatagram splits a QUIC DATAGRAM into its canonical 1-byte flow ID
// (0x00..0x03) and non-empty payload. Multi-byte varint encodings and unknown
// flow IDs are rejected with ErrInvalidFlow.
func ParseFlowDatagram(d []byte) (uint64, []byte, error) {
	if len(d) < 2 {
		return 0, nil, ErrTruncated
	}
	if d[0] > maxFlowID {
		return 0, nil, ErrInvalidFlow
	}
	return uint64(d[0]), d[1:], nil
}

// RTPPayload validates an RTP v2 header (CSRC, extension, padding, non-empty payload)
// and returns the payload slice.
func RTPPayload(pkt []byte) ([]byte, bool) {
	if len(pkt) <= MinRTP || pkt[0]>>6 != 2 {
		return nil, false
	}
	off := MinRTP + 4*int(pkt[0]&0x0f)
	if off > len(pkt) {
		return nil, false
	}
	if pkt[0]&0x10 != 0 {
		if off+4 > len(pkt) {
			return nil, false
		}
		off += 4 + 4*int(binary.BigEndian.Uint16(pkt[off+2:off+4]))
		if off > len(pkt) {
			return nil, false
		}
	}
	end := len(pkt)
	if pkt[0]&0x20 != 0 {
		pad := int(pkt[end-1])
		if pad == 0 || pad > end-off {
			return nil, false
		}
		end -= pad
	}
	if off >= end {
		return nil, false
	}
	return pkt[off:end], true
}

// ParseCompound unmarshals compound RTCP and enforces that it starts with SR or RR.
func ParseCompound(b []byte) ([]rtcp.Packet, error) {
	pkts, err := rtcp.Unmarshal(b)
	if err != nil || len(pkts) == 0 {
		return nil, fmt.Errorf("quicmedia: invalid compound RTCP: %w", err)
	}
	switch pkts[0].(type) {
	case *rtcp.SenderReport, *rtcp.ReceiverReport:
	default:
		return nil, errors.New("quicmedia: compound RTCP must start with SR or RR")
	}
	return pkts, nil
}

// TrackRxStats holds cumulative client playout counters for one remote track.
type TrackRxStats struct {
	TrackID          uint32
	SourceEpoch      uint32
	PlayedMs         uint32
	ConcealedMs      uint32
	Underruns        uint32
	BufferMs         uint32
	PacketsLost      uint32
	PacketsRecovered uint32
}

// StatsReport is a QST1 client-to-SFU audio playout report.
type StatsReport struct {
	Seq         uint64
	Final       bool
	Tracks      []TrackRxStats
	MaxGlitchMs uint32 // optional AudioHealth extension (ext_type = 1)
	UplinkDrops uint32 // optional AudioHealth extension (ext_type = 1)
}

// IsStatsFrame reports whether b starts with a QST1 header nibble (version 1).
func IsStatsFrame(b []byte) bool {
	return len(b) >= 3 && b[0]>>4 == StatsVersion
}

// AppendStatsReport encodes r as a QST1 frame and appends it to dst.
func AppendStatsReport(dst []byte, r StatsReport) ([]byte, error) {
	if r.Seq == 0 || r.Seq > quicvarint.Max || len(r.Tracks) > MaxStatsTracks {
		return dst, ErrInvalidStats
	}
	for i := range r.Tracks {
		for j := i + 1; j < len(r.Tracks); j++ {
			if r.Tracks[i].TrackID == r.Tracks[j].TrackID {
				return dst, ErrInvalidStats
			}
		}
	}
	start := len(dst)
	hdr := byte(StatsVersion << 4)
	if r.Final {
		hdr |= StatsFlagFinal
	}
	hasHealth := r.MaxGlitchMs > 0 || r.UplinkDrops > 0
	if hasHealth {
		hdr |= StatsFlagHasExt
	}
	dst = append(dst, hdr)
	dst = quicvarint.Append(dst, r.Seq)
	dst = append(dst, byte(len(r.Tracks)))
	for _, tr := range r.Tracks {
		concealed := min(tr.ConcealedMs, tr.PlayedMs)
		for _, v := range [8]uint64{
			uint64(tr.TrackID),
			uint64(tr.SourceEpoch),
			uint64(tr.PlayedMs),
			uint64(concealed),
			uint64(tr.Underruns),
			uint64(tr.BufferMs),
			uint64(tr.PacketsLost),
			uint64(tr.PacketsRecovered),
		} {
			dst = quicvarint.Append(dst, v)
		}
	}
	if hasHealth {
		var ext [16]byte
		body := quicvarint.Append(ext[:0], uint64(r.MaxGlitchMs))
		body = quicvarint.Append(body, uint64(r.UplinkDrops))
		dst = quicvarint.Append(dst, StatsExtAudioHealth)
		dst = quicvarint.Append(dst, uint64(len(body)))
		dst = append(dst, body...)
	}
	if len(dst)-start > MaxStatsFrame {
		return dst[:start], ErrTooLong
	}
	return dst, nil
}

// ParseStatsReport decodes and strictly validates a QST1 frame.
func ParseStatsReport(b []byte) (StatsReport, error) {
	return ParseStatsReportInto(b, nil)
}

// ParseStatsReportInto decodes and strictly validates a QST1 frame, reusing dst
// when cap(dst) >= track count to avoid heap allocations on the hot path.
func ParseStatsReportInto(b []byte, dst []TrackRxStats) (StatsReport, error) {
	if len(b) < 3 || len(b) > MaxStatsFrame {
		return StatsReport{}, ErrInvalidStats
	}
	if b[0]>>4 != StatsVersion || b[0]&0x0c != 0 {
		return StatsReport{}, ErrInvalidStats
	}
	final := b[0]&StatsFlagFinal != 0
	hasExt := b[0]&StatsFlagHasExt != 0
	seq, n, err := quicvarint.Parse(b[1:])
	if err != nil || seq == 0 {
		return StatsReport{}, ErrInvalidStats
	}
	rem := b[1+n:]
	if len(rem) < 1 {
		return StatsReport{}, ErrInvalidStats
	}
	count := int(rem[0])
	if count > MaxStatsTracks {
		return StatsReport{}, ErrInvalidStats
	}
	rem = rem[1:]
	var tracks []TrackRxStats
	if cap(dst) >= count {
		tracks = dst[:0]
	} else {
		tracks = make([]TrackRxStats, 0, count)
	}
	for range count {
		var vals [8]uint32
		for j := range vals {
			v, k, err := quicvarint.Parse(rem)
			if err != nil || v > math.MaxUint32 {
				return StatsReport{}, ErrInvalidStats
			}
			vals[j] = uint32(v)
			rem = rem[k:]
		}
		for _, prev := range tracks {
			if prev.TrackID == vals[0] {
				return StatsReport{}, ErrInvalidStats
			}
		}
		tracks = append(tracks, TrackRxStats{
			TrackID:          vals[0],
			SourceEpoch:      vals[1],
			PlayedMs:         vals[2],
			ConcealedMs:      min(vals[3], vals[2]),
			Underruns:        vals[4],
			BufferMs:         vals[5],
			PacketsLost:      vals[6],
			PacketsRecovered: vals[7],
		})
	}
	out := StatsReport{Seq: seq, Final: final, Tracks: tracks}
	if hasExt {
		if len(rem) == 0 {
			return StatsReport{}, ErrInvalidStats
		}
		for len(rem) > 0 {
			extType, k, err := quicvarint.Parse(rem)
			if err != nil {
				return StatsReport{}, ErrInvalidStats
			}
			rem = rem[k:]
			extLen, k, err := quicvarint.Parse(rem)
			if err != nil || extLen > uint64(len(rem[k:])) {
				return StatsReport{}, ErrInvalidStats
			}
			body := rem[k : k+int(extLen)]
			rem = rem[k+int(extLen):]
			if extType == StatsExtAudioHealth {
				g, n1, err := quicvarint.Parse(body)
				if err != nil || g > math.MaxUint32 {
					return StatsReport{}, ErrInvalidStats
				}
				d, n2, err := quicvarint.Parse(body[n1:])
				if err != nil || d > math.MaxUint32 || n1+n2 != len(body) {
					return StatsReport{}, ErrInvalidStats
				}
				out.MaxGlitchMs = uint32(g)
				out.UplinkDrops = uint32(d)
			}
		}
	} else if len(rem) != 0 {
		return StatsReport{}, ErrInvalidStats
	}
	return out, nil
}
