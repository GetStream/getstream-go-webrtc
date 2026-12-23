package quicmedia

// RTPSeqDedup is a zero-allocation 12-byte 64-bit sliding bitmap deduplicator
// keyed by RTP uint16 sequence number. It is role-agnostic and safe to reuse
// on both client downlink and SFU uplink paths to drop duplicates during
// hitless handover overlap windows while accepting out-of-order fill.
type RTPSeqDedup struct {
	initialized bool
	maxSeq      uint16
	bitmap      uint64
}

// Allow reports whether seq has not yet been seen within the trailing 64-packet
// window, updating the window state. Large backward/forward jumps (> 3000)
// reset the window cleanly to handle publisher restarts.
func (d *RTPSeqDedup) Allow(seq uint16) bool {
	if !d.initialized {
		d.initialized = true
		d.maxSeq = seq
		d.bitmap = 1
		return true
	}
	diff := int16(seq - d.maxSeq)
	if diff > 0 {
		shift := uint16(diff)
		if shift >= 64 {
			d.bitmap = 1
		} else {
			d.bitmap = (d.bitmap << shift) | 1
		}
		d.maxSeq = seq
		return true
	}
	ago := uint16(-diff)
	if ago > 3000 {
		d.maxSeq = seq
		d.bitmap = 1
		return true
	}
	if ago >= 64 {
		return false
	}
	bit := uint64(1) << ago
	if d.bitmap&bit != 0 {
		return false
	}
	d.bitmap |= bit
	return true
}

// Reset clears all tracked sequence state.
func (d *RTPSeqDedup) Reset() {
	*d = RTPSeqDedup{}
}
