package quicaudio

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"
)

type pushResult int

const (
	pushOK pushResult = iota
	pushObsolete
	pushOverload
)

// RemoteTrack receives ordered RTP packets for a single subscribed audio track.
type RemoteTrack struct {
	mu               sync.Mutex
	attGen           uint64
	cfg              TrackConfig
	speechEpoch      uint32
	quarantined      bool
	quarantinedEpoch uint32
	queue            [][]byte
	notify           chan struct{}
	space            chan struct{}
	epochCh          chan struct{}
	closedCh         chan struct{}
	closed           bool
}

func newRemoteTrack(attGen uint64, cfg TrackConfig) *RemoteTrack {
	return &RemoteTrack{
		attGen:   attGen,
		cfg:      cfg,
		notify:   make(chan struct{}, 1),
		space:    make(chan struct{}, 1),
		epochCh:  make(chan struct{}),
		closedCh: make(chan struct{}),
	}
}

func (t *RemoteTrack) TrackConfig() TrackConfig {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cfg
}

func (t *RemoteTrack) SpeechEpoch() uint32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.speechEpoch
}

func (t *RemoteTrack) state() (uint64, TrackConfig, uint32, bool, uint32, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.attGen, t.cfg, t.speechEpoch, t.quarantined, t.quarantinedEpoch, t.closed
}

// resetEpochLocked empties the queue and rotates epochCh without double-closing.
func (t *RemoteTrack) resetEpochLocked() {
	if len(t.queue) > 0 {
		clear(t.queue)
		t.queue = t.queue[:0]
	}
	select {
	case t.space <- struct{}{}:
	default:
	}
	if !t.closed {
		close(t.epochCh)
		t.epochCh = make(chan struct{})
	}
}

// ReadRTP blocks until the next RTP packet is ready, ctx is cancelled, or the track closes (io.EOF).
func (t *RemoteTrack) ReadRTP(ctx context.Context) ([]byte, error) {
	for {
		t.mu.Lock()
		if len(t.queue) > 0 {
			pkt := t.queue[0]
			t.queue[0] = nil
			t.queue = t.queue[1:]
			if len(t.queue) == 0 {
				t.queue = t.queue[:0]
			}
			t.mu.Unlock()
			select {
			case t.space <- struct{}{}:
			default:
			}
			return pkt, nil
		}
		if t.closed {
			t.mu.Unlock()
			return nil, io.EOF
		}
		t.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.notify:
		case <-t.closedCh:
		}
	}
}

func (t *RemoteTrack) pushStream(ctx context.Context, attGen uint64, cfg TrackConfig, speechEpoch uint32, pkt []byte) pushResult {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		t.mu.Lock()
		if t.closed || t.attGen != attGen || t.cfg.SourceEpoch != cfg.SourceEpoch || t.cfg.SSRC != cfg.SSRC ||
			t.cfg.PayloadType != cfg.PayloadType || t.speechEpoch != speechEpoch ||
			(t.quarantined && speechEpoch <= t.quarantinedEpoch) {
			t.mu.Unlock()
			return pushObsolete
		}
		if len(t.queue) < maxTrackQueuePackets {
			t.queue = append(t.queue, pkt)
			t.mu.Unlock()
			select {
			case t.notify <- struct{}{}:
			default:
			}
			return pushOK
		}
		epochCh := t.epochCh
		t.mu.Unlock()

		if timer == nil {
			timer = time.NewTimer(streamProgressTimeout)
		}
		select {
		case <-t.space:
		case <-epochCh:
			return pushObsolete
		case <-t.closedCh:
			return pushObsolete
		case <-ctx.Done():
			return pushObsolete
		case <-timer.C:
			return pushOverload
		}
	}
}

func (t *RemoteTrack) pushDatagram(attGen uint64, ssrc uint32, pt uint8, pkt []byte) {
	t.mu.Lock()
	if t.closed || t.attGen != attGen || t.cfg.SSRC != ssrc || t.cfg.PayloadType != pt {
		t.mu.Unlock()
		return
	}
	if len(t.queue) >= maxTrackQueuePackets {
		t.queue[0] = nil
		t.queue = t.queue[1:]
	}
	t.queue = append(t.queue, append([]byte(nil), pkt...))
	t.mu.Unlock()
	select {
	case t.notify <- struct{}{}:
	default:
	}
}

func (t *RemoteTrack) replaceConfig(attGen uint64, cfg TrackConfig) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.attGen != attGen {
		return false
	}
	t.cfg = cfg
	t.speechEpoch = 0
	t.quarantined = false
	t.quarantinedEpoch = 0
	t.resetEpochLocked()
	return true
}

func (t *RemoteTrack) advanceSpeechEpoch(attGen uint64, sourceEpoch, newEpoch uint32) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.attGen != attGen || t.cfg.SourceEpoch != sourceEpoch || newEpoch <= t.speechEpoch {
		return false
	}
	t.speechEpoch = newEpoch
	if t.quarantined && newEpoch > t.quarantinedEpoch {
		t.quarantined = false
	}
	t.resetEpochLocked()
	return true
}

func (t *RemoteTrack) quarantineSpeechEpoch(attGen uint64, sourceEpoch, speechEpoch uint32) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.attGen != attGen || t.cfg.SourceEpoch != sourceEpoch || speechEpoch != t.speechEpoch {
		return false
	}
	t.quarantined = true
	if speechEpoch >= t.quarantinedEpoch {
		t.quarantinedEpoch = speechEpoch
	}
	t.resetEpochLocked()
	return true
}

func (t *RemoteTrack) isStillQuarantined(attGen uint64, sourceEpoch, speechEpoch uint32) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return !t.closed && t.attGen == attGen && t.cfg.SourceEpoch == sourceEpoch &&
		t.quarantined && t.speechEpoch == speechEpoch
}

func (t *RemoteTrack) bumpSpeechEpoch(attGen uint64) (uint32, uint32, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.attGen != attGen {
		return 0, 0, errors.New("quicaudio: track closed")
	}
	if t.speechEpoch == math.MaxUint32 {
		return 0, 0, ErrSpeechEpochExhausted
	}
	t.speechEpoch++
	if t.quarantined && t.speechEpoch > t.quarantinedEpoch {
		t.quarantined = false
	}
	t.resetEpochLocked()
	return t.cfg.SourceEpoch, t.speechEpoch, nil
}

func (t *RemoteTrack) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	t.closed = true
	clear(t.queue)
	t.queue = nil
	close(t.closedCh)
	close(t.epochCh)
}

// LocalTrack publishes ordered RTP packets for a server-authorized audio track.
type LocalTrack struct {
	mu     sync.Mutex
	att    *attachment
	info   TrackInfo
	seq    uint16
	ts     uint32
	closed bool
}

func newLocalTrack(att *attachment, info TrackInfo) *LocalTrack {
	return &LocalTrack{
		att:  att,
		info: *cloneTrackInfo(&info),
		seq:  uint16(randomNonZeroUint32()),
		ts:   randomNonZeroUint32(),
	}
}

func (t *LocalTrack) TrackInfo() TrackInfo {
	t.mu.Lock()
	defer t.mu.Unlock()
	return *cloneTrackInfo(&t.info)
}

func (t *LocalTrack) rebind(att *attachment, info TrackInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.closed {
		t.att = att
		t.info = *cloneTrackInfo(&info)
	}
}

func (t *LocalTrack) WriteRTP(pkt []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errors.New("quicaudio: local track closed")
	}
	if t.att == nil {
		return errors.New("quicaudio: no active attachment")
	}
	return t.att.writeRTP(StreamPreface{TrackID: t.info.TrackID, SourceEpoch: t.info.SourceEpoch}, pkt)
}

func (t *LocalTrack) WriteOpus(payload []byte, samples uint32, marker bool) error {
	if len(payload) == 0 {
		return errors.New("quicaudio: empty Opus payload")
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errors.New("quicaudio: local track closed")
	}
	if t.att == nil {
		return errors.New("quicaudio: no active attachment")
	}
	if 12+len(payload) > t.att.maxAudioRTP {
		return fmt.Errorf("quicaudio: Opus payload too large (%d bytes)", len(payload))
	}

	pt := t.info.PayloadType
	if pt == 0 {
		pt = DefaultPayloadType
	}
	pkt := make([]byte, 12+len(payload))
	pkt[0] = 0x80
	pkt[1] = pt & 0x7f
	if marker {
		pkt[1] |= 0x80
	}
	binary.BigEndian.PutUint16(pkt[2:4], t.seq)
	binary.BigEndian.PutUint32(pkt[4:8], t.ts)
	binary.BigEndian.PutUint32(pkt[8:12], t.info.SSRC)
	copy(pkt[12:], payload)
	t.seq++
	t.ts += samples

	return t.att.writeRTP(StreamPreface{TrackID: t.info.TrackID, SourceEpoch: t.info.SourceEpoch}, pkt)
}

func (t *LocalTrack) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	att := t.att
	t.att = nil
	p := StreamPreface{TrackID: t.info.TrackID, SourceEpoch: t.info.SourceEpoch}
	t.mu.Unlock()

	if att != nil {
		att.closePubStream(p)
	}
	return nil
}
