package websocket

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"

	"github.com/GetStream/getstream-go-webrtc/internal/xerr"
)

type Format int

const (
	FormatBinary Format = iota
	FormatText

	// disconnectWriteTimeout bounds writing the close frame on Disconnect(true)
	// so a blackholed socket cannot wedge Leave() or Call.mu indefinitely.
	disconnectWriteTimeout = 2 * time.Second
)

// Connection is a websocket connection that reads values of type R and writes
// values of type W through a Codec.
type Connection[R, W any] struct {
	mu             sync.Mutex
	closed         atomic.Bool
	c              net.Conn
	isClient       bool
	format         Format
	codec          Codec[R, W]
	disconnectChan chan struct{}
}

func NewConnection[R, W any](c net.Conn, isClient bool, format Format, codec Codec[R, W]) *Connection[R, W] {
	return &Connection[R, W]{
		c:              c,
		isClient:       isClient,
		format:         format,
		codec:          codec,
		disconnectChan: make(chan struct{}, 1),
	}
}

func (w *Connection[R, W]) IsClosed() bool {
	return w.closed.Load()
}

func (w *Connection[R, W]) Close() error {
	if w.closed.CompareAndSwap(false, true) {
		close(w.disconnectChan)
		return w.c.Close()
	}
	return nil
}

// Liveness returns a channel that is closed when the connection goes away.
func (w *Connection[R, W]) Liveness() chan struct{} {
	return w.disconnectChan
}

// Disconnect closes the connection, optionally sending a close frame first so
// the peer knows the client is leaving for good rather than reconnecting.
func (w *Connection[R, W]) Disconnect(forGood bool) error {
	if w.IsClosed() {
		return xerr.Error("connection already closed")
	}

	var writeErr error
	if forGood {
		w.mu.Lock()
		_ = w.c.SetWriteDeadline(time.Now().Add(disconnectWriteTimeout))
		f := ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusGoingAway, "user disconnected"))
		// Only a client masks; a masked frame from a server is a protocol error
		// the peer must reject (RFC 6455 section 5.1).
		if w.isClient {
			f = ws.MaskFrameInPlace(f)
		}
		if err := ws.WriteFrame(w.c, f); err != nil {
			writeErr = xerr.Wrapf(err, "write close frame")
		}
		w.mu.Unlock()
	}

	closeErr := w.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (w *Connection[R, W]) SetWriteDeadline(t time.Time) error {
	return w.c.SetWriteDeadline(t)
}

func (w *Connection[R, W]) SetReadDeadline(t time.Time) error {
	return w.c.SetReadDeadline(t)
}

func (w *Connection[R, W]) Write(msg *W) error {
	out, err := w.codec.Encode(msg)
	if err != nil {
		return xerr.Wrapf(err, "encode message")
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	var frame ws.Frame
	switch w.format {
	case FormatText:
		frame = ws.NewTextFrame(out)
	case FormatBinary:
		frame = ws.NewBinaryFrame(out)
	}
	if w.isClient {
		frame = ws.MaskFrameInPlace(frame)
	}

	if err := ws.WriteFrame(w.c, frame); err != nil {
		return xerr.Wrapf(err, "write frame")
	}
	return nil
}

// DecodeError wraps a codec failure so callers can tell an undecodable message
// apart from a dead connection and keep reading.
type DecodeError struct {
	error
}

func (w *Connection[R, W]) Read() (*R, error) {
	state := ws.StateServerSide
	if w.isClient {
		state = ws.StateClientSide
	}

	for {
		hdr, r, err := wsutil.NextReader(w.c, state)
		if err != nil {
			return nil, xerr.Wrapf(err, "next frame")
		}
		switch hdr.OpCode {
		case ws.OpClose:
			return nil, io.EOF

		case ws.OpPing:
			// Control frame payloads are capped at 125 bytes by RFC 6455 §5.5.
			// Drain r completely so subsequent NextReader calls stay frame-aligned,
			// and reply with a matching Pong per RFC 6455 §5.5.2.
			var payload []byte
			if hdr.Length > 0 {
				var err error
				payload, err = io.ReadAll(r)
				if err != nil {
					return nil, err
				}
			}
			pong := ws.NewPongFrame(payload)
			if w.isClient {
				pong = ws.MaskFrameInPlace(pong)
			}
			w.mu.Lock()
			_ = ws.WriteFrame(w.c, pong)
			w.mu.Unlock()
			continue

		case ws.OpPong:
			if hdr.Length > 0 {
				if _, err := io.Copy(io.Discard, r); err != nil {
					return nil, err
				}
			}
			continue

		case ws.OpBinary, ws.OpText:
			payload, err := io.ReadAll(r)
			if err != nil {
				return nil, err
			}
			msg, decErr := w.codec.Decode(payload)
			if decErr != nil {
				return nil, DecodeError{error: xerr.Wrapf(decErr, "decode message")}
			}
			return msg, nil

		default:
			if hdr.Length > 0 {
				if _, err := io.Copy(io.Discard, r); err != nil {
					return nil, err
				}
			}
			continue
		}
	}
}
