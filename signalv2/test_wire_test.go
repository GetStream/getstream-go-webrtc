package signalv2

import (
	"context"
	"fmt"

	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
)

// Test-only decoded views of the 1-byte typed wire frames.
type testSfuRequest struct {
	Attach      *signalv2pb.Attach
	Publish     *signalv2pb.Publish
	Subscribe   *signalv2pb.Subscribe
	Close       *signalv2pb.Close
	CustomEvent *CustomEvent
}

func (r *testSfuRequest) GetAttach() *signalv2pb.Attach       { return r.Attach }
func (r *testSfuRequest) GetPublish() *signalv2pb.Publish     { return r.Publish }
func (r *testSfuRequest) GetSubscribe() *signalv2pb.Subscribe { return r.Subscribe }
func (r *testSfuRequest) GetClose() *signalv2pb.Close         { return r.Close }
func (r *testSfuRequest) GetCustomEvent() *CustomEvent        { return r.CustomEvent }

type testSfuEvent struct {
	Attached      *signalv2pb.Attached
	CallState     *signalv2pb.CallState
	SessionUpdate *signalv2pb.SessionUpdate
	Migrate       *signalv2pb.Migrate
	Close         *signalv2pb.Close
	CustomEvent   *CustomEvent
}

func (e *testSfuEvent) GetAttached() *signalv2pb.Attached           { return e.Attached }
func (e *testSfuEvent) GetCallState() *signalv2pb.CallState         { return e.CallState }
func (e *testSfuEvent) GetSessionUpdate() *signalv2pb.SessionUpdate { return e.SessionUpdate }
func (e *testSfuEvent) GetMigrate() *signalv2pb.Migrate             { return e.Migrate }
func (e *testSfuEvent) GetClose() *signalv2pb.Close                 { return e.Close }
func (e *testSfuEvent) GetCustomEvent() *CustomEvent                { return e.CustomEvent }

func testMarshalEventInto(dst []byte, ev *testSfuEvent) ([]byte, error) {
	switch {
	case ev.Attached != nil:
		return MarshalTypedFrameInto(dst, FrameAttached, ev.Attached)
	case ev.CallState != nil:
		return MarshalTypedFrameInto(dst, FrameCallState, ev.CallState)
	case ev.SessionUpdate != nil:
		return MarshalTypedFrameInto(dst, FrameSessionUpdate, ev.SessionUpdate)
	case ev.Migrate != nil:
		return MarshalTypedFrameInto(dst, FrameMigrate, ev.Migrate)
	case ev.Close != nil:
		return MarshalTypedFrameInto(dst, FrameServerClose, ev.Close)
	case ev.CustomEvent != nil:
		return EncodeCustomEventInto(dst, FrameServerEvent, ev.CustomEvent.Name, ev.CustomEvent.Data)
	default:
		return nil, fmt.Errorf("empty testSfuEvent")
	}
}

func testMarshalEvent(ev *testSfuEvent) ([]byte, error) {
	return testMarshalEventInto(nil, ev)
}

func testMarshalRequestInto(dst []byte, req *testSfuRequest) ([]byte, error) {
	switch {
	case req.Attach != nil:
		return MarshalTypedFrameInto(dst, FrameAttach, req.Attach)
	case req.Publish != nil:
		return MarshalTypedFrameInto(dst, FramePublish, req.Publish)
	case req.Subscribe != nil:
		return MarshalTypedFrameInto(dst, FrameSubscribe, req.Subscribe)
	case req.Close != nil:
		return MarshalTypedFrameInto(dst, FrameClientClose, req.Close)
	case req.CustomEvent != nil:
		return EncodeCustomEventInto(dst, FrameClientEvent, req.CustomEvent.Name, req.CustomEvent.Data)
	default:
		return nil, fmt.Errorf("empty testSfuRequest")
	}
}

func testMarshalRequest(req *testSfuRequest) ([]byte, error) {
	return testMarshalRequestInto(nil, req)
}

func (c *ClientConn) testSendReq(ctx context.Context, req *testSfuRequest) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	b, err := testMarshalRequestInto(c.txBuf[:0], req)
	if err != nil {
		return err
	}
	c.txBuf = b[:0]
	return c.fc.WriteFrame(ctx, b)
}

func (c *ClientConn) testReadEvent(ctx context.Context) (*testSfuEvent, error) {
	b, err := c.ReadRawFrame(ctx)
	if err != nil {
		return nil, err
	}
	return testUnmarshalEvent(b)
}

func testUnmarshalRequest(b []byte) (*testSfuRequest, error) {
	if len(b) == 0 {
		return nil, ErrInvalid
	}
	switch b[0] {
	case FrameAttach:
		m := &signalv2pb.Attach{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuRequest{Attach: m}, nil
	case FramePublish:
		m := &signalv2pb.Publish{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuRequest{Publish: m}, nil
	case FrameSubscribe:
		m := &signalv2pb.Subscribe{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuRequest{Subscribe: m}, nil
	case FrameClientClose:
		m := &signalv2pb.Close{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuRequest{Close: m}, nil
	case FrameClientEvent:
		ce, err := DecodeCustomEvent(b[1:], true)
		if err != nil {
			return nil, err
		}
		return &testSfuRequest{CustomEvent: &ce}, nil
	default:
		return nil, fmt.Errorf("%w: unexpected client frame type 0x%02x", ErrInvalid, b[0])
	}
}

func testUnmarshalEvent(b []byte) (*testSfuEvent, error) {
	if len(b) == 0 {
		return nil, ErrInvalid
	}
	switch b[0] {
	case FrameAttached:
		m := &signalv2pb.Attached{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuEvent{Attached: m}, nil
	case FrameCallState:
		m := &signalv2pb.CallState{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuEvent{CallState: m}, nil
	case FrameSessionUpdate:
		m := &signalv2pb.SessionUpdate{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuEvent{SessionUpdate: m}, nil
	case FrameMigrate:
		m := &signalv2pb.Migrate{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuEvent{Migrate: m}, nil
	case FrameServerClose:
		m := &signalv2pb.Close{}
		if err := m.UnmarshalVT(b[1:]); err != nil {
			return nil, err
		}
		return &testSfuEvent{Close: m}, nil
	case FrameServerEvent:
		ce, err := DecodeCustomEvent(b[1:], true)
		if err != nil {
			return nil, err
		}
		return &testSfuEvent{CustomEvent: &ce}, nil
	default:
		return nil, fmt.Errorf("%w: unexpected server frame type 0x%02x", ErrInvalid, b[0])
	}
}
