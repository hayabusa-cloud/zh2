// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"net"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/cove/step"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

// The service has one deferred GET and one immediate HEAD. The GET role
// ends when it hands its answer to the owner. The owner can still owe both
// commands, DATA alone, or just a ticket.
type healthProbe struct{}

type healthCall struct {
	parent          *zh2.Conn
	granted         bool
	opened, blocked int
	stream          zh2.StreamRef // GET work until cancellation or DATA admission
	chunks          int
	inputDone       bool
	wait            *kont.Suspension[struct{}]
	body            []byte
	headersSent     bool
	activations     int
}

func (c *healthCall) Dispatch(op kont.Operation) (kont.Resumed, error) {
	switch op := op.(type) {
	case sess.Recv[healthProbe]:
		if !c.inputDone {
			return nil, iox.ErrWouldBlock
		}
		return healthProbe{}, nil
	case sess.Send[*[3]byte]:
		c.answer(op.Value)
	case sess.Close:
	default:
		panic("unexpected health operation")
	}
	return struct{}{}, nil
}

var healthy = []zh2.Header{{Name: ":status", Value: "200"}}
var healthBody = [...]byte{'o', 'k', '\n'}

func (c *healthCall) answer(body *[3]byte) {
	c.activations++
	c.body = body[:]
}

func (c *healthCall) clear() {
	c.stream = zh2.StreamRef{}
	if c.wait != nil {
		c.wait.Discard()
		c.wait = nil
	}
	c.body = nil
}

func (c *healthCall) offer() error {
	if !c.headersSent {
		if _, err := c.stream.SendHeaders(healthy, false); err != nil {
			return err
		}
		c.headersSent = true
	}
	if _, err := c.stream.SendData(c.body, true); err != nil {
		return err
	}
	c.clear()
	return nil
}

type healthRoute uint8

const (
	handwrittenRoute healthRoute = iota
	directRoute
	sessionRoute
)

func (call *healthCall) service(t *testing.T, handler healthRoute, returned func(zh2.Result)) (zh2.Options, *urex.Driver) {
	cancel := func() {
		stream := call.stream
		call.clear()
		if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
	}
	work, err := urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stopping bool) urex.DriverState {
		if stopping {
			call.clear()
			return urex.DriverState{Retired: true}
		}
		if !call.granted && call.stream != (zh2.StreamRef{}) {
			cancel()
		} else if call.body != nil {
			switch err := call.offer(); err {
			case nil:
			case iox.ErrWouldBlock:
				call.blocked++
			default:
				t.Fatal(err)
			}
		}
		return urex.DriverState{}
	}})
	if err != nil {
		t.Fatal(err)
	}
	advance := func(end bool) {
		view := step.Observe(call.granted, call.wait)
		if !view.Ask() {
			cancel()
			return
		}
		call.inputDone = end
		if handler != sessionRoute && end {
			call.answer(&healthBody)
		}
		for !view.Completed() {
			var err error
			_, view, err = takt.AdvanceSuspension(call, view)
			call.wait = view.Suspension
			if err == iox.ErrWouldBlock {
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if call.body != nil {
			_ = work.Wake()
		}
	}
	open := func(s zh2.StreamRef, method, raw string, end bool) {
		call.opened++
		if path, _, _ := strings.Cut(raw, "?"); path != "/healthz" {
			t.Fatal("wrong path")
		}
		if method == "HEAD" {
			if _, err := s.SendHeaders(healthy, true); err != nil {
				t.Fatal(err)
			}
			return
		}
		call.stream = s
		if handler == sessionRoute {
			_, call.wait = takt.Step(sess.ExprRecvBind(func(healthProbe) kont.Expr[struct{}] {
				return sess.ExprSendThen(&healthBody, sess.ExprCloseDone(struct{}{}))
			}))
		}
		advance(end)
	}
	trailers := func(s zh2.StreamRef, fields []zh2.Header, end bool) {
		if s != call.stream || !end || len(fields) != 1 || fields[0].Name != "x-end" {
			t.Fatal("misrouted trailers")
		}
		advance(end)
	}
	core := zh2.Options{
		Commands: 1,
		OnReady:  func(c *zh2.Conn) { call.parent = c },
		OnData: func(s zh2.StreamRef, _ zh2.DataChunk, end bool) {
			if s != call.stream {
				return
			}
			call.chunks++
			if end {
				advance(true)
			}
		},
		OnReset: func(s zh2.StreamRef, _ uint32) {
			if s == call.stream {
				call.clear()
			}
		},
		OnClose: func(*zh2.Conn, error) { call.clear() },
		OnComplete: func(ticket zh2.Ticket) {
			r, ok := ticket.Observe()
			if !ok || !r.Done || !r.Released {
				t.Fatalf("result %+v", r)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if call.body != nil {
				_ = work.Wake()
			}
			returned(r)
		},
	}
	if handler == handwrittenRoute {
		core.OnHeaders = func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			var method, host, raw string
			for _, h := range fields {
				switch h.Name {
				case ":method":
					method = h.Value
				case ":authority":
					host = h.Value
				case ":path":
					raw = h.Value
				}
			}
			if method == "" {
				trailers(s, fields, end)
				return
			}
			if host != "localhost" {
				t.Fatal("wrong site")
			}
			open(s, method, raw, end)
		}
		return core, work
	}
	site := func(next route.Handler) route.Handler {
		return func(s zh2.StreamRef, target route.Target, end bool) {
			if host, _ := target.Authority(); host != "localhost" || target.Form() != route.Path {
				t.Fatal("wrong site or form")
			}
			next(s, target, end)
		}
	}
	serve := func(s zh2.StreamRef, target route.Target, end bool) {
		open(s, target.Method(), target.RawPath(), end)
	}
	core.OnHeaders = route.Apply(serve, site).Wrap(trailers)
	return core, work
}

// HEAD takes the only command slot. Hold output so GET can reach its
// receive or send wait without an unrelated ticket return.
func openHealthRequests(t *testing.T, rt *urex.Runtime, b *h2urex.Binding, p *urex.Policy[struct{}], call *healthCall) (peer net.Conn, trailers, release func()) {
	t.Helper()
	peer = dialResident(t, listen(t, rt))
	for range 2 {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings {
			t.Fatalf("opening frame %d", f.Type)
		}
	}
	peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	poll(t, rt, func() bool { return call.parent != nil })
	release = holdOutputRecord(t, rt, b, p, call.parent)
	encoder := zh2.NewHpackEncoder(4096)
	request := []zh2.Header{
		{Name: ":method", Value: "HEAD"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/healthz?live"},
	}
	const last = zh2.FlagEndHeaders | zh2.FlagEndStream
	peerInput(t, peer, zh2.FrameHeaders, last, 1, encoder.Encode(nil, request))
	request[0].Value = "GET"
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 3, encoder.Encode(nil, request))
	poll(t, rt, func() bool { return call.opened == 2 })
	trailers = func() {
		peerInput(t, peer, zh2.FrameHeaders, last, 3, encoder.Encode(nil, []zh2.Header{{Name: "x-end", Value: "ok"}}))
	}
	return peer, trailers, release
}

func TestNativeRouteRetry(t *testing.T) {
	type interruption uint8
	const (
		serve interruption = iota
		revokeWhileWaiting
		revokeOnEnd
		revokeBeforeHeaders
		revokeBeforeData
		peerReset
		peerResetAfterData
	)
	for _, test := range []struct {
		name    string
		handler healthRoute
		stop    interruption
		dataEnd bool
	}{
		{name: "handwritten", handler: handwrittenRoute},
		{name: "direct", handler: directRoute},
		{name: "session", handler: sessionRoute},
		{name: "direct-data-end", handler: directRoute, dataEnd: true},
		{name: "session-data-end", handler: sessionRoute, dataEnd: true},
		{name: "revoke-wait", handler: sessionRoute, stop: revokeWhileWaiting},
		{name: "direct-wait", handler: directRoute, stop: revokeWhileWaiting},
		{name: "revoke", handler: sessionRoute, stop: revokeOnEnd},
		{name: "direct-revoke", handler: directRoute, stop: revokeOnEnd},
		{name: "handwritten-revoke", handler: handwrittenRoute, stop: revokeOnEnd},
		{name: "revoke-data-end", handler: sessionRoute, stop: revokeOnEnd, dataEnd: true},
		{name: "withdraw", handler: sessionRoute, stop: revokeBeforeHeaders},
		{name: "withdraw-data", handler: sessionRoute, stop: revokeBeforeData},
		{name: "reset", handler: sessionRoute, stop: peerReset},
		{name: "reset-data", handler: sessionRoute, stop: peerResetAfterData},
	} {
		t.Run(test.name, func(t *testing.T) {
			call := healthCall{granted: true}
			returned := 0
			core, work := call.service(t, test.handler, func(r zh2.Result) {
				returned++
				if test.stop == peerResetAfterData && returned == 3 {
					if r.Err != zh2.ErrStreamReset || r.Written != 0 || r.WireWritten != 0 {
						t.Errorf("reset DATA result %+v", r)
					}
				} else if r.Err != nil {
					t.Errorf("command %d result %+v", returned, r)
				}
				// Returning the GET headers ticket schedules the DATA retry.
				// Revoke before the owner runs that turn.
				if test.stop == revokeBeforeData && returned == 2 {
					if !call.headersSent || call.body == nil {
						t.Fatal("expected only DATA to be pending")
					}
					call.granted = false
				}
			})
			p := oneOutputRecord(t)
			rt, b := nativeWith(t, h2urex.Options{Residents: 1, Core: core, Policy: p, Check: p.Check}, func(bind urex.Middleware) urex.Handler {
				if test.handler == sessionRoute {
					// Filtering transport notifications must leave both drivers live.
					return suppress(urex.Chain(work.Middleware(), bind))
				}
				return urex.Apply(urex.NoopHandler{}, work.Middleware(), bind)
			})
			peer, endGET, release := openHealthRequests(t, rt, b, p, &call)
			wait := call.wait
			if test.dataEnd {
				// Only END_STREAM distinguishes these two empty DATA frames.
				peerInput(t, peer, zh2.FrameData, 0, 3, nil)
				poll(t, rt, func() bool { return call.chunks == 1 })
				endGET = func() { peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 3, nil) }
			}
			if call.activations != 0 || (test.handler == sessionRoute) != (wait != nil) || call.wait != wait {
				t.Fatal("GET advanced before input ended")
			}
			revoke := func() {
				call.granted = false
				if err := work.Wake(); err != nil {
					t.Fatal(err)
				}
			}
			blockReply := func() {
				endGET()
				poll(t, rt, func() bool { return call.blocked != 0 })
			}
			checkStopped := func(wantActivations int) {
				t.Helper()
				poll(t, rt, func() bool { return call.stream == (zh2.StreamRef{}) })
				if wait != nil && wait.TryDiscard() {
					t.Fatal("GET receive still live after cancellation")
				}
				if returned != 0 || call.headersSent || call.wait != nil || call.body != nil || call.activations != wantActivations {
					t.Fatalf("stopped call %+v, returned %d", call, returned)
				}
			}
			checkFinished := func(wantTickets int) {
				t.Helper()
				poll(t, rt, func() bool { return returned == wantTickets })
				if call.opened != 2 || call.activations != 1 || call.blocked != 2 || call.stream != (zh2.StreamRef{}) || call.wait != nil || call.body != nil {
					t.Fatalf("call %+v", call)
				}
			}
			resetGET := func() {
				peerInput(t, peer, zh2.FrameRSTStream, 0, 3, zh2.EncodeRSTStream(zh2.ErrCodeCancel))
			}
			switch test.stop {
			case revokeWhileWaiting:
				revoke()
				checkStopped(0)
			case revokeOnEnd:
				call.granted = false
				endGET()
				checkStopped(0)
			case revokeBeforeHeaders:
				blockReply()
				revoke()
				checkStopped(1)
			case peerReset:
				blockReply()
				resetGET()
				checkStopped(1)
			case peerResetAfterData:
				// With no stream credit, DATA can take the command slot
				// but cannot reach the wire before the peer resets GET.
				settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
				peerInput(t, peer, zh2.FrameSettings, 0, 0, settings)
				blockReply()
				release()
				poll(t, rt, func() bool { return returned == 2 && call.stream == (zh2.StreamRef{}) })
				resetGET()
				checkFinished(3)
				return
			case serve, revokeBeforeData:
				blockReply()
			}
			checkHeaders := func(f zh2.Frame, stream uint32, flags uint8) {
				t.Helper()
				if f.Type != zh2.FrameHeaders || f.StreamID != stream || f.Flags != flags || string(f.Payload) != "\x88" {
					t.Fatalf("want :status 200 on stream %d with flags %#x, got %+v", stream, flags, f)
				}
			}
			checkCancel := func(f zh2.Frame) {
				t.Helper()
				if code, err := zh2.ParseRSTStream(f); f.Type != zh2.FrameRSTStream || f.StreamID != 3 || err != nil || code != zh2.ErrCodeCancel {
					t.Fatalf("GET reset %+v", f)
				}
			}
			release()
			head := peerOutput(t, rt, peer)
			stopped := test.stop != serve && test.stop != revokeBeforeData
			if stopped && test.stop != peerReset {
				reset := peerOutput(t, rt, peer)
				if head.StreamID == 3 {
					head, reset = reset, head
				}
				checkCancel(reset)
			}
			checkHeaders(head, 1, zh2.FlagEndHeaders|zh2.FlagEndStream)
			if stopped {
				poll(t, rt, func() bool { return returned == 1 })
				return
			}
			checkHeaders(peerOutput(t, rt, peer), 3, zh2.FlagEndHeaders)
			lastFrame := peerOutput(t, rt, peer)
			wantTickets := 3
			if test.stop == revokeBeforeData {
				checkCancel(lastFrame)
				wantTickets = 2
			} else if lastFrame.Type != zh2.FrameData || lastFrame.StreamID != 3 || lastFrame.Flags != zh2.FlagEndStream || string(lastFrame.Payload) != "ok\n" {
				t.Fatalf("GET body %+v", lastFrame)
			}
			checkFinished(wantTickets)
		})
	}
}
