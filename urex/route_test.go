// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/cove"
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
	parent                    *zh2.Conn
	granted                   bool
	opened, blocked, returned int
	stream                    zh2.StreamRef
	inputDone                 bool
	wait                      *kont.Suspension[struct{}]
	body                      []byte
	headersSent               bool
	activations               int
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

func (c *healthCall) stop() {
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
	c.body = nil
	return nil
}

func (call *healthCall) service(t *testing.T, mode string) (zh2.Options, *urex.Driver) {
	direct := mode == "handwritten" || mode == "direct"
	permit := cove.ExprAtom(func(v bool) bool { return v })
	cancel := func() {
		call.stop()
		if err := call.stream.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
	}
	work, err := urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stopping bool) urex.DriverState {
		if stopping {
			call.stop()
			return urex.DriverState{Retired: true}
		}
		if call.body != nil {
			if !cove.NeedExpr(call.granted, permit) {
				cancel()
				return urex.DriverState{}
			}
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
		call.inputDone = end
		if direct && end {
			call.answer(&healthBody)
		}
		for call.wait != nil {
			view, ok := cove.CheckSuspensionExpr(call.granted, call.wait, permit)
			if !ok {
				cancel()
				return
			}
			_, next, err := takt.AdvanceSuspension(call, view)
			call.wait = next.Suspension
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
		if !direct {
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
		OnReset: func(s zh2.StreamRef, _ uint32) {
			if s == call.stream {
				call.stop()
			}
		},
		OnClose: func(*zh2.Conn, error) { call.stop() },
		OnComplete: func(ticket zh2.Ticket) {
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != nil {
				t.Fatalf("result %+v", r)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			call.returned++
			if call.body != nil {
				_ = work.Wake()
			}
		},
	}
	if mode == "handwritten" {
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

func TestNativeRouteRetry(t *testing.T) {
	for _, mode := range []string{"handwritten", "direct", "session", "revoke", "withdraw", "reset"} {
		t.Run(mode, func(t *testing.T) {
			call := healthCall{granted: true}
			core, work := call.service(t, mode)
			p := oneOutputRecord(t)
			rt, b := nativeWith(t, h2urex.Options{Residents: 1, Core: core, Policy: p, Check: p.Check}, func(bind urex.Middleware) urex.Handler {
				if mode == "session" {
					// Filtering transport notifications must leave both drivers live.
					return suppress(urex.Chain(work.Middleware(), bind))
				}
				return urex.Apply(urex.NoopHandler{}, work.Middleware(), bind)
			})
			peer := dialResident(t, listen(t, rt))
			for range 2 {
				if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings {
					t.Fatalf("opening frame %d", f.Type)
				}
			}
			peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
			poll(t, rt, func() bool { return call.parent != nil })
			release := holdOutputRecord(t, rt, b, p, call.parent)
			encoder := zh2.NewHpackEncoder(4096)
			request := []zh2.Header{{Name: ":method", Value: "HEAD"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/healthz?live"}}
			const last = zh2.FlagEndHeaders | zh2.FlagEndStream
			peerInput(t, peer, zh2.FrameHeaders, last, 1, encoder.Encode(nil, request))
			request[0].Value = "GET"
			peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 3, encoder.Encode(nil, request))
			poll(t, rt, func() bool { return call.opened == 2 })
			suspended := mode != "handwritten" && mode != "direct"
			if call.activations != 0 || suspended != (call.wait != nil) {
				t.Fatal("GET advanced before input ended")
			}
			call.granted = mode != "revoke"
			peerInput(t, peer, zh2.FrameHeaders, last, 3, encoder.Encode(nil, []zh2.Header{{Name: "x-end", Value: "ok"}}))
			if mode == "revoke" {
				poll(t, rt, func() bool { return call.wait == nil })
			} else {
				poll(t, rt, func() bool { return call.blocked != 0 })
				if mode == "withdraw" {
					call.granted = false
				} else if mode == "reset" {
					peerInput(t, peer, zh2.FrameRSTStream, 0, 3, []byte{0, 0, 0, byte(zh2.ErrCodeCancel)})
					poll(t, rt, func() bool { return call.body == nil })
				}
			}
			release()
			if mode == "revoke" || mode == "reset" || mode == "withdraw" {
				poll(t, rt, func() bool { return call.returned == 1 && call.body == nil })
				if call.opened != 2 || call.wait != nil || call.body != nil || call.headersSent || (mode == "revoke") != (call.activations == 0) {
					t.Fatalf("stopped call %+v", call)
				}
				return
			}
			for _, want := range []struct {
				kind, flags uint8
				id          uint32
				body        string
			}{
				{zh2.FrameHeaders, last, 1, "\x88"},
				{zh2.FrameHeaders, zh2.FlagEndHeaders, 3, "\x88"},
				{zh2.FrameData, zh2.FlagEndStream, 3, "ok\n"},
			} {
				f := peerOutput(t, rt, peer)
				if f.Type != want.kind || f.Flags != want.flags || f.StreamID != want.id || string(f.Payload) != want.body {
					t.Fatalf("frame %+v, want %+v", f, want)
				}
			}
			poll(t, rt, func() bool { return call.returned == 3 })
			if call.opened != 2 || call.activations != 1 || call.blocked != 2 || call.wait != nil || call.body != nil {
				t.Fatalf("call %+v", call)
			}
		})
	}
}
