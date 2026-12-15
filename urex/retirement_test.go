// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

func TestNativeRetirementDuringData(t *testing.T) {
	for _, when := range []string{"inside callback", "after callback"} {
		t.Run(when, func(t *testing.T) {
			var core *zh2.Conn
			var held zh2.DataLoan
			var firstRequest, delivered bool
			p := oneOutputRecord(t)
			rt, _ := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					if s.ID() == 1 {
						firstRequest = true
					}
				},
				OnData: func(s zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
					core = s.Connection()
					core.Abort(zh2.ErrClosed)
					if !core.Closed() || core.Retired() {
						t.Errorf("before retain: closed=%t retired=%t", core.Closed(), core.Retired())
					}
					var err error
					held, err = chunk.Retain()
					if err != nil || string(held.Bytes()) != "edit" {
						t.Fatalf("retain: bytes=%q err=%v", held.Bytes(), err)
					}
					if when == "inside callback" {
						if err := held.Return(); err != nil {
							t.Fatal(err)
						}
						if core.Retired() {
							t.Error("retired while the callback still held its input")
						}
					}
					delivered = true
				},
			}}, nil)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			peerGET(t, rt, peer)
			poll(t, rt, func() bool { return firstRequest && p.Stats().Used.Records == 0 })
			fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/edit"}}
			peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 3, zh2.NewHpackEncoder(4096).Encode(nil, fields))
			peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 3, []byte("edit"))
			poll(t, rt, func() bool { return delivered })
			if when == "after callback" {
				if core.Retired() || string(held.Bytes()) != "edit" {
					t.Errorf("held loan: retired=%t bytes=%q", core.Retired(), held.Bytes())
				}
				if err := held.Return(); err != nil {
					t.Fatal(err)
				}
			}
			if !core.Retired() {
				t.Error("closed parent remained busy after callback and loan return")
			}
		})
	}
}

func TestNativeAbortDuringCompletion(t *testing.T) {
	var core *zh2.Conn
	var tickets [4]zh2.Ticket
	var completed, closed int
	cause := errors.New("response stopped")
	rt, _ := native(t, zh2.Options{
		Commands: len(tickets),
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			core = s.Connection()
			var err error
			tickets[0], err = s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			for i := 1; i < len(tickets); i++ {
				tickets[i], err = s.SendData([]byte("part"), i == len(tickets)-1)
				if err != nil {
					t.Fatal(err)
				}
			}
		},
		OnComplete: func(ticket zh2.Ticket) {
			r, ok := ticket.Observe()
			if completed == len(tickets) || ticket != tickets[completed] || !ok || !r.Done || !r.Released {
				t.Fatalf("completion %d: %+v, live=%t", completed, r, ok)
			}
			if completed == 0 {
				if r.Err != nil || r.WireWritten == 0 {
					t.Fatalf("HEADERS receipt: %+v", r)
				}
			} else if r.Err != cause || r.WireWritten != 0 {
				t.Fatalf("unsent DATA: %+v", r)
			}
			completed++
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			core.Abort(cause)
			if completed != len(tickets) || closed != 0 {
				t.Fatalf("Abort returned with %d completions and %d closes", completed, closed)
			}
		},
		OnClose: func(c *zh2.Conn, err error) {
			if c != core || err != cause || completed != len(tickets) {
				t.Fatalf("close after %d completions: %v", completed, err)
			}
			closed++
		},
	})
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	poll(t, rt, func() bool { return closed != 0 })
	if closed != 1 || !core.Retired() {
		t.Fatalf("closes=%d retired=%t", closed, core.Retired())
	}
}

func TestNativeDrainedEndNotifications(t *testing.T) {
	for _, tc := range []struct {
		name string
		tail []byte
		want error
	}{
		{"complete", nil, nil},
		{"partial frame", []byte{0, 0, 8}, zh2.ErrProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var core *zh2.Conn
			var cause error
			closes := 0
			rt, binding := native(t, zh2.Options{
				OnReady: func(c *zh2.Conn) { core = c },
				OnClose: func(_ *zh2.Conn, err error) { closes++; cause = err },
			})
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if _, err := peer.Write(zh2.ClientPreface); err != nil {
				t.Fatal(err)
			}
			peerInput(t, peer, zh2.FrameSettings, 0, 0, nil)
			poll(t, rt, func() bool { return core != nil })
			endpoint, ok := binding.Endpoint(core)
			if !ok {
				t.Fatal("missing HTTP/2 endpoint")
			}
			opts, err := binding.Configure(urex.DefaultRuntimeOptions())
			if err != nil {
				t.Fatal(err)
			}
			if err := core.Drain(time.Time{}); err != nil {
				t.Fatal(err)
			}
			poll(t, rt, core.Drained)
			// Output shutdown is queued. Put the parser at the exact EOF boundary
			// and end input before the runtime can deliver the output-end hook.
			if len(tc.tail) > 0 {
				if n, err := core.Input(tc.tail, 1); n != len(tc.tail) || err != iox.ErrWouldBlock {
					t.Fatalf("partial frame consumed %d bytes, err=%v", n, err)
				}
			}
			if err := opts.Stream.End(endpoint, urex.Input); err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return closes > 0 })
			if closes != 1 || cause != tc.want || core.Err() != tc.want || !core.Retired() {
				t.Fatalf("close=%v, calls=%d, core.Err()=%v, retired=%t, want %v", cause, closes, core.Err(), core.Retired(), tc.want)
			}
		})
	}
}

func TestNativeResumeCloseCause(t *testing.T) {
	mapped := errors.New("application resume policy")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"policy", urex.ErrPolicyGuard}, {"mapped", mapped}, {"custom", mapped},
		{"closed-during-success", zh2.ErrClosed}, {"earlier-abort", mapped}, {"earlier-clean-close", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allow := true
			p, err := urex.NewPolicy(urex.PolicyOptions[struct{}]{
				Residents: 1, Inbound: 1, Outbound: 1, Reservations: 16, ControlReservations: 4,
				Budget:         urex.Resources{Bytes: 65536, Blocks: 8, Records: 4, Spans: 8, Requests: 8, Receipts: 4, Waiters: 4},
				ControlReserve: urex.Resources{Requests: 2},
				Rules:          []urex.PolicyRule[struct{}]{{At: urex.ResumeFrontier, Check: func(urex.PolicyView[struct{}]) bool { return allow }}},
			})
			if err != nil {
				t.Fatal(err)
			}
			var core *zh2.Conn
			var cause error
			var closes int
			check := func(endpoint urex.Endpoint, f urex.Frontier) error {
				if allow {
					return p.Check(endpoint, f)
				}
				if tc.name == "custom" {
					return mapped
				}
				if tc.name == "earlier-abort" || tc.name == "earlier-clean-close" {
					core.Abort(tc.want)
				}
				err := p.Check(endpoint, f)
				if !errors.Is(err, urex.ErrPolicyGuard) || !core.Closed() || closes != 0 {
					t.Fatalf("during check: err=%v closed=%t callbacks=%d", err, core.Closed(), closes)
				}
				switch tc.name {
				case "mapped", "closed-during-success":
					if cause := core.Err(); cause != zh2.ErrClosed {
						t.Fatalf("before policy returned its cause: %v", cause)
					}
					core.NotifyClosed()
					if closes != 0 || core.Retired() {
						t.Fatal("close published before the check returned")
					}
					if tc.name == "mapped" {
						return mapped
					}
					return nil
				}
				return err
			}
			rt, binding := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: check, Core: zh2.Options{
				OnReady: func(c *zh2.Conn) { core = c },
				OnClose: func(_ *zh2.Conn, err error) { closes++; cause = err },
			}}, suppress)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if _, err = peer.Write([]byte(zh2.ClientPreface)); err != nil {
				t.Fatal(err)
			}
			peerInput(t, peer, zh2.FrameSettings, 0, 0, nil)
			poll(t, rt, func() bool { return core != nil })
			allow = false
			binding.Wake()
			poll(t, rt, func() bool { return closes > 0 })
			core.NotifyClosed()
			if closes != 1 || cause != tc.want || core.Err() != tc.want {
				t.Fatalf("OnClose=%v (%d calls), Conn.Err=%v, want %v", cause, closes, core.Err(), tc.want)
			}
		})
	}
}

func TestNativeOutputCloseCause(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire int
		want error
	}{
		{"send refusal", 0, urex.ErrPolicyGuard},
		{"send refusal after prefix", 8192, urex.ErrPolicyGuard},
		{"reservation deadline", 0, urex.ErrDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var headers, body zh2.Ticket
			var stream zh2.StreamRef
			var endpoint urex.Endpoint
			var cause error
			var completed, closed int
			armed := false
			p := outputPolicy(t, 1, urex.PolicyRule[struct{}]{At: urex.SendFrontier, Check: func(urex.PolicyView[struct{}]) bool {
				if !armed || tc.want != urex.ErrPolicyGuard {
					return true
				}
				r, _ := body.Observe()
				return r.WireWritten < tc.wire
			}})
			rt, binding := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnComplete: func(tk zh2.Ticket) {
					switch tk {
					case headers:
						armed = true
						if tc.want == urex.ErrDeadline {
							// The owner has checked resume and will next reserve DATA.
							if err := p.Deadline(endpoint, time.Now().Add(-time.Second)); err != nil {
								t.Fatal(err)
							}
						}
						if err := tk.Return(); err != nil {
							t.Fatal(err)
						}
					case body:
						completed++
					}
				},
				OnClose: func(_ *zh2.Conn, err error) { closed++; cause = err },
			}}, nil)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			peerGET(t, rt, peer)
			poll(t, rt, func() bool { return stream.Valid() })
			core := stream.Connection()
			var ok bool
			if endpoint, ok = binding.Endpoint(core); !ok {
				t.Fatal("missing HTTP/2 endpoint")
			}
			headers, err = stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("response"), 2048)
			body, err = stream.SendData(payload, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if _, held := body.Observe(); held {
					_ = body.Return()
				}
			})
			if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
				t.Fatalf("response headers: %+v", f)
			}
			wire := pollPeer(t, rt, func() ([]byte, error) { return io.ReadAll(peer) })
			frame := make([]byte, zh2.FrameSize(len(payload)))
			zh2.EncodeFrame(frame, zh2.FrameData, zh2.FlagEndStream, 1, payload)
			if !bytes.Equal(wire, frame[:tc.wire]) {
				t.Errorf("peer received %d bytes, want exact %d-byte DATA prefix", len(wire), tc.wire)
			}
			poll(t, rt, func() bool { return closed != 0 })
			core.NotifyClosed()
			want := zh2.Result{Done: true, Released: true, WireWritten: tc.wire, Written: max(0, tc.wire-9), Err: tc.want}
			if r, ok := body.Observe(); !ok || r != want || completed != 1 {
				t.Errorf("DATA result %+v, valid=%t notifications=%d, want %+v", r, ok, completed, want)
			}
			if closed != 1 || cause != tc.want || core.Err() != tc.want || core.Retired() {
				t.Errorf("close=%v calls=%d core.Err()=%v retired=%t, want %v with ticket held", cause, closed, core.Err(), core.Retired(), tc.want)
			}
			if err := body.Return(); err != nil || !core.Retired() {
				t.Fatalf("final ticket return=%v retired=%t", err, core.Retired())
			}
			poll(t, rt, func() bool { return p.Stats().Residents == 0 })
			if _, live := binding.Connection(endpoint); live || p.Stats().Used != (urex.Resources{}) {
				t.Errorf("retired endpoint live=%t resources=%+v", live, p.Stats().Used)
			}
		})
	}
}

func TestNativeClosedParentParksWithRetainedData(t *testing.T) {
	var core *zh2.Conn
	var loan zh2.DataLoan
	closed, wakes := 0, 0
	rt, _ := native(t, zh2.Options{Wake: func() { wakes++ }, OnClose: func(*zh2.Conn, error) { closed++ },
		OnData: func(s zh2.StreamRef, d zh2.DataChunk, _ bool) {
			core = s.Connection()
			var err error
			loan, err = d.Retain()
			if err != nil {
				t.Fatal(err)
			}
		}})
	defer func() { _ = loan.Return() }()
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	fields := zh2.NewHpackEncoder(4096).Encode(nil, []zh2.Header{
		{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"},
	})
	p := append([]byte(nil), zh2.ClientPreface...)
	for _, f := range []zh2.Frame{{Type: zh2.FrameSettings},
		{Type: zh2.FrameHeaders, Flags: zh2.FlagEndHeaders, StreamID: 1, Payload: fields},
		{Type: zh2.FrameData, StreamID: 1, Payload: []byte("held")}} {
		off := len(p)
		p = append(p, make([]byte, zh2.FrameSize(len(f.Payload)))...)
		zh2.EncodeFrame(p[off:], f.Type, f.Flags, f.StreamID, f.Payload)
	}
	if _, err := peer.Write(p); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return core != nil })
	core.Abort(zh2.ErrClosed)
	poll(t, rt, func() bool { return closed == 1 })
	// Allow native cancellation to settle, but a held protocol loan must not
	// keep a Driver runnable by repeatedly waking itself during cleanup.
	var backoff iox.Backoff
	backoff.SetMax(time.Millisecond)
	due := time.Now().Add(time.Second)
	for {
		err := rt.Poll()
		if err == iox.ErrWouldBlock {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !time.Now().Before(due) {
			t.Fatalf("closed parent never parked: wakes=%d", wakes)
		}
		backoff.Wait()
	}
	if string(loan.Bytes()) != "held" || core.Retired() {
		t.Fatal("parking lost the retained DATA obligation")
	}
	before := wakes
	for range 4 {
		if err := rt.Poll(); err != nil && err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
	}
	if wakes != before {
		t.Fatal("idle cleanup issued an unnecessary wake")
	}
	if err := loan.Return(); err != nil || wakes == before {
		t.Fatalf("loan return did not wake retirement: %v", err)
	}
	if err := rt.Shutdown(); err != nil {
		t.Fatal(err)
	}
}
