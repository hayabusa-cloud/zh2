// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

func TestNativeReceiptAfterCleanAbort(t *testing.T) {
	var stream zh2.StreamRef
	var stopped bool
	p := outputPolicy(t, 1, urex.PolicyRule[struct{}]{
		At: urex.ResumeFrontier,
		Check: func(urex.PolicyView[struct{}]) bool {
			if stopped {
				t.Error("resume check after clean abort")
			}
			return !stopped
		},
	})
	var events urex.ServeMux
	events.OnError(func(_ context.Context, err error) { t.Errorf("transport error: %v", err) })
	var closes, completions int
	rt, binding := nativeWith(t, h2urex.Options{
		Residents: 1, Policy: p, Check: p.Check,
		Core: zh2.Options{
			OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
			OnComplete: func(ticket zh2.Ticket) {
				completions++
				if r, ok := ticket.Observe(); !ok || !r.Done || !r.Released {
					t.Fatalf("receipt result %+v, valid=%t", r, ok)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			},
			OnClose: func(_ *zh2.Conn, err error) {
				closes++
				if err != nil {
					t.Errorf("close cause: %v", err)
				}
			},
		},
	}, func(bind urex.Middleware) urex.Handler { return bind(&events) })
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	poll(t, rt, func() bool { return stream.Valid() && p.Stats().Used.Records == 0 })
	core := stream.Connection()
	if _, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
		t.Fatal(err)
	}
	// Stop between owner turns while the binding still owes the write result.
	poll(t, rt, func() bool { return p.Stats().Used.Receipts == 1 })
	core.Abort(nil)
	stopped = true
	if _, ok := binding.Endpoint(core); !ok || !core.Closed() || completions != 0 {
		t.Fatal("expected a closed core with an attached endpoint and outstanding receipt")
	}
	poll(t, rt, func() bool { return core.Retired() && p.Stats().Residents == 0 })
	if completions != 1 || closes != 1 || p.Stats().Used != (urex.Resources{}) {
		t.Fatalf("completions=%d closes=%d resources=%+v", completions, closes, p.Stats().Used)
	}
}

func TestNativeFinalPrefixAfterStop(t *testing.T) {
	custom := errors.New("application declined resume")
	guard := errors.New("HTTP/2 guard declined the next record")
	earlier := errors.New("parent already stopped")
	for _, tc := range []struct {
		name      string
		peerBytes int
		denial    error
		prior     error
	}{
		{"queued record", 0, nil, nil},
		{"unobserved send completion", 8192, nil, nil},
		{"policy refusal", 8192, urex.ErrPolicyGuard, nil},
		{"custom refusal", 8192, custom, nil},
		{"HTTP/2 guard after first record", 8192, guard, nil},
		{"explicit closed refusal", 8192, zh2.ErrClosed, nil},
		{"earlier parent cause", 8192, custom, earlier},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allow := true
			p := outputPolicy(t, 1, urex.PolicyRule[struct{}]{At: urex.ResumeFrontier, Check: func(urex.PolicyView[struct{}]) bool { return allow }})
			var atResume func() error
			var resumeErr error
			var stream zh2.StreamRef
			var body zh2.Ticket
			var callbacks []zh2.Result
			var closes []error
			check := func(e urex.Endpoint, f urex.Frontier) error {
				if f == urex.ResumeFrontier && atResume != nil {
					step := atResume
					atResume = nil
					return step()
				}
				return p.Check(e, f)
			}
			rt, binding := nativeWith(t, h2urex.Options{
				Residents: 1, Policy: p, Check: check,
				Core: zh2.Options{
					Check: func(e zh2.Event) error {
						if e.Frontier == zh2.ResumeFrontier {
							return resumeErr
						}
						return nil
					},
					OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
					OnComplete: func(tk zh2.Ticket) {
						if tk == body {
							r, ok := tk.Observe()
							if !ok {
								t.Fatal("stale DATA ticket in completion")
							}
							callbacks = append(callbacks, r)
						} else if err := tk.Return(); err != nil {
							t.Fatal(err)
						}
					},
					OnClose: func(_ *zh2.Conn, err error) { closes = append(closes, err) },
				},
			}, nil)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			peerGET(t, rt, peer)
			poll(t, rt, func() bool { return stream.Valid() })
			core := stream.Connection()
			endpoint, ok := binding.Endpoint(core)
			if !ok {
				t.Fatal("missing endpoint")
			}
			opts, err := binding.Configure(urex.DefaultRuntimeOptions())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
				t.Fatal(err)
			}
			if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders {
				t.Fatalf("got frame %d before DATA", f.Type)
			}
			poll(t, rt, func() bool { return p.Stats().Used.Records == 0 })

			payload := bytes.Repeat([]byte("response"), 2048)
			expected := make([]byte, zh2.FrameSize(len(payload)))
			zh2.EncodeFrame(expected, zh2.FrameData, zh2.FlagEndStream, 1, payload)
			body, err = stream.SendData(payload, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if _, ok := body.Observe(); ok {
					_ = body.Return()
				}
			})
			poll(t, rt, func() bool { return p.Stats().Used.Records == 1 })
			assertWaiting := func() {
				t.Helper()
				r, ok := body.Observe()
				if !ok || r != (zh2.Result{Released: true}) || len(callbacks) != 0 {
					t.Fatalf("before host accounting: ticket %+v, valid=%t callbacks=%v", r, ok, callbacks)
				}
			}
			assertWaiting()
			if tc.peerBytes == 0 {
				if err := opts.Stream.Abort(endpoint); err != nil {
					t.Fatal(err)
				}
			} else {
				// The native pump submits before the protocol driver runs. Flush the
				// published SQEs on the owner, leaving all CQEs for Runtime.Poll.
				atResume = func() error {
					if n, err := rt.Ring().Wait(nil); n != 0 || err != nil {
						t.Fatalf("submit: n=%d err=%v", n, err)
					}
					wire := make([]byte, tc.peerBytes)
					if _, err := io.ReadFull(peer, wire); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(wire, expected[:tc.peerBytes]) {
						t.Fatal("peer received a different DATA prefix")
					}
					if tc.prior != nil {
						core.Abort(tc.prior)
					}
					switch tc.denial {
					case guard:
						resumeErr = guard
						return nil
					case urex.ErrPolicyGuard:
						allow = false
						return p.Check(endpoint, urex.ResumeFrontier)
					case nil:
						return opts.Stream.Abort(endpoint)
					default:
						return tc.denial
					}
				}
				binding.Wake()
				poll(t, rt, func() bool { return atResume == nil })
			}
			assertWaiting()
			poll(t, rt, func() bool { return len(callbacks) > 0 && len(closes) > 0 })
			tail := pollPeer(t, rt, func() ([]byte, error) { return io.ReadAll(peer) })
			if len(tail) != 0 {
				t.Fatalf("peer received %d further bytes", len(tail))
			}
			writeCause, closeCause := tc.denial, tc.denial
			if tc.denial == nil {
				writeCause, closeCause = urex.ErrClosed, zh2.ErrClosed
			} else if tc.prior != nil {
				writeCause, closeCause = tc.prior, tc.prior
			}
			want := zh2.Result{Done: true, Released: true, WireWritten: tc.peerBytes, Written: max(0, tc.peerBytes-9), Err: writeCause}
			if r, ok := body.Observe(); !ok || r != want || len(callbacks) != 1 || callbacks[0] != want {
				t.Errorf("settlement %+v, valid=%t callbacks=%v, want %+v", r, ok, callbacks, want)
			}
			core.NotifyClosed()
			if len(closes) != 1 || closes[0] != closeCause || core.Err() != closes[0] || core.Retired() {
				t.Fatalf("close events=%v, core error=%v retired=%t", closes, core.Err(), core.Retired())
			}
			if err := body.Return(); err != nil || !core.Retired() {
				t.Fatalf("return=%v retired=%t", err, core.Retired())
			}
			poll(t, rt, func() bool { return p.Stats().Residents == 0 })
			if _, live := binding.Connection(endpoint); live || p.Stats().Used != (urex.Resources{}) {
				t.Fatalf("live endpoint=%t resources=%+v", live, p.Stats().Used)
			}
		})
	}
}
