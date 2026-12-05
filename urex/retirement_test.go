// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"errors"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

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
