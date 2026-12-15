// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"io"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestOutputEndAccountsAcceptedData(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		size, earlier, report int
		wantAdvance, wantDone error
	}{
		{"no bytes", 5, 0, 0, zh2.ErrClosed, zh2.ErrClosed},
		{"header prefix", 5, 0, 8, zh2.ErrClosed, zh2.ErrClosed},
		{"payload prefix", 5, 8, 3, zh2.ErrClosed, zh2.ErrClosed},
		{"full final frame", 5, 8, 6, nil, nil},
		{"first of two frames", 16385, 0, 16393, nil, zh2.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stream zh2.StreamRef
			var closing bool
			var callbacks int
			c := core(t, zh2.ClientRole, zh2.Options{OnComplete: func(zh2.Ticket) {
				if closing {
					callbacks++
					if _, err := stream.SendData(nil, false); err != zh2.ErrClosed {
						t.Errorf("write during settlement returned %v", err)
					}
				}
			}})
			var opening zh2.Ticket
			var err error
			stream, opening, err = c.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err := opening.Return(); err != nil {
				t.Fatal(err)
			}
			body, err := stream.SendData(make([]byte, tc.size), false)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if err := out.Accept(); err != nil {
				t.Fatal(err)
			}
			if tc.earlier > 0 {
				if err := out.Advance(tc.earlier, nil); err != iox.ErrWouldBlock {
					t.Fatal(err)
				}
			}
			closing = true
			c.OutputEnd()
			c.OutputEnd()
			if r, ok := body.Observe(); !ok || r.Done || callbacks != 0 {
				t.Fatalf("before host release: result=%+v callbacks=%d", r, callbacks)
			}
			if _, _, err := c.Request(requestFields, true); err != zh2.ErrClosed {
				t.Fatalf("request after output end: %v", err)
			}
			if err := out.Discard(); err != zh2.ErrInvalidTransition {
				t.Fatalf("discard after host admission: %v", err)
			}
			if err := out.Advance(tc.report, nil); err != tc.wantAdvance {
				t.Fatalf("Advance returned %v, want %v", err, tc.wantAdvance)
			}
			wire := tc.earlier + tc.report
			want := zh2.Result{Done: true, Released: true, Written: max(0, wire-9), WireWritten: wire, Err: tc.wantDone}
			if r, ok := body.Observe(); !ok || r != want || callbacks != 1 || c.Closed() {
				t.Fatalf("after release: result=%+v want=%+v callbacks=%d closed=%t", r, want, callbacks, c.Closed())
			}
			if err := body.Return(); err != nil {
				t.Fatal(err)
			}
			if _, err := c.NextOutput(); err != zh2.ErrClosed {
				t.Fatalf("next output: %v", err)
			}
		})
	}
}

func TestOutputEndWithdrawsUnopenedRequests(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	outputs(t, c)
	first, borrowed, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	second, queued, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	c.OutputEnd()
	if r, ok := queued.Observe(); !ok || !r.Done || r.Err != zh2.ErrClosed || r.WireWritten != 0 || second.Valid() {
		t.Fatalf("queued opening: result=%+v stream valid=%t", r, second.Valid())
	}
	if ready, err := out.Ready(); ready || err != zh2.ErrClosed {
		t.Fatalf("borrowed opening: ready=%t err=%v", ready, err)
	}
	if err := out.Accept(); err != zh2.ErrClosed {
		t.Fatalf("accepted withdrawn opening: %v", err)
	}
	if err := out.Discard(); err != nil {
		t.Fatal(err)
	}
	if r, ok := borrowed.Observe(); !ok || !r.Done || r.Err != zh2.ErrClosed || r.WireWritten != 0 || first.Valid() {
		t.Fatalf("released opening: result=%+v stream valid=%t", r, first.Valid())
	}
	c.Abort(nil)
	for _, ticket := range []zh2.Ticket{queued, borrowed} {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Reuse(zh2.ClientRole); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	if fresh, _, err := c.Request(requestFields, true); err != nil || fresh.ID() != 1 {
		t.Fatalf("fresh incarnation: stream=%d err=%v", fresh.ID(), err)
	}
}

func TestOutputEndBeforeStart(t *testing.T) {
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{})
	if err != nil {
		t.Fatal(err)
	}
	c.OutputEnd()
	if err := c.Start(); err != zh2.ErrClosed || !c.Retired() {
		t.Fatalf("start after transport ended: err=%v retired=%t", err, c.Retired())
	}
}

func TestPeerErrorAfterOutputEnd(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame []byte
		want  error
	}{
		{"connection error", wire(zh2.FramePing, 0, 1, []byte("12345678")), zh2.ErrProtocolError},
		{"short PRIORITY", wire(zh2.FramePriority, 0, 1, nil), zh2.ErrClosed},
		{"DATA after END_STREAM", wire(zh2.FrameData, 0, 1, []byte("x")), zh2.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := rawServer(t, zh2.Options{})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			c.OutputEnd()
			if err := input(t, c, tc.frame); err != tc.want || c.Err() != tc.want || !c.Retired() {
				t.Fatalf("input=%v cause=%v retired=%t", err, c.Err(), c.Retired())
			}
		})
	}
}

func TestOutputEndDuringStreamCredit(t *testing.T) {
	c := rawServer(t, zh2.Options{})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
		t.Fatal(err)
	}
	conn := borrowScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
	if err := conn.Advance(len(conn.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	stream := borrowScheduledFrame(t, c, zh2.FrameWindowUpdate, 1, 1)
	if err := stream.Accept(); err != nil {
		t.Fatal(err)
	}
	c.OutputEnd()
	if err := stream.Advance(1, nil); err != zh2.ErrClosed || c.Closed() {
		t.Fatalf("incomplete credit: err=%v closed=%t", err, c.Closed())
	}
	if err := c.Drain(time.Time{}); err != zh2.ErrClosed {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameData, zh2.FlagEndStream, 1, nil)); err != nil {
		t.Fatalf("peer input after output end: %v", err)
	}
}

func TestOutputEndWithRequiredReply(t *testing.T) {
	ping := wire(zh2.FramePing, 0, 0, []byte("12345678"))
	for _, when := range []string{"before ping", "queued ACK", "borrowed ACK", "partial ACK", "accepted ACK"} {
		t.Run(when, func(t *testing.T) {
			c := rawServer(t, zh2.Options{})
			if when == "before ping" {
				c.OutputEnd()
				if err := input(t, c, ping); err != zh2.ErrClosed {
					t.Fatalf("PING with closed output: %v", err)
				}
			} else {
				if err := input(t, c, ping); err != nil {
					t.Fatal(err)
				}
				var ack zh2.Output
				if when != "queued ACK" {
					var err error
					ack, err = c.NextOutput()
					if err != nil {
						t.Fatal(err)
					}
				}
				if when == "accepted ACK" || when == "partial ACK" {
					if err := ack.Accept(); err != nil {
						t.Fatal(err)
					}
				}
				c.OutputEnd()
				switch when {
				case "partial ACK":
					if err := ack.Advance(1, nil); err != zh2.ErrClosed {
						t.Fatalf("short ACK: %v", err)
					}
				case "accepted ACK":
					if err := ack.Advance(len(ack.Bytes()), nil); err != nil || c.Closed() {
						t.Fatalf("confirmed ACK: err=%v closed=%t", err, c.Closed())
					}
					return
				case "borrowed ACK":
					if err := ack.Discard(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if !c.Closed() || c.Err() != zh2.ErrClosed {
				t.Fatalf("unsendable ACK: closed=%t error=%v", c.Closed(), c.Err())
			}
		})
	}
}

func TestMissingPingReplyPreservesAcceptedFrame(t *testing.T) {
	for _, tc := range []struct {
		name string
		full bool
		want error
	}{{"full receipt", true, nil}, {"partial receipt", false, zh2.ErrClosed}} {
		t.Run(tc.name, func(t *testing.T) {
			var stream zh2.StreamRef
			c := rawServer(t, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s }})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			ticket, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if err := out.Accept(); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, wire(zh2.FramePing, 0, 0, []byte("abcdefgh"))); err != nil {
				t.Fatal(err)
			}
			c.OutputEnd()
			if r, ok := ticket.Observe(); !ok || r.Done || c.Err() != zh2.ErrClosed {
				t.Fatalf("at output end: result=%+v parent=%v", r, c.Err())
			}
			n := len(out.Bytes())
			if !tc.full {
				n--
			}
			if err := out.Advance(n, nil); err != tc.want {
				t.Fatalf("Advance returned %v, want %v", err, tc.want)
			}
			if r, ok := ticket.Observe(); !ok || !r.Done || r.WireWritten != n || r.Err != tc.want || c.Err() != zh2.ErrClosed {
				t.Fatalf("ticket=%+v parent=%v", r, c.Err())
			}
			if err := ticket.Return(); err != nil || !c.Retired() {
				t.Fatalf("return=%v retired=%t", err, c.Retired())
			}
		})
	}
}

func TestOutputEndKeepsSiblingInputAfterLocalReset(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		accepted, releaseFirst bool
	}{
		{"DATA before discard", false, false},
		{"DATA after discard", false, true},
		{"DATA before receipt", true, false},
		{"DATA after receipt", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first zh2.StreamRef
			var resets, deliveries int
			c := rawServer(t, zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					if s.ID() == 1 {
						first = s
					}
				},
				OnReset: func(s zh2.StreamRef, code uint32) {
					resets++
					if s.ID() != 1 || code != zh2.ErrCodeCancel {
						t.Errorf("reset stream %d with code %d", s.ID(), code)
					}
				},
				OnData: func(s zh2.StreamRef, d zh2.DataChunk, end bool) {
					deliveries++
					if s.ID() != 3 || string(d.Bytes()) != "next" || !end {
						t.Errorf("stream %d received %q, end=%t", s.ID(), d.Bytes(), end)
					}
				},
			})
			headers := []zh2.Header{
				{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
				{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/upload"},
			}
			for _, id := range []uint32{1, 3} {
				if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, headers)); err != nil {
					t.Fatal(err)
				}
			}
			head, err := first.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err := head.Return(); err != nil {
				t.Fatal(err)
			}
			body, err := first.SendData([]byte("ack"), false)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if tc.accepted {
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
			}
			c.OutputEnd()
			if err := first.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			release := func() {
				t.Helper()
				if tc.accepted {
					if err := out.Advance(len(out.Bytes()), nil); err != nil {
						t.Fatal(err)
					}
				} else if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.releaseFirst {
				release()
			}
			if err := input(t, c, wire(zh2.FrameData, zh2.FlagEndStream|zh2.FlagPadded, 1, []byte{1, 'x', 0})); err != nil {
				t.Fatalf("DATA for canceled stream: %v", err)
			}
			if err := input(t, c, wire(zh2.FrameData, zh2.FlagEndStream, 3, []byte("next"))); err != nil {
				t.Fatalf("sibling DATA: %v", err)
			}
			if !tc.releaseFirst {
				if r, ok := body.Observe(); !ok || r.Done {
					t.Fatalf("before transport release: %+v", r)
				}
				release()
			}
			want := zh2.Result{Done: true, Released: true, Err: zh2.ErrStreamReset}
			if tc.accepted {
				want.Written = len("ack")
				want.WireWritten = zh2.FrameSize(want.Written)
			}
			if r, ok := body.Observe(); !ok || r != want {
				t.Fatalf("write result: %+v, want %+v", r, want)
			}
			if err := body.Return(); err != nil {
				t.Fatal(err)
			}
			if resets != 1 || deliveries != 1 || c.Closed() || c.Err() != nil {
				t.Fatalf("resets=%d deliveries=%d parent=%v", resets, deliveries, c.Err())
			}
		})
	}
}

func TestResetWriteAtOutputEnd(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		accepted                         bool
		wire                             int
		hostErr, wantAdvance, wantTicket error
	}{
		{"discard", false, 0, nil, nil, zh2.ErrStreamReset},
		{"partial receipt", true, 10, nil, zh2.ErrStreamReset, zh2.ErrStreamReset},
		{"full receipt", true, 12, nil, nil, zh2.ErrStreamReset},
		{"host failure", true, 10, io.ErrClosedPipe, io.ErrClosedPipe, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := core(t, zh2.ClientRole, zh2.Options{})
			s, opening, err := c.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err := opening.Return(); err != nil {
				t.Fatal(err)
			}
			ticket, err := s.SendData([]byte("abc"), false)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if tc.accepted {
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			c.OutputEnd() // The queued RST_STREAM cannot reach the peer.
			if r, ok := ticket.Observe(); !ok || r.Done || c.Err() != zh2.ErrClosed {
				t.Fatalf("before release: ticket=%+v parent=%v", r, c.Err())
			}
			if tc.accepted {
				if err := out.Advance(tc.wire, tc.hostErr); err != tc.wantAdvance {
					t.Errorf("Advance returned %v, want %v", err, tc.wantAdvance)
				}
			} else {
				if ready, err := out.Ready(); ready || err != zh2.ErrStreamReset {
					t.Errorf("Ready returned %t, %v", ready, err)
				}
				if err := out.Accept(); err != zh2.ErrStreamReset {
					t.Errorf("Accept returned %v", err)
				}
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			want := zh2.Result{Done: true, Released: true, WireWritten: tc.wire, Written: max(0, tc.wire-9), Err: tc.wantTicket}
			if r, ok := ticket.Observe(); !ok || r != want || c.Err() != zh2.ErrClosed {
				t.Errorf("after release: ticket=%+v want=%+v parent=%v", r, want, c.Err())
			}
			if err := ticket.Return(); err != nil || !c.Retired() {
				t.Fatalf("Return=%v retired=%t", err, c.Retired())
			}
		})
	}
}
