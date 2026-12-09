// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"strings"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func peerLimit(t testing.TB, c *zh2.Conn, limit uint32) {
	t.Helper()
	p := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsMaxConcurrentStreams, Value: limit}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, p)); err != nil {
		t.Fatal(err)
	}
}

func requestFrames(frames []zh2.Frame) []uint32 {
	var ids []uint32
	for _, f := range frames {
		if f.Type == zh2.FrameHeaders {
			ids = append(ids, f.StreamID)
		}
	}
	return ids
}

func TestCorePeerLimitAcrossVacantSlot(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 4, OnComplete: returning(t)})
	peerLimit(t, c, 3)
	for range 2 {
		if _, _, err := c.Request(requestFields, true); err != nil {
			t.Fatal(err)
		}
	}
	outputs(t, c)
	waiting, _, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	finish := func(id uint32) {
		t.Helper()
		reply := fieldsWire(id, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: ":status", Value: "204"}})
		if err := input(t, c, reply); err != nil {
			t.Fatal(err)
		}
	}
	finish(1)
	// Slot zero is now free. Stream 3 is open and stream 5 is still private.
	peerLimit(t, c, 1)
	if ready, err := prepared.Ready(); ready || err != nil {
		t.Fatalf("opening past live stream 3: ready=%t err=%v", ready, err)
	}
	if err := prepared.Discard(); err != nil {
		t.Fatal(err)
	}
	if ids := requestFrames(outputs(t, c)); len(ids) != 0 {
		t.Fatalf("opened at the reduced limit: %v", ids)
	}
	finish(3)
	if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
		t.Fatalf("queued stream %d still reserves admission: %v", waiting.ID(), err)
	}
	if ids := requestFrames(outputs(t, c)); len(ids) != 1 || ids[0] != waiting.ID() {
		t.Fatalf("resumed openings: %v", ids)
	}
	finish(waiting.ID())
	if s, _, err := c.Request(requestFields, true); err != nil || s.ID() != 7 {
		t.Fatalf("next request: stream=%d err=%v", s.ID(), err)
	}
}

func TestCoreConcurrencyWaitsForFinalData(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	settings := zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsMaxConcurrentStreams, Value: 1},
		{ID: zh2.SettingsInitialWindowSize, Value: 0},
	})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	s, h, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := h.Return(); err != nil {
		t.Fatal(err)
	}
	body, err := s.SendData([]byte("body"), true)
	if err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: ":status", Value: "204"}})); err != nil {
		t.Fatal(err)
	}
	blocked := func() {
		t.Helper()
		next, ticket, err := c.Request(requestFields, true)
		if err != iox.ErrWouldBlock || next != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
			t.Fatalf("pending final DATA released concurrency: stream=%d err=%v", next.ID(), err)
		}
	}
	blocked()
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("flow-blocked DATA: %v", err)
	}
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, 1, []byte{0, 0, 0, 4})); err != nil {
		t.Fatal(err)
	}
	o, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Advance(5, nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	blocked()
	if err := o.Advance(len(o.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if result, ok := body.Observe(); !ok || !result.Done || result.Written != 4 || result.Err != nil {
		t.Fatalf("final DATA result: %+v, %v", result, ok)
	}
	// A completed ticket retains command capacity, not stream concurrency.
	if next, _, err := c.Request(requestFields, true); err != nil || next.ID() != 3 {
		t.Fatalf("completion did not release concurrency: stream=%d err=%v", next.ID(), err)
	}
	if err := body.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestCoreQueuedRequestsFollowPeerConcurrency(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	outputs(t, c)
	for range 3 {
		if _, _, err := c.Request(requestFields, true); err != nil {
			t.Fatal(err)
		}
	}
	peerLimit(t, c, 1)
	if ids := requestFrames(outputs(t, c)); len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("queued requests exceeded peer limit: %v", ids)
	}
	peerLimit(t, c, 0)
	if ids := requestFrames(outputs(t, c)); len(ids) != 0 {
		t.Fatalf("zero limit opened requests: %v", ids)
	}
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: ":status", Value: "204"}})); err != nil {
		t.Fatal(err)
	}
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("zero limit did not park: %v", err)
	}
	peerLimit(t, c, 1)
	for _, id := range []uint32{3, 5} {
		if ids := requestFrames(outputs(t, c)); len(ids) != 1 || ids[0] != id {
			t.Fatalf("resumed requests=%v, want [%d]", ids, id)
		}
		if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: ":status", Value: "204"}})); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCoreFinalResponseWakesParkedRequest(t *testing.T) {
	status := []zh2.Header{{Name: ":status", Value: "200"}}
	const endHeaders = zh2.FlagEndHeaders | zh2.FlagEndStream
	for _, tc := range []struct {
		name     string
		final    []byte
		sendHead bool
		retain   bool
	}{
		{name: "headers", final: fieldsWire(1, endHeaders, status)},
		{name: "trailers", sendHead: true, final: fieldsWire(1, endHeaders, []zh2.Header{{Name: "x-end", Value: "yes"}})},
		{name: "data", sendHead: true, final: wire(zh2.FrameData, zh2.FlagEndStream, 1, []byte("x"))},
		{name: "retained-data", sendHead: true, retain: true, final: wire(zh2.FrameData, zh2.FlagEndStream, 1, []byte("x"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var loan zh2.DataLoan
			wakes := 0
			opts := zh2.Options{Streams: 2, Commands: 2, Wake: func() { wakes++ }, OnComplete: returning(t)}
			if tc.retain {
				opts.OnData = func(_ zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
					var err error
					if loan, err = chunk.Retain(); err != nil {
						t.Fatal(err)
					}
				}
			}
			c := core(t, zh2.ClientRole, opts)
			for range 2 {
				if _, _, err := c.Request(requestFields, true); err != nil {
					t.Fatal(err)
				}
			}
			peerLimit(t, c, 1)
			if ids := requestFrames(outputs(t, c)); len(ids) != 1 || ids[0] != 1 {
				t.Fatalf("openings at limit one = %v, want [1]", ids)
			}
			if tc.sendHead {
				wakes = 0
				if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, status)); err != nil {
					t.Fatal(err)
				}
				if wakes != 0 {
					t.Fatalf("nonterminal response headers woke the writer %d times", wakes)
				}
			}
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatalf("output before final response = %v, want would-block", err)
			}
			wakes = 0
			if err := input(t, c, tc.final); err != nil {
				t.Fatal(err)
			}
			if wakes != 1 {
				t.Errorf("wake count after final response = %d, want 1", wakes)
			}
			frames := outputs(t, c)
			if ids := requestFrames(frames); len(ids) != 1 || ids[0] != 3 {
				t.Fatalf("openings after final response = %v, want [3]", ids)
			}
			if tc.retain {
				for _, f := range frames {
					if f.Type == zh2.FrameWindowUpdate {
						t.Fatal("returned credit while final DATA was on loan")
					}
				}
				if got := string(loan.Bytes()); got != "x" {
					t.Fatalf("loan after opening stream 3 = %q, want x", got)
				}
				if err := loan.Return(); err != nil {
					t.Fatal(err)
				}
				updates := outputs(t, c)
				if len(updates) != 1 || updates[0].Type != zh2.FrameWindowUpdate || updates[0].StreamID != 0 {
					t.Fatalf("loan return produced %v, want one connection WINDOW_UPDATE", updates)
				}
				if n, err := zh2.ParseWindowUpdate(updates[0]); err != nil || n != 1 {
					t.Fatalf("returned credit = %d, %v, want one byte", n, err)
				}
			}
		})
	}
}

func TestCoreConcurrencyReductionPreservesCommittedHeaders(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{HeaderBytes: 65536, HeaderBlockBytes: 131072, OnComplete: returning(t)})
	peerLimit(t, c, 2)
	outputs(t, c)
	fields := append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "x-large", Value: strings.Repeat("x", 40000)})
	if _, _, err := c.Request(fields, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Request(requestFields, true); err != nil {
		t.Fatal(err)
	}
	o, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(o.Bytes())
	if err != nil || f.Type != zh2.FrameHeaders || f.StreamID != 1 || f.HasFlag(zh2.FlagEndHeaders) {
		t.Fatalf("opening frame: %+v, %v", f, err)
	}
	if err := o.Accept(); err != nil {
		t.Fatal(err)
	}
	peerLimit(t, c, 0)
	if ready, err := o.Ready(); !ready || err != nil {
		t.Fatalf("committed field block was withdrawn: %v, %v", ready, err)
	}
	if err := o.Advance(len(o.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	ended, ack := false, false
	for _, f := range outputs(t, c) {
		switch f.Type {
		case zh2.FrameContinuation:
			if ended || ack || f.StreamID != 1 {
				t.Fatal("invalid continuation ordering")
			}
			ended = f.HasFlag(zh2.FlagEndHeaders)
		case zh2.FrameSettings:
			if !ended || !f.HasFlag(zh2.FlagACK) {
				t.Fatal("ACK overtook committed headers")
			}
			ack = true
		default:
			t.Fatalf("unexpected output while openings are blocked: %+v", f)
		}
	}
	if !ended || !ack {
		t.Fatal("committed headers or SETTINGS ACK did not finish")
	}
}
