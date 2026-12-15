// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"fmt"
	"strings"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

// Refill holes in several words. The next reset to write depends on slot
// order, even when the new stream IDs are larger than all surviving IDs.
func TestCoreStreamSlotOrder(t *testing.T) {
	for _, n := range []int{64, 65, 4097} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c := core(t, zh2.ClientRole, zh2.Options{
				Streams: n, Commands: n + 1, CommandBytes: 128, HeaderFields: len(requestFields),
				OnComplete: returning(t),
			})
			peerLimit(t, c, uint32(n+1))
			outputs(t, c)
			open := func() zh2.StreamRef {
				t.Helper()
				s, _, err := c.Request(requestFields, true)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			streams := make([]zh2.StreamRef, n)
			for i := range streams {
				streams[i] = open()
				if i == 0 {
					outputs(t, c)
				}
			}
			if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
				t.Fatalf("full stream pool: %v", err)
			}
			first := streams[0]
			reset := func(s zh2.StreamRef) {
				t.Helper()
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			reset(streams[n-1])
			if err := input(t, c, wire(zh2.FrameRSTStream, 0, first.ID(), []byte{0, 0, 0, 8})); err != nil {
				t.Fatal(err)
			}
			for j, i := range []int{0, n - 1} {
				old := streams[i]
				streams[i] = open()
				if streams[i].ID() != uint32(2*(n+j)+1) || old.Valid() || old.Reset(zh2.ErrCodeCancel) != zh2.ErrStale {
					t.Fatalf("stream %d replaced by %d", old.ID(), streams[i].ID())
				}
			}
			// Keep just three openings. Command order differs from slot order.
			for _, s := range streams[2 : n-1] {
				reset(s)
			}
			ids := requestFrames(outputs(t, c))
			if len(ids) != 3 || ids[0] != streams[1].ID() || ids[1] != streams[0].ID() || ids[2] != streams[n-1].ID() {
				t.Fatalf("unexpected opening order %v", ids)
			}
			for _, i := range []int{n - 1, 1, 0} {
				reset(streams[i])
			}
			frames := outputs(t, c)
			if len(frames) != 3 {
				t.Fatalf("got %d frames, want three resets", len(frames))
			}
			for j, i := range []int{0, 1, n - 1} {
				if f := frames[j]; f.Type != zh2.FrameRSTStream || f.StreamID != streams[i].ID() {
					t.Fatalf("frame %d: type=%d stream=%d, want reset on %d", j, f.Type, f.StreamID, streams[i].ID())
				}
			}
			// Leave queued work for Abort so the old output index is populated.
			open()
			c.Abort(zh2.ErrClosed)
			if err := c.Reuse(zh2.ClientRole); err != nil {
				t.Fatal(err)
			}
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			fresh := open()
			if fresh.ID() != first.ID() || !fresh.Valid() || first.Valid() || first.Reset(zh2.ErrCodeCancel) != zh2.ErrStale {
				t.Fatal("restarting stream numbering revived an earlier handle")
			}
			// Cancel before submission and reuse the hole immediately.
			reset(fresh)
			next := open()
			if ids := requestFrames(outputs(t, c)); len(ids) != 1 || ids[0] != next.ID() {
				t.Fatalf("unexpected openings after reuse %v", ids)
			}
			// Unlike an opening, a reset must go through the output index.
			reset(next)
			if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != next.ID() {
				t.Fatalf("unexpected reset after reuse %v", frames)
			}
			firstRefill := open()
			for i := 1; i < n; i++ {
				open()
			}
			if !firstRefill.Valid() {
				t.Fatal("refill replaced a live stream")
			}
		})
	}
}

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

// Only the peer limit can refuse another request. A second stream and
// command slot are available while the first opening awaits a write receipt.
func openingAtLimit(t *testing.T, opts zh2.Options) (*zh2.Conn, zh2.StreamRef, zh2.Ticket, zh2.Output) {
	t.Helper()
	opts.Streams, opts.Commands = 2, 2
	c := core(t, zh2.ClientRole, opts)
	peerLimit(t, c, 1)
	outputs(t, c)
	s, ticket, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	o, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Accept(); err != nil {
		t.Fatal(err)
	}
	return c, s, ticket, o
}

func TestCoreRequestFromFinalCallback(t *testing.T) {
	for _, last := range []string{"headers", "data", "write receipt"} {
		t.Run(last, func(t *testing.T) {
			var c *zh2.Conn
			var next zh2.StreamRef
			retry := func() {
				t.Helper()
				var err error
				next, _, err = c.Request(requestFields, true)
				if err != nil || next.ID() != 3 {
					t.Fatalf("request in %s callback: id=%d err=%v", last, next.ID(), err)
				}
			}
			opts := zh2.Options{OnComplete: returning(t)}
			switch last {
			case "headers":
				opts.OnHeaders = func(zh2.StreamRef, []zh2.Header, bool) { retry() }
			case "data":
				opts.OnData = func(zh2.StreamRef, zh2.DataChunk, bool) { retry() }
			case "write receipt":
				opts.OnComplete = func(ticket zh2.Ticket) {
					if next.ID() == 0 {
						retry()
					}
					returning(t)(ticket)
				}
			}
			c, first, _, o := openingAtLimit(t, opts)
			finish := func() {
				t.Helper()
				if err := o.Advance(len(o.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if last != "write receipt" {
				finish()
			}
			flags := uint8(zh2.FlagEndHeaders)
			if last != "data" {
				flags |= zh2.FlagEndStream
			}
			if err := input(t, c, wire(zh2.FrameHeaders, flags, first.ID(), []byte{0x88})); err != nil {
				t.Fatal(err)
			}
			if last == "data" {
				if err := input(t, c, wire(zh2.FrameData, zh2.FlagEndStream, first.ID(), nil)); err != nil {
					t.Fatal(err)
				}
			}
			if last == "write receipt" {
				if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
					t.Fatalf("request before write receipt: %v", err)
				}
				finish()
			}
			if ids := requestFrames(outputs(t, c)); len(ids) != 1 || ids[0] != 3 {
				t.Fatalf("openings after callback: %v", ids)
			}
			if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
				t.Fatalf("second stream lost its reservation: %v", err)
			}
		})
	}
}

func TestCoreResetCapacityWhileOpeningBorrowed(t *testing.T) {
	for _, origin := range []string{"local", "peer"} {
		t.Run(origin, func(t *testing.T) {
			var observed bool
			var second zh2.Ticket
			c, s, ticket, o := openingAtLimit(t, zh2.Options{
				OnReset: func(s zh2.StreamRef, _ uint32) {
					observed = true
					var err error
					_, second, err = s.Connection().Request(requestFields, true)
					if origin == "local" && err != iox.ErrWouldBlock || origin == "peer" && err != nil {
						t.Fatalf("request during %s reset: %v", origin, err)
					}
				},
			})
			var err error
			if origin == "local" {
				err = s.Reset(zh2.ErrCodeCancel)
			} else {
				err = input(t, c, wire(zh2.FrameRSTStream, 0, s.ID(), []byte{0, 0, 0, byte(zh2.ErrCodeCancel)}))
			}
			if err != nil || !observed {
				t.Fatalf("reset observed=%t err=%v", observed, err)
			}
			if err := o.Advance(len(o.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zh2.ErrStreamReset {
				t.Fatalf("opening completion: %+v live=%t", r, ok)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if origin == "local" {
				if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
					t.Fatalf("request before RST_STREAM: %v", err)
				}
				if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameRSTStream {
					t.Fatalf("reset output: %v", fs)
				}
				if _, second, err = c.Request(requestFields, true); err != nil {
					t.Fatal(err)
				}
			}
			if ids := requestFrames(outputs(t, c)); len(ids) != 1 || ids[0] != 3 {
				t.Fatalf("openings after reset: %v", ids)
			}
			if err := second.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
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

// The transport can still own the opening or its reset when the peer
// relieves the concurrency limit. No later receipt is needed for admission.
func TestCoreCrossingResetsWakeRequest(t *testing.T) {
	for _, held := range []string{"opening", "queued reset", "private reset", "accepted reset"} {
		t.Run(held, func(t *testing.T) {
			wakes, resets := 0, 0
			c, first, _, out := openingAtLimit(t, zh2.Options{
				Wake:       func() { wakes++ },
				OnReset:    func(zh2.StreamRef, uint32) { resets++ },
				OnComplete: returning(t),
			})
			finish := func() {
				t.Helper()
				if err := out.Advance(len(out.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if held != "opening" {
				finish()
			}
			if err := first.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			if held == "private reset" || held == "accepted reset" {
				out = borrowScheduledFrame(t, c, zh2.FrameRSTStream, 1, 0)
				if held == "accepted reset" {
					if err := out.Accept(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
				t.Fatalf("before peer reset: %v", err)
			}
			wakes = 0
			for range 2 {
				if err := input(t, c, wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8})); err != nil {
					t.Fatal(err)
				}
				if wakes != 1 || resets != 1 {
					t.Errorf("wakes=%d resets=%d, want one each", wakes, resets)
				}
			}
			if next, _, err := c.Request(requestFields, true); err != nil || next.ID() != 3 {
				t.Fatalf("after peer reset: stream=%d err=%v", next.ID(), err)
			}
			switch held {
			case "private reset":
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			case "accepted reset", "opening":
				finish()
			}
			if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameHeaders || frames[0].StreamID != 3 {
				t.Fatalf("remaining output: %+v", frames)
			}
		})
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

// The low bits shared by 1, 7, 31, ... put the last client ID at the
// end of a full path. Removing the first stream promotes that live leaf.
func TestCoreStreamLookup(t *testing.T) {
	var streams []zh2.StreamRef
	var delivered zh2.StreamRef
	var loan zh2.DataLoan
	c := rawServer(t, zh2.Options{
		Streams: 16, Commands: 1, Loans: 1,
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			streams = append(streams, s)
		},
		OnData: func(s zh2.StreamRef, d zh2.DataChunk, _ bool) {
			delivered = s
			if len(d.Bytes()) != 0 {
				var err error
				loan, err = d.Retain()
				if err != nil {
					t.Fatal(err)
				}
			}
		},
	})
	feed := func(p []byte) {
		t.Helper()
		if err := input(t, c, p); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 16 {
		feed(fieldsWire(1<<(2*i+1)-1, zh2.FlagEndHeaders, requestFields))
	}
	if len(streams) != 16 {
		t.Fatalf("opened %d streams", len(streams))
	}
	last := streams[15]
	feed(wire(zh2.FrameData, 0, last.ID(), []byte("body")))
	if delivered != last {
		t.Fatalf("DATA went to stream %d", delivered.ID())
	}
	ticket, err := last.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	n := len(out.Bytes())
	if err := out.Accept(); err != nil {
		t.Fatal(err)
	}
	if err := out.Advance(1, nil); err != iox.ErrWouldBlock {
		t.Fatalf("partial write: %v", err)
	}
	for i, closed := range streams {
		feed(wire(zh2.FrameRSTStream, 0, closed.ID(), []byte{0, 0, 0, 8}))
		if closed.Valid() {
			t.Fatalf("stream %d survived reset", closed.ID())
		}
		for _, live := range streams[i+1:] {
			delivered = zh2.StreamRef{}
			feed(wire(zh2.FrameData, 0, live.ID(), nil))
			if delivered != live || !live.Valid() {
				t.Fatalf("after reset of %d, DATA for %d went to %d", closed.ID(), live.ID(), delivered.ID())
			}
		}
		if i == 0 {
			if err := out.Advance(n-1, nil); err != nil {
				t.Fatal(err)
			}
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != nil || r.WireWritten != n {
				t.Fatalf("response after promotion: %+v, live=%t", r, ok)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := string(loan.Bytes()); got != "body" {
		t.Fatalf("loan after reset: %q", got)
	}
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
}
