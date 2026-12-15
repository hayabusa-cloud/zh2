// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"slices"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func borrowScheduledFrame(t *testing.T, c *zh2.Conn, kind uint8, id, increment uint32) zh2.Output {
	t.Helper()
	o, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(o.Bytes())
	if err != nil || f.Type != kind || f.StreamID != id {
		t.Fatalf("want type %d on %d, got %+v, %v", kind, id, f, err)
	}
	if kind == zh2.FrameWindowUpdate {
		if n, err := zh2.ParseWindowUpdate(f); err != nil || n != increment {
			t.Fatalf("credit on %d = %d, %v, want %d", id, n, err, increment)
		}
	}
	if ready, err := o.Ready(); !ready || err != nil {
		t.Fatalf("ready=%t err=%v", ready, err)
	}
	return o
}

func admitScheduledFrame(t *testing.T, c *zh2.Conn, kind uint8, id, increment uint32) {
	t.Helper()
	o := borrowScheduledFrame(t, c, kind, id, increment)
	if err := o.Accept(); err != nil {
		t.Fatal(err)
	}
	if err := o.Advance(1, nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	if err := o.Accept(); err != nil {
		t.Fatal(err)
	}
	if err := o.Advance(len(o.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
}

func TestDataBeforeResponseReturnsOnlyConnectionCredit(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t),
		OnData: func(zh2.StreamRef, zh2.DataChunk, bool) { t.Fatal("delivered DATA before response") },
	})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	s, _, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := input(t, c, wire(zh2.FrameData, 0, s.ID(), []byte("abc"))); err != nil {
		t.Fatal(err)
	}
	var reset, credit bool
	frames := outputs(t, c)
	for _, f := range frames {
		switch f.Type {
		case zh2.FrameRSTStream:
			code, err := zh2.ParseRSTStream(f)
			reset = f.StreamID == s.ID() && err == nil && code == zh2.ErrCodeProtocolError
		case zh2.FrameWindowUpdate:
			n, err := zh2.ParseWindowUpdate(f)
			credit = f.StreamID == 0 && err == nil && n == 3
		}
	}
	if len(frames) != 2 || !reset || !credit || c.Closed() {
		t.Fatalf("expected stream reset and connection credit, got %v, cause=%v", frames, c.Err())
	}
}

func TestBlockedOutputWithoutWakeCallback(t *testing.T) {
	var loan zh2.DataLoan
	var checks int
	c := core(t, zh2.ClientRole, zh2.Options{
		OnComplete: returning(t),
		OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
			var err error
			loan, err = d.Retain()
			if err != nil {
				t.Fatal(err)
			}
		},
		Check: func(e zh2.Event) error {
			if e.Frontier == zh2.ResumeFrontier && len(e.Data) > 0 {
				checks++
			}
			return nil
		},
	})
	blocked := func() {
		t.Helper()
		for range 2 {
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatalf("expected no eligible frame, got %v", err)
			}
		}
	}
	receive := func(p []byte) {
		t.Helper()
		if err := input(t, c, p); err != nil {
			t.Fatal(err)
		}
	}
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
	receive(wire(zh2.FrameSettings, 0, 0, settings))
	outputs(t, c)
	s, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameHeaders, s.ID(), 0)
	if _, err := s.SendData([]byte("x"), true); err != nil {
		t.Fatal(err)
	}
	blocked()

	// The two directions have independent credit. Returning the loan
	// enables both updates while our DATA still waits for the peer.
	receive(wire(zh2.FrameHeaders, zh2.FlagEndHeaders, s.ID(), []byte{0x88}))
	receive(wire(zh2.FrameData, 0, s.ID(), []byte("y")))
	blocked()
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, s.ID(), 1)
	blocked()

	grant := wire(zh2.FrameWindowUpdate, 0, s.ID(), zh2.EncodeWindowUpdate(1))
	receive(grant[:len(grant)-1])
	blocked()
	receive(grant[len(grant)-1:])
	o, err := c.NextOutput()
	if err != nil || !slices.Equal(o.Bytes(), wire(zh2.FrameData, zh2.FlagEndStream, s.ID(), []byte("x"))) {
		t.Fatalf("DATA after grant = %x, %v", o.Bytes(), err)
	}
	if ready, err := o.Ready(); !ready || err != nil {
		t.Fatalf("first attempt ready=%t err=%v", ready, err)
	}
	// The transport has no capacity. Retry the same borrow, including Ready.
	if retry, err := c.NextOutput(); retry != o || err != nil {
		t.Fatalf("lost the prepared frame on retry: %v", err)
	}
	if got := outputs(t, c); len(got) != 1 || got[0].Type != zh2.FrameData || checks != 2 {
		t.Fatalf("retry sent %v after %d DATA readiness checks", got, checks)
	}
	blocked()
	c.OutputEnd()
	if _, err := c.NextOutput(); err != zh2.ErrClosed {
		t.Fatalf("after output end: %v", err)
	}
	c.Abort(nil)
}

func TestCreditServiceAcrossStreams(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{InitialWindow: 1, OnComplete: returning(t)})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := input(t, c, wire(zh2.FrameSettings, zh2.FlagACK, 0, nil)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint32{1, 3} {
		if _, _, err := c.Request(requestFields, true); err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, id, []byte{0x88})); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := c.Request(requestFields, true); err != nil {
		t.Fatal(err)
	}
	receive := func(id uint32) {
		t.Helper()
		if err := input(t, c, wire(zh2.FrameData, 0, id, []byte("x"))); err != nil {
			t.Fatal(err)
		}
	}
	receive(1)
	receive(3)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 2)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 1, 1)
	// The peer can immediately spend the restored byte. The PING reply
	// takes priority, then the waiting request gets its turn.
	receive(1)
	if err := input(t, c, wire(zh2.FramePing, 0, 0, []byte("12345678"))); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
	admitScheduledFrame(t, c, zh2.FrameHeaders, 5, 0)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 3, 1)
	receive(3)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 1, 1)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 3, 1)
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("after credit settlement: %v", err)
	}
	c.Abort(nil)
	if !c.Retired() {
		t.Fatal("credit service retained the connection")
	}
}

func TestResetServiceAcrossStreams(t *testing.T) {
	for _, pressure := range []string{"credit", "slot-reuse"} {
		t.Run(pressure, func(t *testing.T) {
			var newest zh2.StreamRef
			c := rawServer(t, zh2.Options{Streams: 3, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				newest = s
			}})
			defer c.Abort(nil)
			open := func(id uint32) zh2.StreamRef {
				t.Helper()
				if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, requestFields)); err != nil || newest.ID() != id {
					t.Fatalf("open %d: stream %d, %v", id, newest.ID(), err)
				}
				return newest
			}
			first, waiting, sibling := open(1), open(3), open(5)
			if err := waiting.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			ticket, err := sibling.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true)
			if err != nil {
				t.Fatal(err)
			}
			send := func(kind uint8, id, increment uint32) {
				t.Helper()
				if pressure == "credit" {
					if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("x"))); err != nil {
						t.Fatal(err)
					}
				}
				admitScheduledFrame(t, c, kind, id, increment)
			}
			if pressure == "credit" {
				send(zh2.FrameWindowUpdate, 0, 1)
				send(zh2.FrameRSTStream, 3, 0)
				send(zh2.FrameWindowUpdate, 1, 3)
				send(zh2.FrameHeaders, 5, 0)
			} else {
				if err := first.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
				if err := input(t, c, wire(zh2.FrameData, 0, 5, []byte("x"))); err != nil {
					t.Fatal(err)
				}
				send(zh2.FrameWindowUpdate, 0, 1)
				send(zh2.FrameRSTStream, 1, 0)
				if err := open(7).Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
				// Granting credit to the last slot must not rewind reset service.
				send(zh2.FrameWindowUpdate, 5, 1)
				send(zh2.FrameHeaders, 5, 0)
				send(zh2.FrameRSTStream, 3, 0)
				send(zh2.FrameRSTStream, 7, 0)
			}
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != nil || r.WireWritten == 0 || waiting.Valid() {
				t.Fatalf("response=%+v valid=%t reset pending=%t", r, ok, waiting.Valid())
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A grant rotates on admission, even if the same stream earned another
// grant during preparation. A withdrawn reset spends no turn.
func TestCoreOutputRotation(t *testing.T) {
	for _, boundary := range []int{64, 4096} {
		t.Run(strconv.Itoa(boundary), func(t *testing.T) {
			n := boundary + 3
			var opened zh2.StreamRef
			c := rawServer(t, zh2.Options{
				Streams: n, Commands: 2, Loans: 1, OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { opened = s },
			})
			defer c.Abort(nil)
			feed := func(frame []byte) {
				t.Helper()
				if err := input(t, c, frame); err != nil {
					t.Fatal(err)
				}
			}
			request := fieldsWire(1, zh2.FlagEndHeaders, requestFields)
			open := func(id uint32) zh2.StreamRef {
				binary.BigEndian.PutUint32(request[5:9], id)
				feed(request)
				if opened.ID() != id {
					t.Fatalf("opened %d, want %d", opened.ID(), id)
				}
				return opened
			}
			streams := make([]zh2.StreamRef, n)
			for i := range streams {
				streams[i] = open(uint32(2*i + 1))
			}
			data := func(slot int) {
				feed(wire(zh2.FrameData, 0, streams[slot].ID(), []byte("x")))
			}
			reset := func(slot int) {
				if err := streams[slot].Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			reply := func(slot int) {
				if _, err := streams[slot].SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
					t.Fatal(err)
				}
			}
			send := func(kind uint8, slot int) {
				t.Helper()
				var amount uint32
				if kind == zh2.FrameWindowUpdate {
					amount = 1
				}
				admitScheduledFrame(t, c, kind, streams[slot].ID(), amount)
			}

			reset(boundary - 2)
			data(boundary - 1)
			reply(2)
			admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
			send(zh2.FrameRSTStream, boundary-2)
			grant := borrowScheduledFrame(t, c, zh2.FrameWindowUpdate, streams[boundary-1].ID(), 1)
			data(boundary - 1)
			if err := grant.Advance(len(grant.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			send(zh2.FrameHeaders, 2)

			// Reuse the vacated slot. Its wire ID is now the largest,
			// but the stream still precedes the previous grant in slot order.
			streams[boundary-2] = open(uint32(2*n + 1))
			data(1)
			data(boundary - 2)
			data(boundary + 1)
			// Park the oldest reply body and cancel a queued response.
			// The next command turn must still find the headers on slot 4.
			settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
			feed(wire(zh2.FrameSettings, 0, 0, settings))
			admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
			if _, err := streams[2].SendData([]byte("x"), false); err != nil {
				t.Fatal(err)
			}
			reply(0)
			reset(0)
			reset(boundary)
			reset(boundary + 2)
			reply(4)
			admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 4)
			send(zh2.FrameRSTStream, boundary)
			send(zh2.FrameWindowUpdate, boundary+1)
			send(zh2.FrameHeaders, 4)

			id := streams[boundary+2].ID()
			withdrawn := borrowScheduledFrame(t, c, zh2.FrameRSTStream, id, 0)
			// The newly pending reset precedes slot zero only if the
			// withdrawn frame never spent the rotating reset turn.
			reset(boundary + 1)
			feed(wire(zh2.FrameRSTStream, 0, id, []byte{0, 0, 0, byte(zh2.ErrCodeCancel)}))
			if ready, err := withdrawn.Ready(); ready || err != zh2.ErrStreamReset {
				t.Fatalf("withdrawn reset ready=%t err=%v", ready, err)
			}
			if err := withdrawn.Discard(); err != nil {
				t.Fatal(err)
			}
			send(zh2.FrameRSTStream, boundary+1)
			send(zh2.FrameWindowUpdate, 1)
			send(zh2.FrameRSTStream, 0)
			send(zh2.FrameWindowUpdate, boundary-2)
			send(zh2.FrameWindowUpdate, boundary-1)
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatalf("after rotation: %v", err)
			}
			feed(wire(zh2.FrameWindowUpdate, 0, streams[2].ID(), []byte{0, 0, 0, 1}))
			send(zh2.FrameData, 2)
		})
	}
}

func TestPeerEndBeforeConnectionCredit(t *testing.T) {
	data := wire(zh2.FrameData, zh2.FlagEndStream, 1, nil)
	trailers := fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: "x-end", Value: "yes"}})
	for _, tc := range []struct {
		name string
		end  []byte
		late bool
	}{
		{"DATA", data, false},
		{"trailers", trailers, false},
		{"after admission", data, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first zh2.StreamRef
			c := rawServer(t, zh2.Options{Streams: 2, OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					if s.ID() == 1 {
						first = s
					}
				},
			})
			feed := func(frame []byte) {
				t.Helper()
				if err := input(t, c, frame); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range []uint32{1, 3} {
				feed(fieldsWire(id, zh2.FlagEndHeaders, requestFields))
			}
			feed(wire(zh2.FrameData, 0, 1, []byte("a")))
			if _, err := first.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
				t.Fatal(err)
			}
			// Vary peer end around first admission of the same borrowed
			// update. Stream 3 always receives DATA before the receipt.
			update, err := c.NextOutput()
			want := wire(zh2.FrameWindowUpdate, 0, 0, zh2.EncodeWindowUpdate(1))
			if err != nil || !slices.Equal(update.Bytes(), want) {
				t.Fatalf("expected connection credit, got %x, %v", update.Bytes(), err)
			}
			if !tc.late {
				feed(tc.end)
			}
			if ok, err := update.Ready(); !ok || err != nil {
				t.Fatalf("ready=%t err=%v", ok, err)
			}
			if err := update.Accept(); err != nil {
				t.Fatal(err)
			}
			if tc.late {
				feed(tc.end)
			}
			feed(wire(zh2.FrameData, 0, 3, []byte("b")))
			if err := update.Advance(len(update.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			if tc.late {
				admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 3, 1)
			}
			admitScheduledFrame(t, c, zh2.FrameHeaders, 1, 0)
			admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
			if !tc.late {
				admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 3, 1)
			}
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatalf("unexpected output after peer end: %v", err)
			}
			c.Abort(nil)
		})
	}
}

func TestFinalResponseWakesRequestWithStreamCredit(t *testing.T) {
	trailers := fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: "x-end", Value: "yes"}})
	data := wire(zh2.FrameData, zh2.FlagEndStream, 1, []byte("b"))
	for _, tc := range []struct {
		name   string
		frame  []byte
		retain bool
	}{
		{"trailers", trailers, false},
		{"retained", data, true},
		{"returned", data, false},
	} {
		for _, hold := range []string{"private", "accepted"} {
			t.Run(tc.name+"/"+hold, func(t *testing.T) {
				wakes := 0
				var loan zh2.DataLoan
				c, first, _, opening := openingAtLimit(t, zh2.Options{
					Wake:       func() { wakes++ },
					OnComplete: returning(t),
					OnData: func(_ zh2.StreamRef, chunk zh2.DataChunk, end bool) {
						if end && tc.retain {
							var err error
							if loan, err = chunk.Retain(); err != nil {
								t.Fatal(err)
							}
						}
					},
				})
				if err := opening.Advance(len(opening.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
				if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, []byte{0x88})); err != nil {
					t.Fatal(err)
				}
				if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
					t.Fatal(err)
				}
				admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
				update := borrowScheduledFrame(t, c, zh2.FrameWindowUpdate, 1, 1)
				if hold == "accepted" {
					if err := update.Accept(); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
					t.Fatalf("before end: %v", err)
				}
				wakes = 0
				if err := input(t, c, tc.frame); err != nil {
					t.Fatal(err)
				}
				if wakes != 1 || !first.Valid() {
					t.Errorf("wakes=%d held=%t, want one wake with stream 1 held", wakes, first.Valid())
				}
				if next, _, err := c.Request(requestFields, true); err != nil || next.ID() != 3 {
					t.Fatalf("after end: stream=%d err=%v", next.ID(), err)
				}
				var err error
				if hold == "accepted" {
					err = update.Advance(len(update.Bytes()), nil)
				} else {
					err = update.Discard()
				}
				if err != nil || first.Valid() {
					t.Fatalf("release: %v, still held=%t", err, first.Valid())
				}
				if tc.retain {
					if string(loan.Bytes()) != "b" {
						t.Fatal("lost retained DATA")
					}
					if err := loan.Return(); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}

func TestPeerEndLeavesOtherStreamCreditReady(t *testing.T) {
	wakes := 0
	c := rawServer(t, zh2.Options{Streams: 2, Wake: func() { wakes++ }})
	for _, id := range []uint32{1, 3} {
		if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
	update := borrowScheduledFrame(t, c, zh2.FrameWindowUpdate, 1, 1)
	wakes = 0
	trailers := fieldsWire(3, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: "x-end", Value: "yes"}})
	if err := input(t, c, trailers); err != nil {
		t.Fatal(err)
	}
	if ready, err := update.Ready(); !ready || err != nil || wakes != 0 {
		t.Fatalf("stream 1 after stream 3 ended: ready=%t err=%v wakes=%d", ready, err, wakes)
	}
	if err := update.Advance(len(update.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
}

func TestStreamCreditAtPeerEnd(t *testing.T) {
	request := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/upload"}}
	data := wire(zh2.FrameData, zh2.FlagEndStream, 1, []byte("bc"))
	trailers := fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: "x-end", Value: "yes"}})
	peerError := zh2.GoAwayError(zh2.ErrCodeInternalError)
	goaway := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, zh2.ErrCodeInternalError))
	status := []zh2.Header{{Name: ":status", Value: "204"}}
	for _, tc := range []struct {
		name                 string
		end                  []byte
		accepted, replyEarly bool
		drain, retain        bool
		confirmed            int
		finalCredit          uint32
		wantWakes            int
		cause                error
	}{
		// Immediate DATA return already wakes the owner, even for an accepted update.
		{name: "private before final DATA", end: data, replyEarly: true, finalCredit: 2, wantWakes: 1},
		{name: "accepted before final DATA", end: data, accepted: true, replyEarly: true, finalCredit: 2, wantWakes: 1},
		{name: "private before retained DATA", end: data, drain: true, retain: true, finalCredit: 2, wantWakes: 1},
		{name: "accepted before retained DATA", end: data, accepted: true, drain: true, retain: true, finalCredit: 2},
		{name: "private while draining", end: trailers, drain: true, wantWakes: 1},
		{name: "accepted while draining", end: trailers, accepted: true, drain: true},
		{name: "private before trailers", end: trailers, wantWakes: 1},
		{name: "partly written before trailers", end: trailers, accepted: true, confirmed: 1},
		{name: "private before error GOAWAY", end: goaway, cause: peerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stream zh2.StreamRef
			var loan zh2.DataLoan
			wakes := 0
			c := rawServer(t, zh2.Options{Streams: 1, Loans: 1, OnComplete: returning(t),
				Wake:      func() { wakes++ },
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnData: func(_ zh2.StreamRef, d zh2.DataChunk, end bool) {
					if end && tc.retain {
						var err error
						if loan, err = d.Retain(); err != nil {
							t.Fatal(err)
						}
					}
				},
			})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, request)); err != nil {
				t.Fatal(err)
			}
			respond := func() {
				t.Helper()
				if _, err := stream.SendHeaders(status, true); err != nil {
					t.Fatal(err)
				}
				if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameHeaders || !frames[0].HasFlag(zh2.FlagEndStream) {
					t.Fatalf("response frames: %v", frames)
				}
			}
			if tc.replyEarly || tc.drain {
				respond()
			}
			if tc.drain {
				if err := c.Drain(time.Time{}); err != nil {
					t.Fatal(err)
				}
				admitScheduledFrame(t, c, zh2.FrameGoAway, 0, 0)
			}
			if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
				t.Fatal(err)
			}
			update := func(id, increment uint32) zh2.Output {
				t.Helper()
				o, err := c.NextOutput()
				want := wire(zh2.FrameWindowUpdate, 0, id, zh2.EncodeWindowUpdate(increment))
				if err != nil || !slices.Equal(o.Bytes(), want) {
					t.Fatalf("expected WINDOW_UPDATE(%d, %d), got %x, %v", id, increment, o.Bytes(), err)
				}
				return o
			}
			connCredit := update(0, 1)
			if err := connCredit.Advance(len(connCredit.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			held := update(1, 1)
			if tc.accepted {
				if err := held.Accept(); err != nil {
					t.Fatal(err)
				}
				if err := held.Advance(tc.confirmed, nil); err != iox.ErrWouldBlock {
					t.Fatalf("confirmed prefix %d: %v", tc.confirmed, err)
				}
			}
			suffix := slices.Clone(held.Bytes())
			// The owner has consumed the last wake. A partial frame
			// must leave the update alone.
			wakes = 0
			end := tc.end
			if tc.drain {
				last := len(end) - 1
				if err := input(t, c, end[:last]); err != nil || wakes != 0 {
					t.Fatalf("partial frame: err=%v wakes=%d", err, wakes)
				}
				end = end[last:]
			}
			if err := input(t, c, end); err != tc.cause {
				t.Fatalf("peer end: got %v, want %v", err, tc.cause)
			}
			if tc.cause == nil && (wakes != tc.wantWakes || c.Drained()) {
				t.Errorf("held update: wakes=%d, want %d, drained=%t", wakes, tc.wantWakes, c.Drained())
			}
			if !slices.Equal(held.Bytes(), suffix) {
				t.Fatal("peer end changed the borrowed bytes")
			}
			ready, err := held.Ready()
			if tc.accepted {
				if !ready || err != nil || held.Discard() != zh2.ErrInvalidTransition {
					t.Fatalf("accepted credit after peer end: ready=%t err=%v", ready, err)
				}
				if err := held.Advance(len(suffix), nil); err != nil {
					t.Fatal(err)
				}
			} else {
				want := tc.cause
				if want == nil {
					want = zh2.ErrStreamClosed
				}
				if acceptErr := held.Accept(); ready || err != want || acceptErr != want {
					t.Fatalf("private credit after peer end: ready=%t err=%v accept=%v, want %v", ready, err, acceptErr, want)
				}
				if err := held.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.cause != nil {
				frames := outputs(t, c)
				if len(frames) != 1 || frames[0].Type != zh2.FrameGoAway || c.Err() != tc.cause {
					t.Fatalf("terminal output: %v, cause=%v", frames, c.Err())
				}
				return
			}
			if tc.drain && !c.Drained() {
				t.Fatal("last output did not finish drain")
			}
			if tc.retain {
				if string(loan.Bytes()) != "bc" {
					t.Fatal("lost retained DATA")
				}
				if err := loan.Return(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.finalCredit != 0 {
				remaining := update(0, tc.finalCredit)
				if err := remaining.Advance(len(remaining.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.replyEarly && !tc.drain {
				respond()
			}
			if _, err := c.NextOutput(); stream.Valid() || c.Closed() || err != iox.ErrWouldBlock {
				t.Fatalf("after settlement: stream live=%t closed=%t next output=%v", stream.Valid(), c.Closed(), err)
			}
		})
	}
}

// The receiver holds a large DATA loan until its chosen request delivers two
// bytes. Two separate one-byte loans let it advertise earlier credit together
// or in installments. An optional response marks the end of those returns.
func TestCoreIncrementalCredit(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		seed, total          int
		split, marked, reply bool
	}{
		{"one-return", 1, 1, false, false, true},
		{"two-returns-late", 1, 2, true, false, false},
		{"two-returns-late-with-room", 2, 2, true, false, true},
		{"two-returns-together-with-room", 2, 2, false, false, true},
		{"marked-one", 1, 1, false, true, true},
		{"marked-two-together", 1, 2, false, true, true},
		{"marked-two-split", 1, 2, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var held []zh2.DataLoan
			var increments []int
			var primer, target, tail, marker uint32
			var markerStream zh2.StreamRef
			received := make(map[uint32]int)
			replied := make(map[uint32]bool)
			release := func(i int) {
				if err := held[i].Return(); err != nil {
					t.Fatal(err)
				}
				held[i] = zh2.DataLoan{}
			}
			respond := func(s zh2.StreamRef) {
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
					t.Fatal(err)
				}
			}
			client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
					if !end || len(h) != 1 || h[0].Value != "204" {
						t.Fatalf("unexpected response: %v, end=%v", h, end)
					}
					replied[s.ID()] = true
				}})
			server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, end bool) {
					if end && s.ID() == marker {
						markerStream = s
					} else if end {
						respond(s)
					}
				},
				OnData: func(s zh2.StreamRef, data zh2.DataChunk, end bool) {
					loan, err := data.Retain()
					if err != nil {
						t.Fatal(err)
					}
					held = append(held, loan)
					received[s.ID()] += len(data.Bytes())
					if s.ID() == target && received[target] == 2 {
						release(0)
					}
					if s.ID() == tail {
						if !end || string(data.Bytes()) != "!" {
							t.Fatal("incorrect final body")
						}
						respond(s)
					}
				}})
			t.Cleanup(func() {
				client.Abort(nil)
				server.Abort(nil)
				for i, loan := range held {
					if loan.Bytes() != nil {
						release(i)
					}
				}
				if !client.Retired() || !server.Retired() {
					t.Error("outstanding loan, ticket or output")
				}
			})
			drive := func() {
				t.Helper()
				for range 128 {
					moved := transfer(t, client, server, 65536)
					out, err := server.NextOutput()
					if err == iox.ErrWouldBlock {
						if !moved {
							return
						}
						continue
					}
					if err != nil {
						t.Fatal(err)
					}
					f, _, err := zh2.ParseFrame(out.Bytes())
					if err != nil {
						t.Fatal(err)
					}
					if f.Type == zh2.FrameWindowUpdate && f.StreamID == 0 {
						increments = append(increments, int(binary.BigEndian.Uint32(f.Payload)))
					}
					transfer(t, server, client, 65536)
				}
				t.Fatal("exchange did not reach a waiting frontier")
			}
			open := func(end bool) zh2.StreamRef {
				s, _, err := client.Request(requestFields, end)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			send := func(s zh2.StreamRef, p []byte, end bool) {
				if _, err := s.SendData(p, end); err != nil {
					t.Fatal(err)
				}
				drive()
			}
			drive()
			p, a, b, final := open(false), open(false), open(false), open(false)
			streams := []zh2.StreamRef{a, b}
			primer, target, tail = p.ID(), streams[tc.total-1].ID(), final.ID()
			if tc.marked {
				marker = open(true).ID()
			}
			drive()
			send(p, make([]byte, 65535-tc.seed-2), false)
			unit := len(held)
			send(p, []byte{1}, false)
			send(p, []byte{2}, false)
			if len(held) != unit+2 || received[primer] != 65535-tc.seed || len(increments) != 0 {
				t.Fatal("primer did not establish the initial credit")
			}
			release(unit)
			if tc.total == 2 && !tc.split {
				release(unit + 1)
			}
			drive()
			if tc.marked && tc.split {
				release(unit + 1)
				drive()
			}
			if tc.marked {
				respond(markerStream)
				drive()
				if !replied[marker] {
					t.Fatal("missing disclosure marker")
				}
				sum := 0
				for _, amount := range increments {
					sum += amount
				}
				want := []int{tc.total}
				if tc.split {
					want = []int{1, 1}
				}
				if !slices.Equal(increments, want) {
					t.Fatalf("credit increments %v, want %v", increments, want)
				}
				send(streams[sum-1], []byte("xx"), false)
			} else {
				early := tc.total
				if tc.split {
					early = 1
				}
				if !slices.Equal(increments, []int{early}) {
					t.Fatalf("initial wire increment %v, want %d", increments, early)
				}
				send(a, []byte("xx"), false)
				if tc.split {
					release(unit + 1)
					drive()
					if !slices.Equal(increments, []int{1, 1}) {
						t.Fatalf("split wire increments %v", increments)
					}
				}
				send(b, []byte("xx"), false)
			}
			send(final, []byte("!"), true)
			if replied[tail] != tc.reply {
				t.Fatalf("final response=%v, body bytes=%v, increments=%v", replied[tail], received, increments)
			}
			if !tc.reply {
				other := open(true)
				drive()
				if received[a.ID()] != 2 || received[b.ID()] != 1 || received[tail] != 0 || !replied[other.ID()] {
					t.Fatalf("waiting DATA and concurrent response: received=%v replies=%v", received, replied)
				}
			}
		})
	}
}
