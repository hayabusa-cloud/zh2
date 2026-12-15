// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"testing"

	"code.hybscloud.com/zh2"
)

// Replace each answered PING immediately. Even a one-entry queue can
// stay nonempty across every transmission.
func TestPingServiceAcrossStreams(t *testing.T) {
	var streams [3]zh2.StreamRef
	c := rawServer(t, zh2.Options{Streams: 3, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		streams[s.ID()/2] = s
	}})
	defer c.Abort(nil)
	for _, id := range []uint32{1, 3, 5} {
		if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	if err := streams[1].Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	ticket, err := streams[2].SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	ping := wire(zh2.FramePing, 0, 0, make([]byte, 8))
	send := func(i uint64) {
		t.Helper()
		binary.BigEndian.PutUint64(ping[9:], i)
		if err := input(t, c, ping); err != nil {
			t.Fatal(err)
		}
	}
	reply := func(i uint64) {
		t.Helper()
		o, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		f, _, err := zh2.ParseFrame(o.Bytes())
		if err != nil || f.Type != zh2.FramePing || !f.HasFlag(zh2.FlagACK) || len(f.Payload) != 8 || binary.BigEndian.Uint64(f.Payload) != i {
			t.Fatalf("PING reply %d: %+v, %v", i, f, err)
		}
		// Re-observe, admit, report a partial write and accept again.
		admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
	}
	var i uint64
	send(i)
	for _, want := range []struct {
		kind       uint8
		id, credit uint32
	}{
		{zh2.FrameWindowUpdate, 0, 1},
		{zh2.FrameRSTStream, 3, 0},
		{zh2.FrameWindowUpdate, 1, 1},
		{zh2.FrameHeaders, 5, 0},
	} {
		for range 64 {
			reply(i)
			i++
			send(i)
		}
		admitScheduledFrame(t, c, want.kind, want.id, want.credit)
	}
	reply(i)
	if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != nil || r.WireWritten == 0 {
		t.Fatal(r)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	if pending := outputs(t, c); len(pending) != 0 {
		t.Fatal(pending)
	}
}

func TestPingServiceWithoutCompetition(t *testing.T) {
	c := rawServer(t, zh2.Options{})
	defer c.Abort(nil)
	ping := wire(zh2.FramePing, 0, 0, []byte("abcdefgh"))
	for range 65 {
		if err := input(t, c, ping); err != nil {
			t.Fatal(err)
		}
		admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
	}
	if pending := outputs(t, c); len(pending) != 0 {
		t.Fatal(pending)
	}
}

func TestPingServicePreservesControlOrder(t *testing.T) {
	ping := wire(zh2.FramePing, 0, 0, []byte("abcdefgh"))
	for _, tc := range []string{"settings", "refusal", "withdrawal", "full", "terminal"} {
		t.Run(tc, func(t *testing.T) {
			var stream zh2.StreamRef
			c := rawServer(t, zh2.Options{
				Streams: 1, OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
			})
			defer c.Abort(nil)
			feed := func(p []byte) {
				t.Helper()
				if err := input(t, c, p); err != nil {
					t.Fatal(err)
				}
			}
			feed(fieldsWire(1, zh2.FlagEndHeaders, requestFields))
			if _, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
				t.Fatal(err)
			}
			for range 64 {
				feed(ping)
				admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
			}
			feed(ping)
			switch tc {
			case "settings":
				feed(wire(zh2.FrameSettings, 0, 0, nil))
				admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
				admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
			case "refusal":
				feed(fieldsWire(3, zh2.FlagEndHeaders, requestFields))
				admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
				admitScheduledFrame(t, c, zh2.FrameRSTStream, 3, 0)
			case "withdrawal":
				// Cancel the refusal between two replies. Both PINGs survive.
				feed(fieldsWire(3, zh2.FlagEndHeaders, requestFields))
				feed(ping)
				feed(wire(zh2.FrameRSTStream, 0, 3, []byte{0, 0, 0, 8}))
			case "full":
				for range 63 {
					feed(ping)
				}
				admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
			case "terminal":
				if err := input(t, c, wire(zh2.FramePing, 0, 0, nil)); err != zh2.ErrInvalidPingLen {
					t.Fatal(err)
				}
				admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
				admitScheduledFrame(t, c, zh2.FrameGoAway, 0, 0)
				return
			}
			admitScheduledFrame(t, c, zh2.FrameHeaders, 1, 0)
			switch tc {
			case "withdrawal":
				admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
				admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
			case "full":
				for range 63 {
					admitScheduledFrame(t, c, zh2.FramePing, 0, 0)
				}
			}
			if pending := outputs(t, c); len(pending) != 0 {
				t.Fatal(pending)
			}
		})
	}
}
