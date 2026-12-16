// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestLocalResetWithdrawsOnlyStreamCredit(t *testing.T) {
	var s zh2.StreamRef
	c := rawServer(t, zh2.Options{OnData: func(stream zh2.StreamRef, _ zh2.DataChunk, _ bool) { s = stream }})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
		t.Fatal(err)
	}
	connCredit, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(connCredit.Bytes())
	if err != nil || f.Type != zh2.FrameWindowUpdate || f.StreamID != 0 {
		t.Fatalf("connection credit = %+v, %v", f, err)
	}
	if err := connCredit.Advance(len(connCredit.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	held, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err = zh2.ParseFrame(held.Bytes())
	if err != nil || f.Type != zh2.FrameWindowUpdate || f.StreamID != s.ID() {
		t.Fatalf("stream credit = %+v, %v", f, err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("bc"))); err != nil {
		t.Fatal(err)
	}
	if err := s.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if ready, err := held.Ready(); ready || err != zh2.ErrStreamReset || held.Accept() != zh2.ErrStreamReset {
		t.Fatalf("withdrawn credit ready = %t, err = %v", ready, err)
	}
	if err := held.Discard(); err != nil {
		t.Fatal(err)
	}
	fs := outputs(t, c)
	if len(fs) != 2 || fs[0].Type != zh2.FrameWindowUpdate || fs[0].StreamID != 0 ||
		fs[1].Type != zh2.FrameRSTStream || fs[1].StreamID != s.ID() {
		t.Fatalf("remaining output = %+v", fs)
	}
	if increment, err := zh2.ParseWindowUpdate(fs[0]); err != nil || increment != 2 {
		t.Fatalf("remaining connection credit = %d, err = %v", increment, err)
	}
}

func TestCoreBlockedDataPrecedesReusedTrailerSlot(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 3})
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		t.Fatal(err)
	}
	a, first, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	b, second, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := second.Return(); err != nil {
		t.Fatal(err)
	}
	data, err := a.SendData([]byte{'a'}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Return(); err != nil {
		t.Fatal(err)
	}
	// The later trailer now occupies a lower slot than its preceding DATA.
	trailer, err := a.SendHeaders([]zh2.Header{{Name: "x-end", Value: "yes"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := b.SendData(nil, true)
	if err != nil {
		t.Fatal(err)
	}
	before := outputs(t, c)
	if len(before) != 1 || before[0].StreamID != b.ID() || before[0].Type != zh2.FrameData {
		t.Fatalf("before credit: %+v", before)
	}
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, a.ID(), []byte{0, 0, 0, 1})); err != nil {
		t.Fatal(err)
	}
	after := outputs(t, c)
	if len(after) != 2 || after[0].StreamID != a.ID() || after[0].Type != zh2.FrameData ||
		string(after[0].Payload) != "a" || after[1].StreamID != a.ID() ||
		after[1].Type != zh2.FrameHeaders || after[1].Flags&zh2.FlagEndStream == 0 {
		t.Fatalf("after credit: %+v", after)
	}
	for _, ticket := range []zh2.Ticket{data, trailer, sibling} {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
}

// A blocked oldest upload lets a sibling complete from the middle of
// the admission order. Its callback immediately reuses the freed slot.
func TestCoreOldestCommandAfterSlotReuse(t *testing.T) {
	var streams [3]zh2.StreamRef
	var middle zh2.Ticket
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: 3, Commands: 3,
		OnComplete: func(ticket zh2.Ticket) {
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if ticket == middle {
				if _, err := streams[1].SendData(nil, true); err != nil {
					t.Fatal(err)
				}
			}
		},
	})
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 1}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		t.Fatal(err)
	}
	for i := range streams {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		streams[i] = s
	}
	outputs(t, c)
	send := func(i int, data string) zh2.Ticket {
		t.Helper()
		ticket, err := streams[i].SendData([]byte(data), false)
		if err != nil {
			t.Fatal(err)
		}
		return ticket
	}
	first := send(0, "ab")
	middle = send(1, "c")
	send(2, "d")
	next := func(i int, payload string) {
		t.Helper()
		out, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		f, _, err := zh2.ParseFrame(out.Bytes())
		if err != nil || f.Type != zh2.FrameData || f.StreamID != streams[i].ID() || string(f.Payload) != payload {
			t.Fatalf("want stream %d payload %q, got %+v, %v", streams[i].ID(), payload, f, err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
	}
	next(0, "a")
	next(1, "c")
	if r, ok := first.Observe(); !ok || r.Done || r.Written != 1 || r.WireWritten != 10 {
		t.Fatalf("partial command: %+v, %v", r, ok)
	}
	if _, ok := middle.Observe(); ok {
		t.Fatal("returned ticket still resolves")
	}
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, streams[0].ID(), []byte{0, 0, 0, 1})); err != nil {
		t.Fatal(err)
	}
	next(0, "b")
	next(2, "d")
	next(1, "")
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("extra output: %v", err)
	}
}

func setPeerWindows(t *testing.T, c *zh2.Conn, sizes ...uint32) {
	t.Helper()
	var settings []zh2.Setting
	for _, n := range sizes {
		settings = append(settings, zh2.Setting{ID: zh2.SettingsInitialWindowSize, Value: n})
	}
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings(settings))); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyDataAfterWindowReduction(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	const initial = zh2.DefaultInitialWindowSize
	setPeerWindows(t, c, initial)
	s, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendData(make([]byte, initial), false); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)

	// Normal exhaustion of both windows still permits an empty frame.
	if _, err := s.SendData(nil, false); err != nil {
		t.Fatal(err)
	}
	o := borrowScheduledFrame(t, c, zh2.FrameData, s.ID(), 0)
	setPeerWindows(t, c, initial-1)
	if ready, err := o.Ready(); ready || err != nil {
		t.Fatalf("prepared DATA at -1: ready=%t err=%v", ready, err)
	}
	if err := o.Discard(); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
	for _, credit := range []int{-1, 0} {
		if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
			t.Fatalf("empty DATA at %d after reduction: %v", credit, err)
		}
		if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, s.ID(), zh2.EncodeWindowUpdate(1))); err != nil {
			t.Fatal(err)
		}
	}
	// The connection still has zero credit. Once admitted, a second
	// reduction cannot withdraw the remaining bytes of the frame.
	o = borrowScheduledFrame(t, c, zh2.FrameData, s.ID(), 0)
	if err := o.Accept(); err != nil {
		t.Fatal(err)
	}
	if err := o.Advance(1, nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	setPeerWindows(t, c, initial-3)
	if ready, err := o.Ready(); !ready || err != nil {
		t.Fatalf("accepted DATA at -1: ready=%t err=%v", ready, err)
	}
	if err := o.Advance(len(o.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("unexpected output after DATA: %v", err)
	}
}

func TestEmptyDataAcrossRepeatedSettings(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	setPeerWindows(t, c, 1)
	s, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendData([]byte("x"), false); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if _, err := s.SendData(nil, false); err != nil {
		t.Fatal(err)
	}

	// Both frames peak at 2 and finish at 1. Only the first leaves
	// the stream at zero after passing through negative credit.
	setPeerWindows(t, c, 2, 0, 1, 1)
	admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("empty DATA after -1 to 0: %v", err)
	}
	setPeerWindows(t, c, 2, 1, 1)
	admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
	admitScheduledFrame(t, c, zh2.FrameData, s.ID(), 0)
}

// Each window can become usable first. The second grant must expose
// the queued DATA even if the owner polled between every update.
func TestBlockedDataBothWindows(t *testing.T) {
	for _, first := range []string{"stream", "connection"} {
		t.Run(first, func(t *testing.T) {
			wakes := 0
			c := core(t, zh2.ClientRole, zh2.Options{
				Streams: 1, Commands: 1, Wake: func() { wakes++ },
			})
			peerLimit(t, c, 1)
			s, opening, err := c.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			blocked := func() {
				t.Helper()
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					t.Fatalf("expected blocked DATA, got %v", err)
				}
			}
			if _, err := s.SendData(nil, false); err != iox.ErrWouldBlock {
				t.Fatalf("held command slot: %v", err)
			}
			wakes = 0
			if err := opening.Return(); err != nil || wakes != 1 {
				t.Fatalf("return: err=%v wakes=%d", err, wakes)
			}
			blocked()
			// Spend both windows, then reduce the stream window to -1.
			sent, err := s.SendData(make([]byte, 65535), false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err := sent.Return(); err != nil {
				t.Fatal(err)
			}
			settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 65534}})
			if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			last, err := s.SendData([]byte("xy"), true)
			if err != nil {
				t.Fatal(err)
			}
			blocked()
			grant := func(id, n uint32) {
				t.Helper()
				wakes = 0
				err := input(t, c, wire(zh2.FrameWindowUpdate, 0, id, zh2.EncodeWindowUpdate(n)))
				if err != nil || wakes != 1 {
					t.Fatalf("grant %d on %d: err=%v wakes=%d", n, id, err, wakes)
				}
			}
			a, b := s.ID(), uint32(0)
			if first == "connection" {
				a, b = b, a
			}
			grant(s.ID(), 1) // zero stream credit
			blocked()
			grant(a, 1)
			blocked()
			grant(a, 1) // keep both bytes for the eventual frame
			blocked()
			grant(b, 2)
			fs := outputs(t, c)
			if len(fs) != 1 || fs[0].Type != zh2.FrameData || fs[0].StreamID != s.ID() ||
				!fs[0].HasFlag(zh2.FlagEndStream) || string(fs[0].Payload) != "xy" {
				t.Fatalf("after both grants: %+v", fs)
			}
			if err := last.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A grant can run while both an opening and an upload are blocked.
// Releasing one condition must expose just its command. If both become
// usable between probes, the older request wins.
func TestCoreCommandGates(t *testing.T) {
	for _, first := range []string{"opening", "data", "both"} {
		t.Run(first, func(t *testing.T) {
			c := core(t, zh2.ClientRole, zh2.Options{Streams: 3, Commands: 3, OnComplete: returning(t)})
			peerLimit(t, c, 3)
			open := func() zh2.StreamRef {
				t.Helper()
				s, _, err := c.Request(requestFields, false)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			upload, drain := open(), open()
			outputs(t, c)
			if _, err := drain.SendData(make([]byte, 65535), false); err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			waiting := open()
			peerLimit(t, c, 2)
			if _, err := upload.SendData([]byte("x"), true); err != nil {
				t.Fatal(err)
			}
			if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameSettings {
				t.Fatalf("expected only SETTINGS acknowledgment, got %+v", fs)
			}
			if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, upload.ID(), []byte{0x88})); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := input(t, c, wire(zh2.FrameData, 0, upload.ID(), []byte("y"))); err != nil {
					t.Fatal(err)
				}
				if fs := outputs(t, c); len(fs) != 2 || fs[0].Type != zh2.FrameWindowUpdate || fs[1].Type != zh2.FrameWindowUpdate {
					t.Fatalf("expected only grants, got %+v", fs)
				}
			}
			// Empty DATA needs neither permission.
			if _, err := drain.SendData(nil, true); err != nil {
				t.Fatal(err)
			}
			if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameData || fs[0].StreamID != drain.ID() ||
				len(fs[0].Payload) != 0 || !fs[0].HasFlag(zh2.FlagEndStream) {
				t.Fatalf("expected empty DATA, got %+v", fs)
			}
			credit := func() {
				if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, 0, zh2.EncodeWindowUpdate(1))); err != nil {
					t.Fatal(err)
				}
			}
			check := func(ids ...uint32) {
				t.Helper()
				fs := outputs(t, c)
				if len(fs) != 0 && fs[0].Type == zh2.FrameSettings {
					fs = fs[1:]
				}
				if len(fs) != len(ids) {
					t.Fatalf("want streams %v, got %+v", ids, fs)
				}
				for i, id := range ids {
					f := fs[i]
					if f.StreamID != id || (id == waiting.ID() && f.Type != zh2.FrameHeaders) ||
						(id == upload.ID() && (f.Type != zh2.FrameData || string(f.Payload) != "x")) {
						t.Fatalf("want streams %v, got %+v", ids, fs)
					}
				}
			}
			switch first {
			case "opening":
				peerLimit(t, c, 3)
				check(waiting.ID())
				credit()
				check(upload.ID())
			case "data":
				credit()
				check(upload.ID())
				peerLimit(t, c, 3)
				check(waiting.ID())
			case "both":
				credit()
				peerLimit(t, c, 3)
				check(waiting.ID(), upload.ID())
			}
		})
	}
}

// The command after the first empty frame is itself empty, but it
// cannot pass the blocked upload on its stream. Reuse the freed slot
// before granting credit to check both stream order and command age.
func TestCoreCommandBehindBlockedUpload(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 4, Commands: 4, OnComplete: returning(t)})
	peerLimit(t, c, 4)
	open := func() zh2.StreamRef {
		t.Helper()
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	a, b, first, second := open(), open(), open(), open()
	outputs(t, c)
	exhaustConnectionWindow(t, c, b)
	queue := func(s zh2.StreamRef, data []byte) {
		t.Helper()
		if _, err := s.SendData(data, false); err != nil {
			t.Fatal(err)
		}
	}
	queue(a, []byte("a"))
	queue(b, nil)
	queue(a, nil)
	queue(b, nil)
	admitScheduledFrame(t, c, zh2.FrameData, b.ID(), 0)
	queue(b, []byte("b"))

	// A command turn falls between the two resets. The first empty
	// frame on a still waits even though the second reset is pending.
	id1, id2 := first.ID(), second.ID()
	if err := first.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := second.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameRSTStream, id1, 0)
	admitScheduledFrame(t, c, zh2.FrameData, b.ID(), 0)
	admitScheduledFrame(t, c, zh2.FrameRSTStream, id2, 0)
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("blocked upload: %v", err)
	}
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, 0, zh2.EncodeWindowUpdate(2))); err != nil {
		t.Fatal(err)
	}
	fs := outputs(t, c)
	if len(fs) != 3 || fs[0].StreamID != a.ID() || string(fs[0].Payload) != "a" ||
		fs[1].StreamID != a.ID() || len(fs[1].Payload) != 0 ||
		fs[2].StreamID != b.ID() || string(fs[2].Payload) != "b" {
		t.Fatalf("expected upload, empty frame, then reused ticket: %+v", fs)
	}
}

// A younger command can run while an opening and a DATA frame wait.
// Exposing its successor and reusing its ticket must preserve both waits.
func TestCoreCommandPrefix(t *testing.T) {
	for _, first := range []string{"opening", "data", "both"} {
		t.Run(first, func(t *testing.T) {
			c := core(t, zh2.ClientRole, zh2.Options{Streams: 3, Commands: 4, OnComplete: returning(t)})
			peerLimit(t, c, 3)
			open := func() zh2.StreamRef {
				t.Helper()
				s, _, err := c.Request(requestFields, false)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			upload, drain := open(), open()
			outputs(t, c)
			exhaustConnectionWindow(t, c, drain)
			waiting := open()
			peerLimit(t, c, 2)
			admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
			if _, err := upload.SendData([]byte("x"), true); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err := drain.SendData(nil, false); err != nil {
					t.Fatal(err)
				}
			}
			admitScheduledFrame(t, c, zh2.FrameData, drain.ID(), 0)
			if _, err := drain.SendData(nil, true); err != nil {
				t.Fatal(err)
			}
			admitScheduledFrame(t, c, zh2.FrameData, drain.ID(), 0)

			credit := func() {
				if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, 0, zh2.EncodeWindowUpdate(1))); err != nil {
					t.Fatal(err)
				}
			}
			allowOpening := func() {
				peerLimit(t, c, 3)
				admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
				admitScheduledFrame(t, c, zh2.FrameHeaders, waiting.ID(), 0)
			}
			switch first {
			case "opening":
				allowOpening()
				credit()
				admitScheduledFrame(t, c, zh2.FrameData, upload.ID(), 0)
			case "data":
				credit()
				admitScheduledFrame(t, c, zh2.FrameData, upload.ID(), 0)
				allowOpening()
			case "both":
				credit()
				allowOpening()
				admitScheduledFrame(t, c, zh2.FrameData, upload.ID(), 0)
			}
			admitScheduledFrame(t, c, zh2.FrameData, drain.ID(), 0)
		})
	}
}

// Connection credit can unblock an older command without marking its
// stream. Its age still takes precedence over the next empty frame.
func TestCoreOldestCommandAfterConnectionCredit(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 3, OnComplete: returning(t)})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	open := func() zh2.StreamRef {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		return s
	}
	a, b, drain := open(), open(), open()
	if _, err := drain.SendData(make([]byte, 65535), true); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if _, err := a.SendData([]byte("a"), true); err != nil {
		t.Fatal(err)
	}
	for _, end := range []bool{false, true} {
		if _, err := b.SendData(nil, end); err != nil {
			t.Fatal(err)
		}
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(out.Bytes())
	if err != nil || f.Type != zh2.FrameData || f.StreamID != b.ID() || f.HasFlag(zh2.FlagEndStream) {
		t.Fatalf("expected the first empty frame, got %+v, %v", f, err)
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, 0, []byte{0, 0, 0, 1})); err != nil {
		t.Fatal(err)
	}
	fs := outputs(t, c)
	if len(fs) != 2 || fs[0].StreamID != a.ID() || string(fs[0].Payload) != "a" ||
		fs[1].StreamID != b.ID() || !fs[1].HasFlag(zh2.FlagEndStream) {
		t.Fatalf("after connection credit: %+v", fs)
	}
}

func TestCoreResetPrecedesOldestEligibleStreamHead(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 3, Commands: 3, OnComplete: returning(t)})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	var streams [3]zh2.StreamRef
	for i := range streams {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		streams[i] = s
	}
	outputs(t, c)

	// The second stream owns the oldest command, then the first stream
	// becomes eligible. A reset on the last stream takes priority over both.
	order := [...]int{1, 0, 1}
	for i, stream := range order {
		if _, err := streams[stream].SendData([]byte{byte(i)}, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := streams[2].Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if len(frames) != 4 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != streams[2].ID() {
		t.Fatalf("reset and queued data = %+v", frames)
	}
	for i, stream := range order {
		f := frames[i+1]
		if f.Type != zh2.FrameData || f.StreamID != streams[stream].ID() || !bytes.Equal(f.Payload, []byte{byte(i)}) {
			t.Fatalf("data frame %d = %+v, want stream %d with byte %d", i, f, streams[stream].ID(), i)
		}
	}
}

func TestCoreResetUnlinksOutstandingCommandsBeforeCallback(t *testing.T) {
	var sibling zh2.StreamRef
	var reused bool
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 3, OnComplete: func(ticket zh2.Ticket) {
		result, _ := ticket.Observe()
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
		if result.Err == zh2.ErrStreamReset && !reused {
			reused = true
			if _, err := sibling.SendData([]byte{'s'}, true); err != nil {
				t.Fatal(err)
			}
		}
	}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	a, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	sibling, _, err = c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	for _, data := range []byte("abc") {
		if _, err := a.SendData([]byte{data}, false); err != nil {
			t.Fatal(err)
		}
	}
	first, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err = first.Accept(); err != nil {
		t.Fatal(err)
	}
	if err = a.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err = first.Advance(len(first.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if !reused || len(frames) != 2 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != a.ID() ||
		frames[1].Type != zh2.FrameData || frames[1].StreamID != sibling.ID() || string(frames[1].Payload) != "s" {
		t.Fatalf("after reset: reused=%v frames=%+v", reused, frames)
	}
}

// Park commands across both levels of the slot index. Slot order must
// not displace an older command when a single setting wakes them all.
func TestCoreOutputCandidates(t *testing.T) {
	const n = 4097
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: n, Commands: 8, Loans: 1, OnComplete: returning(t),
	})
	feed := func(typ uint8, id uint32, payload []byte) {
		t.Helper()
		if err := input(t, c, wire(typ, 0, id, payload)); err != nil {
			t.Fatal(err)
		}
	}
	feed(zh2.FrameSettings, 0, zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsMaxConcurrentStreams, Value: n},
		{ID: zh2.SettingsInitialWindowSize, Value: 0},
	}))
	outputs(t, c)
	streams := make([]zh2.StreamRef, n)
	for i := range streams {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		streams[i] = s
		out, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
	}
	send := func(i int, data string) {
		t.Helper()
		if _, err := streams[i].SendData([]byte(data), true); err != nil {
			t.Fatal(err)
		}
	}
	order := []int{4096, 64, 4095, 0, 63}
	for _, i := range order {
		send(i, "x")
	}
	quiet := func() {
		t.Helper()
		if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
			t.Fatalf("expected a blocked probe, got %v", err)
		}
	}
	quiet()
	feed(zh2.FrameWindowUpdate, 0, []byte{0, 0, 0, 1})
	quiet()
	send(65, "")
	if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameData || fs[0].StreamID != streams[65].ID() || !fs[0].HasFlag(zh2.FlagEndStream) {
		t.Fatalf("empty end at zero credit: %+v", fs)
	}
	feed(zh2.FrameSettings, 0, zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 1}}))
	fs := outputs(t, c)
	if len(fs) != len(order)+1 || fs[0].Type != zh2.FrameSettings || !fs[0].HasFlag(zh2.FlagACK) {
		t.Fatalf("expected ACK then %d commands, got %+v", len(order), fs)
	}
	for j, i := range order {
		f := fs[j+1]
		if f.Type != zh2.FrameData || f.StreamID != streams[i].ID() || string(f.Payload) != "x" || !f.HasFlag(zh2.FlagEndStream) {
			t.Fatalf("command %d for stream %d, got %+v", j, streams[i].ID(), f)
		}
	}

	// Leave a high slot marked across abort. A new connection initially
	// has no slots and must not inspect any from the previous generation.
	if err := streams[n-1].Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	c.Abort(zh2.ErrClosed)
	if err := c.Reuse(zh2.ClientRole); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	quiet()
}

func TestCorePreparedDataWindowLimit(t *testing.T) {
	for _, role := range []zh2.Role{zh2.ClientRole, zh2.ServerRole} {
		roleName := "client"
		if role == zh2.ServerRole {
			roleName = "server"
		}
		for _, scope := range []string{"connection", "stream", "settings"} {
			for _, state := range []string{"prepared-limit", "prepared-overflow", "accepted-limit"} {
				t.Run(roleName+"/"+scope+"/"+state, func(t *testing.T) {
					var serverStream zh2.StreamRef
					client := core(t, zh2.ClientRole, zh2.Options{})
					server := core(t, zh2.ServerRole, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { serverStream = s }})
					s, h, err := client.Request(requestFields, false)
					if err != nil {
						t.Fatal(err)
					}
					pump(t, client, server, 20000)
					if err := h.Return(); err != nil {
						t.Fatal(err)
					}
					c := client
					if role == zh2.ServerRole {
						c, s = server, serverStream
						h, err = s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
						if err != nil {
							t.Fatal(err)
						}
						pump(t, client, server, 20000)
						if err := h.Return(); err != nil {
							t.Fatal(err)
						}
					}
					var payload [4]byte
					if scope == "settings" {
						binary.BigEndian.PutUint32(payload[:], 1)
						if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, s.ID(), payload[:])); err != nil {
							t.Fatal(err)
						}
					}
					ticket, err := s.SendData([]byte("x"), false)
					if err != nil {
						t.Fatal(err)
					}
					o, err := c.NextOutput()
					if err != nil {
						t.Fatal(err)
					}
					if state == "accepted-limit" {
						for range 2 {
							if err := o.Accept(); err != nil {
								t.Fatal(err)
							}
						}
						if err := o.Advance(5, iox.ErrWouldBlock); err != iox.ErrWouldBlock {
							t.Fatal(err)
						}
					}
					original := bytes.Clone(o.Bytes())
					increment := uint32(0x7fffffff - 65535)
					if state != "prepared-limit" {
						increment++
					}
					if scope == "settings" {
						p := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: increment + 65534}})
						err = input(t, c, wire(zh2.FrameSettings, 0, 0, p))
					} else {
						id := s.ID()
						if scope == "connection" {
							id = 0
						}
						binary.BigEndian.PutUint32(payload[:], increment)
						err = input(t, c, wire(zh2.FrameWindowUpdate, 0, id, payload[:]))
					}
					if !bytes.Equal(o.Bytes(), original) {
						t.Fatal("peer update mutated outstanding output")
					}
					if state != "prepared-overflow" {
						if err != nil || c.Err() != nil {
							t.Fatalf("valid window rejected: %v, %v", err, c.Err())
						}
						if ready, err := o.Ready(); !ready || err != nil {
							t.Fatalf("valid output: ready=%v err=%v", ready, err)
						}
						if err := o.Advance(len(o.Bytes()), nil); err != nil {
							t.Fatal(err)
						}
						if result, ok := ticket.Observe(); !ok || !result.Done || result.Err != nil || result.Written != 1 {
							t.Fatalf("DATA result: %+v, %v", result, ok)
						}
						if state == "accepted-limit" {
							id := s.ID()
							if scope == "connection" {
								id = 0
							}
							binary.BigEndian.PutUint32(payload[:], 1)
							err := input(t, c, wire(zh2.FrameWindowUpdate, 0, id, payload[:]))
							if scope == "connection" {
								if err != zh2.ErrFlowControlOverflow {
									t.Fatalf("repeated admission charged connection credit twice: %v", err)
								}
							} else {
								if err != nil {
									t.Fatal(err)
								}
								if _, err := s.SendData(nil, false); err != zh2.ErrInvalidTransition {
									t.Fatalf("repeated admission charged stream credit twice: %v", err)
								}
							}
						}
					} else {
						if scope == "stream" {
							if err != nil || c.Err() != nil {
								t.Fatalf("stream overflow failed parent: %v, %v", err, c.Err())
							}
						} else if err != zh2.ErrFlowControlOverflow || c.Err() != err {
							t.Fatalf("connection overflow hidden: %v, %v", err, c.Err())
						}
						if ready, err := o.Ready(); ready || err == nil {
							t.Fatalf("overflow kept output admissible: %v, %v", ready, err)
						}
						if err := o.Discard(); err != nil {
							t.Fatal(err)
						}
						if result, ok := ticket.Observe(); !ok || !result.Done || result.Err == nil || result.Written != 0 || result.WireWritten != 0 {
							t.Fatalf("rejected DATA result: %+v, %v", result, ok)
						}
						frames := outputs(t, c)
						if len(frames) != 1 {
							t.Fatalf("overflow output: %+v", frames)
						}
						if scope == "stream" {
							code, err := zh2.ParseRSTStream(frames[0])
							if frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != s.ID() || err != nil || code != zh2.ErrCodeFlowControlError {
								t.Fatalf("stream error: %+v, %v", frames[0], err)
							}
						} else {
							_, code, _, err := zh2.ParseGoAway(frames[0])
							if frames[0].Type != zh2.FrameGoAway || err != nil || code != zh2.ErrCodeFlowControlError {
								t.Fatalf("connection error: %+v, %v", frames[0], err)
							}
						}
					}
					if err := ticket.Return(); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestCorePreparedDataCreditRecovery(t *testing.T) {
	client := core(t, zh2.ClientRole, zh2.Options{})
	server := core(t, zh2.ServerRole, zh2.Options{})
	first, h1, err := client.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	second, h2, err := client.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 20000)
	if h1.Return() != nil || h2.Return() != nil {
		t.Fatal("header tickets not complete")
	}
	var increment [4]byte
	binary.BigEndian.PutUint32(increment[:], 0x7fffffff-65535)
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, 0, increment[:])); err != nil {
		t.Fatal(err)
	}
	pending, err := first.SendData([]byte("x"), false)
	if err != nil {
		t.Fatal(err)
	}
	o, err := client.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, second.ID(), increment[:])); err != nil {
		t.Fatal(err)
	}
	if ready, err := o.Ready(); !ready || err != nil {
		t.Fatalf("unrelated stream update affected prepared DATA: %v, %v", ready, err)
	}
	if err := first.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := o.Discard(); err != nil {
		t.Fatal(err)
	}
	if result, ok := pending.Observe(); !ok || !result.Done || result.Err != zh2.ErrStreamReset || result.Written != 0 {
		t.Fatalf("withdrawn DATA: %+v, %v", result, ok)
	}
	if err := pending.Return(); err != nil {
		t.Fatal(err)
	}
	if frames := outputs(t, client); len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream {
		t.Fatalf("withdrawal output: %+v", frames)
	}
	ticket, err := second.SendData([]byte("y"), false)
	if err != nil {
		t.Fatal(err)
	}
	if frames := outputs(t, client); len(frames) != 1 || frames[0].Type != zh2.FrameData || string(frames[0].Payload) != "y" {
		t.Fatalf("credit recovery did not permit next stream: %+v", frames)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	// The connection is one byte below its limit after the second stream's DATA.
	binary.BigEndian.PutUint32(increment[:], 2)
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, 0, increment[:])); err != zh2.ErrFlowControlOverflow {
		t.Fatalf("withdrawal lost or overflowed connection credit: %v", err)
	}
}
