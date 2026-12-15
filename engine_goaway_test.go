// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func peerGoAway(t *testing.T, c *zh2.Conn, last uint32) {
	t.Helper()
	var p [8]byte
	binary.BigEndian.PutUint32(p[:4], last)
	if err := input(t, c, wire(zh2.FrameGoAway, 0, 0, p[:])); err != nil {
		t.Fatal(err)
	}
}

func TestGoAwayReceiptDuringDrain(t *testing.T) {
	const code = zh2.ErrCodeInternalError
	want := zh2.GoAwayError(code)
	for _, stage := range []string{"queued", "prepared", "accepted", "partial", "written", "write-failure"} {
		t.Run(stage, func(t *testing.T) {
			var closeCause error
			var closes int
			c := rawServer(t, zh2.Options{OnClose: func(_ *zh2.Conn, err error) { closes++; closeCause = err }})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			if err := c.Drain(time.Time{}); err != nil {
				t.Fatal(err)
			}
			next := func(code uint32) zh2.Output {
				t.Helper()
				o, err := c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				f, _, err := zh2.ParseFrame(o.Bytes())
				last, reason, _, parseErr := zh2.ParseGoAway(f)
				if err != nil || f.Type != zh2.FrameGoAway || parseErr != nil || last != 1 || reason != code {
					t.Fatalf("GOAWAY: type=%d last=%d code=%d, want last=1 code=%d", f.Type, last, reason, code)
				}
				return o
			}
			var old zh2.Output
			if stage != "queued" {
				old = next(zh2.ErrCodeNoError)
				if stage != "prepared" {
					if err := old.Accept(); err != nil {
						t.Fatal(err)
					}
				}
				switch stage {
				case "partial":
					if err := old.Advance(5, nil); err != iox.ErrWouldBlock {
						t.Fatal(err)
					}
				case "written":
					if err := old.Advance(len(old.Bytes()), nil); err != nil {
						t.Fatal(err)
					}
				}
			}
			suffix := bytes.Clone(old.Bytes())
			if err := input(t, c, wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, code))); err != want || c.Err() != want {
				t.Fatalf("peer error: Input=%v Conn.Err=%v", err, c.Err())
			}
			if len(suffix) > 0 {
				if held, err := c.NextOutput(); err != nil || held != old || !bytes.Equal(held.Bytes(), suffix) {
					t.Fatal("peer error changed the outstanding graceful GOAWAY")
				}
				if stage == "write-failure" {
					writeErr := errors.New("transport write failed")
					if err := old.Advance(0, writeErr); err != writeErr {
						t.Fatal(err)
					}
				} else if err := old.Advance(len(suffix), nil); err != nil {
					t.Fatal(err)
				}
			}
			if stage != "write-failure" {
				c.NotifyClosed()
				if c.Closed() || c.Drained() || closes != 0 {
					t.Fatalf("before error GOAWAY: closed=%t drained=%t callbacks=%d", c.Closed(), c.Drained(), closes)
				}
				terminal := next(code)
				if err := terminal.Advance(5, nil); err != iox.ErrWouldBlock || c.Closed() {
					t.Fatalf("partial error GOAWAY: err=%v closed=%t", err, c.Closed())
				}
				if err := terminal.Advance(len(terminal.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			c.NotifyClosed()
			c.NotifyClosed()
			if _, err := c.NextOutput(); err != zh2.ErrClosed || !c.Retired() || closes != 1 || closeCause != want {
				t.Fatalf("after settlement: next=%v retired=%t callbacks=%d cause=%v", err, c.Retired(), closes, closeCause)
			}
		})
	}
}

func TestPeerErrorGoAwayAtResponseAdmission(t *testing.T) {
	const code = zh2.ErrCodeInternalError
	want := zh2.GoAwayError(code)
	for _, stage := range []string{"prepared", "accepted", "between", "continuation"} {
		t.Run(stage, func(t *testing.T) {
			var stream zh2.StreamRef
			var callbacks int
			c := rawServer(t, zh2.Options{
				HeaderBytes: 65536, HeaderBlockBytes: 131072,
				OnHeaders:  func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnComplete: func(zh2.Ticket) { callbacks++ },
			})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			ticket, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}, {Name: "x-long", Value: strings.Repeat("v", 20000)}}, true)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if stage != "prepared" {
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
			}
			written := 0
			if stage == "between" || stage == "continuation" {
				written = len(out.Bytes())
				if err := out.Advance(written, nil); err != nil {
					t.Fatal(err)
				}
				if stage == "continuation" {
					if out, err = c.NextOutput(); err != nil {
						t.Fatal(err)
					}
				}
			}
			before := bytes.Clone(out.Bytes())
			if err := input(t, c, wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, code))); err != want {
				t.Fatalf("peer GOAWAY returned %v, want %v", err, want)
			}
			if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, out.Bytes()) || callbacks != 0 {
				t.Fatal("connection failure released the outstanding output")
			}
			if stage == "prepared" {
				if ready, err := out.Ready(); ready || err != want {
					t.Fatalf("private HEADERS ready=%t err=%v, want false and %v", ready, err, want)
				}
				if err := out.Accept(); err != want {
					t.Fatalf("admitting withdrawn HEADERS returned %v", err)
				}
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			frames := outputs(t, c)
			if stage == "accepted" {
				if len(frames) == 0 || frames[0].Type != zh2.FrameHeaders || frames[0].HasFlag(zh2.FlagEndHeaders) {
					t.Fatal("missing the admitted first HEADERS")
				}
				written += 9 + len(frames[0].Payload)
				frames = frames[1:]
			}
			if stage != "prepared" {
				if len(frames) == 0 || frames[0].Type != zh2.FrameContinuation || !frames[0].HasFlag(zh2.FlagEndHeaders) {
					t.Fatal("missing final CONTINUATION before GOAWAY")
				}
				written += 9 + len(frames[0].Payload)
				frames = frames[1:]
			}
			if len(frames) != 1 || frames[0].Type != zh2.FrameGoAway {
				t.Fatal("expected only the terminal GOAWAY after the field block")
			}
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != want || r.WireWritten != written || callbacks != 1 {
				t.Fatalf("response=%+v valid=%t, want %d wire bytes and one callback (got %d)", r, ok, written, callbacks)
			}
			if err := ticket.Return(); err != nil || !c.Retired() {
				t.Fatalf("ticket return=%v retired=%t", err, c.Retired())
			}
		})
	}
}

func TestPeerErrorGoAwayWithdrawsPrivateData(t *testing.T) {
	const code = zh2.ErrCodeInternalError
	want := zh2.GoAwayError(code)
	deny := errors.New("resume denied")
	var denyResume bool
	c := core(t, zh2.ClientRole, zh2.Options{Check: func(e zh2.Event) error {
		if denyResume && e.Frontier == zh2.ResumeFrontier {
			return deny
		}
		return nil
	}})
	peerLimit(t, c, 1)
	s, opening, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := opening.Return(); err != nil {
		t.Fatal(err)
	}
	const sent = zh2.DefaultMaxFrameSize
	body, err := s.SendData(make([]byte, sent+1), true)
	if err != nil {
		t.Fatal(err)
	}
	first, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Advance(sent+9, nil); err != nil {
		t.Fatal(err)
	}
	last, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(last.Bytes())
	if err := input(t, c, wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(s.ID(), code))); err != want {
		t.Fatalf("peer GOAWAY returned %v, want %v", err, want)
	}
	denyResume = true
	if ready, err := last.Ready(); ready || err != want || c.Closed() {
		t.Fatalf("withdrawn DATA ready=%t err=%v closed=%t", ready, err, c.Closed())
	}
	if err := s.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := last.Accept(); err != want || !bytes.Equal(last.Bytes(), before) {
		t.Fatalf("withdrawn DATA admission=%v, bytes=%x", err, last.Bytes())
	}
	if err := last.Discard(); err != nil {
		t.Fatal(err)
	}
	if r, ok := body.Observe(); !ok || !r.Done || r.Err != want || r.Written != sent || r.WireWritten != sent+9 {
		t.Fatalf("confirmed DATA prefix: %+v valid=%t", r, ok)
	}
	if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameGoAway {
		t.Fatalf("expected terminal GOAWAY, got %v", fs)
	}
	if err := body.Return(); err != nil || !c.Retired() {
		t.Fatalf("return=%v retired=%t", err, c.Retired())
	}
}

func TestFailedDrainIgnoresResetFromCompletion(t *testing.T) {
	const code = zh2.ErrCodeInternalError
	want := zh2.GoAwayError(code)
	var streams [2]zh2.StreamRef
	var callbacks int
	c := rawServer(t, zh2.Options{
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { streams[s.ID()/2] = s },
		OnReset:   func(zh2.StreamRef, uint32) { t.Error("reset after peer failure") },
		OnComplete: func(ticket zh2.Ticket) {
			callbacks++
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != want || r.WireWritten != 0 {
				t.Errorf("completion %d = %+v, valid=%t", callbacks, r, ok)
			}
			if callbacks == 1 {
				// The sibling completed while the first response was still borrowed.
				if err := streams[0].Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		},
	})
	for i, id := range []uint32{1, 3} {
		if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
			t.Fatal(err)
		}
		if _, err := streams[i].SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, i == 1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := streams[0].SendData([]byte("body"), true); err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(out.Bytes())
	if err := input(t, c, wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, code))); err != want {
		t.Fatal(err)
	}
	if ready, err := out.Ready(); ready || err != want || callbacks != 2 || !bytes.Equal(before, out.Bytes()) {
		t.Errorf("ready=%t err=%v completions=%d", ready, err, callbacks)
	}
	if err := out.Discard(); err != nil {
		t.Fatal(err)
	}
	if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameGoAway || callbacks != 3 || !c.Retired() {
		t.Fatalf("frames=%v completions=%d retired=%t", fs, callbacks, c.Retired())
	}
}

func TestPeerGoAwayAbortDuringRefusal(t *testing.T) {
	resets := 0
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 2, Commands: 2, OnComplete: returning(t),
		OnReset: func(s zh2.StreamRef, _ uint32) {
			resets++
			s.Connection().Abort(nil)
		}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, _, err := c.Request(requestFields, true); err != nil {
			t.Fatal(err)
		}
	}
	outputs(t, c)

	if err := input(t, c, wire(zh2.FramePing, 0, 0, []byte("12345678"))); err != nil {
		t.Fatal(err)
	}
	held, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(held.Bytes())
	frame := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, zh2.ErrCodeHTTP11Required))
	n, err := c.Input(frame, 1)
	if n != len(frame) || err != zh2.ErrClosed || !c.Closed() || c.Err() != nil || resets != 1 {
		t.Fatalf("input=%d/%v closed=%t cause=%v resets=%d", n, err, c.Closed(), c.Err(), resets)
	}
	if borrowed, err := c.NextOutput(); err != nil || borrowed != held || !bytes.Equal(before, borrowed.Bytes()) {
		t.Fatal("abort changed the outstanding output")
	}
	if err := held.Discard(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.NextOutput(); err != zh2.ErrClosed || !c.Retired() {
		t.Fatalf("after settlement: next=%v retired=%t", err, c.Retired())
	}
}

func TestPeerGoAwayReasonSurvivesReuse(t *testing.T) {
	var closeErr error
	c := core(t, zh2.ClientRole, zh2.Options{OnClose: func(_ *zh2.Conn, err error) { closeErr = err }})
	codes := []uint32{zh2.ErrCodeHTTP11Required, zh2.ErrCodeProtocolError, zh2.ErrCodeInternalError, 0x12345678}
	retained := make([]error, 0, len(codes))
	for _, code := range codes {
		if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		closeErr = nil
		inErr := input(t, c, wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, code)))
		outputs(t, c)
		c.NotifyClosed()
		if inErr != zh2.GoAwayError(code) || c.Err() != inErr || closeErr != inErr {
			t.Fatalf("peer code %#x: input=%v conn=%v close=%v", code, inErr, c.Err(), closeErr)
		}
		if errors.Is(inErr, zh2.ErrProtocolError) != (code == zh2.ErrCodeProtocolError) {
			t.Fatalf("protocol error classification for %#x", code)
		}
		retained = append(retained, inErr)
		if err := c.Reuse(zh2.ClientRole); err != nil {
			t.Fatal(err)
		}
		if err := c.Start(); err != nil || c.Err() != nil {
			t.Fatalf("fresh connection: start=%v cause=%v", err, c.Err())
		}
	}
	for i, err := range retained {
		if err != zh2.GoAwayError(codes[i]) {
			t.Fatalf("saved cause changed across reuse: %v", err)
		}
	}
	if msg := retained[len(retained)-1].Error(); !strings.Contains(msg, "0x12345678") {
		t.Fatalf("missing extension code in diagnostic %q", msg)
	}
}

func TestPeerGoAwayRejectsIncreaseWithinSameClientIDs(t *testing.T) {
	c, last := clientAfterBurst(t, 1, 1, 1)
	peerGoAway(t, c, last.ID())
	// Both cutoffs cover only stream 1. The wire limit still increased.
	frame := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(2, zh2.ErrCodeNoError))
	if err := input(t, c, frame); err != zh2.ErrProtocolError {
		t.Fatalf("increasing last stream ID: %v", err)
	}
}

func TestPeerGoAwayTightensCutoff(t *testing.T) {
	var refused []uint32
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 3, OnComplete: returning(t),
		OnReset: func(s zh2.StreamRef, code uint32) {
			if code == zh2.ErrCodeRefusedStream {
				refused = append(refused, s.ID())
			}
		}})
	peerLimit(t, c, 3)
	open := func() zh2.StreamRef {
		t.Helper()
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		return s
	}
	first, survivor, third := open(), open(), open()
	if err := input(t, c, wire(zh2.FrameRSTStream, 0, first.ID(), zh2.EncodeRSTStream(zh2.ErrCodeCancel))); err != nil {
		t.Fatal(err)
	}
	fourth := open() // Slot order is now 7, 3, 5.
	peerGoAway(t, c, 0x7fffffff)
	peerGoAway(t, c, survivor.ID())
	if !slices.Equal(refused, []uint32{fourth.ID(), third.ID()}) || !survivor.Valid() {
		t.Fatalf("refused %v, survivor valid=%t", refused, survivor.Valid())
	}
	outputs(t, c)

	// The request has released its capacity, but its reset is still borrowed.
	if err := survivor.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	held, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(held.Bytes())
	peerGoAway(t, c, 3)
	if ready, err := held.Ready(); !ready || err != nil {
		t.Fatalf("unchanged cutoff withdrew reset: %t, %v", ready, err)
	}
	peerGoAway(t, c, 2) // Only stream 3 crosses the cutoff.
	peerGoAway(t, c, 1) // No odd ID crosses.
	peerGoAway(t, c, 0) // Stream 1 already retired.
	if ready, err := held.Ready(); ready || err != zh2.ErrStreamReset || !bytes.Equal(before, held.Bytes()) {
		t.Fatalf("withdrawn reset: ready=%t, err=%v, bytes=%x", ready, err, held.Bytes())
	}
	if err := held.Discard(); err != nil || !c.Drained() || survivor.Valid() || len(refused) != 2 {
		t.Fatalf("discard=%v, drained=%t, valid=%t, refused=%v", err, c.Drained(), survivor.Valid(), refused)
	}
}

func TestPeerGoAwayRefusesInSlotOrder(t *testing.T) {
	// The last slot sits alone in a partial group. Reuse the first slot
	// so its callback can cancel the last stream before refusal reaches it.
	const count = 1025
	var last, newest zh2.StreamRef
	var abort bool
	var refused []uint32
	c := core(t, zh2.ClientRole, zh2.Options{Streams: count, Commands: 1, OnComplete: returning(t),
		OnReset: func(s zh2.StreamRef, code uint32) {
			if code != zh2.ErrCodeRefusedStream {
				return
			}
			refused = append(refused, s.ID())
			if abort {
				s.Connection().Abort(nil)
			} else if s.ID() == newest.ID() {
				if err := last.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
		}})
	peerLimit(t, c, count)
	open := func() zh2.StreamRef {
		t.Helper()
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		return s
	}
	first := open()
	for range count - 5 {
		open()
	}
	survivor, retired, older := open(), open(), open()
	last = open()
	if err := input(t, c, wire(zh2.FrameRSTStream, 0, first.ID(), zh2.EncodeRSTStream(zh2.ErrCodeCancel))); err != nil {
		t.Fatal(err)
	}
	newest = open()
	if err := input(t, c, wire(zh2.FrameRSTStream, 0, retired.ID(), zh2.EncodeRSTStream(zh2.ErrCodeCancel))); err != nil {
		t.Fatal(err)
	}
	peerGoAway(t, c, survivor.ID())
	if !slices.Equal(refused, []uint32{newest.ID(), older.ID()}) || !survivor.Valid() || last.Valid() {
		t.Fatalf("refused %v, survivor valid=%t, canceled stream valid=%t", refused, survivor.Valid(), last.Valid())
	}
	if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameGoAway {
		t.Fatalf("refusal left a queued reset: %+v", fs)
	}

	// A callback abort must stop the next pass at its first refusal.
	abort = true
	frame := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(survivor.ID()-4, zh2.ErrCodeNoError))
	if err := input(t, c, frame); err != zh2.ErrClosed || len(refused) != 3 || refused[2] != survivor.ID()-2 {
		t.Fatalf("abort during refusal: err=%v, refused=%v", err, refused)
	}
}

func TestPeerGoAwayRetiresQueuedLocalReset(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 1, OnComplete: returning(t)})
	peerLimit(t, c, 1)
	s, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := s.Reset(zh2.ErrCodeCancel); err != nil || !s.Valid() {
		t.Fatalf("pending local reset: stream valid=%t, err=%v", s.Valid(), err)
	}
	peerGoAway(t, c, 0)
	if s.Valid() {
		t.Fatal("peer refusal left a stream slot pinned by a withdrawn reset")
	}
	if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameGoAway {
		t.Fatalf("output after peer refusal: %+v", fs)
	}
}

func TestPeerGoAwayRefusesUnopenedRequests(t *testing.T) {
	for _, stage := range []string{"queued", "zero-limit", "prepared", "prepared-reset"} {
		t.Run(stage, func(t *testing.T) {
			var opens, trailers, resets int
			trailer := zh2.Header{Name: "x-receipt", Value: "sibling-finished"}
			server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, hs []zh2.Header, end bool) {
					if s.ID() != 1 {
						t.Fatalf("peer saw a new stream %d after GOAWAY", s.ID())
					}
					if !end {
						opens++
						return
					}
					if len(hs) != 1 || hs[0] != trailer {
						t.Fatalf("peer decoded trailers %v", hs)
					}
					trailers++
					if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
						t.Fatal(err)
					}
				}, OnReset: func(s zh2.StreamRef, code uint32) {
					t.Fatalf("unexpected wire reset on stream %d with code %d", s.ID(), code)
				}})
			client := core(t, zh2.ClientRole, zh2.Options{OnReset: func(s zh2.StreamRef, code uint32) {
				if code != zh2.ErrCodeRefusedStream && !(stage == "prepared-reset" && s.ID() == 3 && code == zh2.ErrCodeCancel) {
					t.Fatalf("unexpected reset %d on %d", code, s.ID())
				}
				resets++
			}})
			pump(t, client, server, 16384)
			sibling, first, err := client.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 16384)
			if err := first.Return(); err != nil || opens != 1 {
				t.Fatalf("opening first stream: %v, observations %d", err, opens)
			}
			hs := append(append([]zh2.Header(nil), requestFields...), trailer)
			pending, opening, err := client.Request(hs, false)
			if err != nil {
				t.Fatal(err)
			}
			body, err := pending.SendData([]byte("abc"), true)
			if err != nil {
				t.Fatal(err)
			}
			_, queued, err := client.Request(requestFields, true)
			if err != nil {
				t.Fatal(err)
			}
			if stage == "zero-limit" {
				peerLimit(t, client, 0)
				ack := outputs(t, client)
				if len(ack) != 1 || ack[0].Type != zh2.FrameSettings || !ack[0].HasFlag(zh2.FlagACK) {
					t.Fatalf("settings acknowledgment: %v", ack)
				}
				if err := client.Drain(time.Time{}); err != nil {
					t.Fatal(err)
				}
			}
			var held zh2.Output
			var original []byte
			if strings.HasPrefix(stage, "prepared") {
				held, err = client.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				original = bytes.Clone(held.Bytes())
				if stage == "prepared-reset" {
					if err = pending.Reset(zh2.ErrCodeCancel); err != nil {
						t.Fatal(err)
					}
				}
			}
			peerGoAway(t, client, 0x7fffffff)
			if held != (zh2.Output{}) {
				if ready, err := held.Ready(); ready || err != zh2.ErrStreamReset || !bytes.Equal(original, held.Bytes()) {
					t.Fatalf("prepared opening after GOAWAY: ready=%v err=%v", ready, err)
				}
				if err := held.Accept(); err != zh2.ErrStreamReset {
					t.Fatalf("admission after GOAWAY: %v", err)
				}
				if err := held.Discard(); err != nil || held.Bytes() != nil {
					t.Fatalf("discard: %v", err)
				}
			}
			for _, ticket := range []zh2.Ticket{opening, body, queued} {
				if r, live := ticket.Observe(); !live || !r.Done || !r.Released || r.Err != zh2.ErrStreamReset || r.WireWritten != 0 {
					t.Fatalf("unopened request receipt: %+v, live=%v", r, live)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			}
			peerGoAway(t, client, 1)
			if resets != 2 {
				t.Fatalf("reset callbacks: %d", resets)
			}
			last, err := sibling.SendHeaders([]zh2.Header{trailer}, true)
			if err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 7)
			if err := last.Return(); err != nil || trailers != 1 || !client.Drained() {
				t.Fatalf("existing stream: return=%v trailers=%d drained=%v", err, trailers, client.Drained())
			}
		})
	}
}

func TestPeerGoAwayFinishesAdmittedOpening(t *testing.T) {
	for _, tc := range []struct {
		name string
		last uint32
		want error
	}{{"within-cutoff", 1, nil}, {"above-cutoff", 0, zh2.ErrStreamReset}} {
		t.Run(tc.name, func(t *testing.T) {
			c := core(t, zh2.ClientRole, zh2.Options{HeaderBytes: 65536, HeaderBlockBytes: 131072})
			peerLimit(t, c, 2)
			outputs(t, c)
			hs := append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "x-long", Value: strings.Repeat("v", 20000)})
			_, ticket, err := c.Request(hs, true)
			if err != nil {
				t.Fatal(err)
			}
			o, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			f, _, err := zh2.ParseFrame(o.Bytes())
			if err != nil || f.Type != zh2.FrameHeaders || f.HasFlag(zh2.FlagEndHeaders) {
				t.Fatalf("first HEADERS: %+v, %v", f, err)
			}
			if err := o.Accept(); err != nil {
				t.Fatal(err)
			}
			peerGoAway(t, c, tc.last)
			if ready, err := o.Ready(); !ready || err != nil {
				t.Fatalf("transport-admitted opening withdrawn: %v, %v", ready, err)
			}
			if err := o.Advance(len(o.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			fs := outputs(t, c)
			if len(fs) != 2 || fs[0].Type != zh2.FrameContinuation || !fs[0].HasFlag(zh2.FlagEndHeaders) || fs[1].Type != zh2.FrameGoAway {
				t.Fatalf("field block and GOAWAY: %v", fs)
			}
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != tc.want || r.WireWritten <= zh2.DefaultMaxFrameSize {
				t.Fatalf("admitted opening result: %+v, %v", r, ok)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPeerGoAwayPreservesTableSizeChanges(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	peerLimit(t, c, 2)
	outputs(t, c)
	sibling, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if _, _, err := c.Request(requestFields, true); err != nil {
		t.Fatal(err)
	}
	held, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	setSize := func(n uint32) {
		var p [6]byte
		binary.BigEndian.PutUint16(p[:], zh2.SettingsHeaderTableSize)
		binary.BigEndian.PutUint32(p[2:], n)
		if err := input(t, c, wire(zh2.FrameSettings, 0, 0, p[:])); err != nil {
			t.Fatal(err)
		}
	}
	setSize(64)
	peerGoAway(t, c, 0x7fffffff)
	setSize(128)
	if err := held.Discard(); err != nil {
		t.Fatal(err)
	}
	if _, err := sibling.SendHeaders([]zh2.Header{{Name: "x-end", Value: "ok"}}, true); err != nil {
		t.Fatal(err)
	}
	fs := outputs(t, c)
	if len(fs) != 4 || fs[0].Type != zh2.FrameSettings || fs[1].Type != zh2.FrameSettings ||
		fs[2].Type != zh2.FrameGoAway || fs[3].Type != zh2.FrameHeaders || fs[3].StreamID != sibling.ID() ||
		!bytes.HasPrefix(fs[3].Payload, []byte{0x20, 0x3f, 0x61}) {
		t.Fatalf("expected two acknowledgments, GOAWAY and a field block announcing sizes 0 and 128: %+v", fs)
	}
}

func TestPeerGoAwayProvisionedAllocations(t *testing.T) {
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{OnComplete: func(ticket zh2.Ticket) { _ = ticket.Return() }})
	if err != nil {
		t.Fatal(err)
	}
	settings := wire(zh2.FrameSettings, 0, 0, nil)
	goaway := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0x7fffffff, zh2.ErrCodeNoError))
	terminal := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, zh2.ErrCodeInternalError))
	checkProvisionedAllocations(t, func() error {
		if err := c.Start(); err != nil {
			return err
		}
		if _, err := c.Input(settings, 1); iox.IsFailure(err) {
			return err
		}
		// The client preface, SETTINGS and ACK precede request output.
		for range 3 {
			o, err := c.NextOutput()
			if err != nil {
				return err
			}
			if err := o.Advance(len(o.Bytes()), nil); err != nil {
				return err
			}
		}
		if _, _, err := c.Request(requestFields, true); err != nil {
			return err
		}
		held, err := c.NextOutput()
		if err != nil {
			return err
		}
		if _, err := c.Input(goaway, 1); iox.IsFailure(err) {
			return err
		}
		if err := held.Discard(); err != nil {
			return err
		}
		graceful, err := c.NextOutput()
		if err != nil {
			return err
		}
		if _, err := c.Input(terminal, 1); err != zh2.GoAwayError(zh2.ErrCodeInternalError) {
			return zh2.ErrInvalidTransition
		}
		if err := graceful.Advance(len(graceful.Bytes()), nil); err != nil {
			return err
		}
		final, err := c.NextOutput()
		if err != nil {
			return err
		}
		if err := final.Advance(len(final.Bytes()), nil); err != nil {
			return err
		}
		return c.Reuse(zh2.ClientRole)
	})
}
