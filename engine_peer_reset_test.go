// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"strings"
	"testing"

	"code.hybscloud.com/zh2"
)

func TestPeerResetFieldBlockAdmission(t *testing.T) {
	testResetFieldBlockAdmission(t, false)
}

func TestLocalResetFieldBlockAdmission(t *testing.T) {
	testResetFieldBlockAdmission(t, true)
}

func testResetFieldBlockAdmission(t *testing.T, local bool) {
	t.Helper()
	marker := zh2.Header{Name: "x-receipt", Value: "shared"}
	status := zh2.Header{Name: ":status", Value: "200"}
	for _, section := range []string{"response", "trailers"} {
		for _, cut := range []string{"private", "partial", "continuation"} {
			t.Run(section+"/"+cut, func(t *testing.T) {
				opts := zh2.Options{Streams: 1, Commands: 2, Loans: 1, HeaderBytes: 65536, HeaderBlockBytes: 131072}
				var responder zh2.StreamRef
				var completions, resets, siblings int
				opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, _ bool) { responder = s }
				opts.OnReset = func(zh2.StreamRef, uint32) { resets++ }
				opts.OnComplete = func(zh2.Ticket) { completions++ }
				server := core(t, zh2.ServerRole, opts)
				opts.OnReset = nil
				opts.OnComplete = returning(t)
				opts.OnHeaders = func(s zh2.StreamRef, fields []zh2.Header, end bool) {
					if s.ID() == 3 && end && len(fields) == 2 && fields[1] == marker {
						siblings++
					}
				}
				client := core(t, zh2.ClientRole, opts)
				origin, _, err := client.Request(requestFields, true)
				if err != nil {
					t.Fatal(err)
				}
				pump(t, client, server, 65536)
				fields := []zh2.Header{status, {Name: "x-long", Value: strings.Repeat("v", 40000)}, marker}
				if section == "trailers" {
					first, err := responder.SendHeaders(fields[:1], false)
					if err != nil {
						t.Fatal(err)
					}
					pump(t, client, server, 65536)
					if err := first.Return(); err != nil {
						t.Fatal(err)
					}
					fields = fields[1:]
				}
				before := completions
				ticket, err := responder.SendHeaders(fields, true)
				if err != nil {
					t.Fatal(err)
				}
				first, err := server.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				head, _, err := zh2.ParseFrame(first.Bytes())
				if err != nil || head.Type != zh2.FrameHeaders || head.HasFlag(zh2.FlagEndHeaders) {
					t.Fatal("expected fragmented field block")
				}
				wireBytes := 0
				switch cut {
				case "partial":
					wireBytes = 5
				case "continuation":
					wireBytes = len(first.Bytes())
				}
				if wireBytes > 0 {
					transfer(t, server, client, wireBytes)
				}
				held, err := server.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				original := bytes.Clone(held.Bytes())
				resetter := origin
				if local {
					resetter = responder
				}
				if err := resetter.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
				if !local {
					transfer(t, client, server, 65536)
				}
				ready, reason := held.Ready()
				if !bytes.Equal(original, held.Bytes()) || resets != 1 || completions != before {
					t.Fatalf("after reset: borrow changed=%t resets=%d completions=%d", !bytes.Equal(original, held.Bytes()), resets, completions-before)
				}
				if cut == "private" {
					if ready || reason != zh2.ErrStreamReset || held.Accept() != zh2.ErrStreamReset {
						t.Fatalf("private block ready=%t, err=%v", ready, reason)
					}
					if err := held.Discard(); err != nil {
						t.Fatal(err)
					}
				} else {
					if !ready || reason != nil {
						t.Fatalf("started block ready=%t, err=%v", ready, reason)
					}
					for completions == before {
						part, err := server.NextOutput()
						if err != nil {
							t.Fatal(err)
						}
						wireBytes += len(part.Bytes())
						transfer(t, server, client, 65536)
					}
				}
				if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zh2.ErrStreamReset || r.WireWritten != wireBytes || completions != before+1 {
					t.Fatalf("receipt=%+v, confirmed=%d, completions=%d", r, wireBytes, completions-before)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				if local && cut == "private" {
					out, err := server.NextOutput()
					if err != nil {
						t.Fatal(err)
					}
					frame, _, err := zh2.ParseFrame(out.Bytes())
					code, resetErr := zh2.ParseRSTStream(frame)
					if err != nil || frame.Type != zh2.FrameRSTStream || frame.StreamID != head.StreamID || resetErr != nil || code != zh2.ErrCodeCancel {
						t.Fatalf("expected CANCEL after settling field block: %+v", frame)
					}
					transfer(t, server, client, 65536)
				} else if frames := outputs(t, server); len(frames) != 0 {
					t.Fatalf("unexpected output after field block: %v", frames)
				}
				if _, _, err := client.Request(requestFields, true); err != nil {
					t.Fatal(err)
				}
				pump(t, client, server, 65536)
				next, err := responder.SendHeaders([]zh2.Header{status, marker}, true)
				if err != nil {
					t.Fatal(err)
				}
				pump(t, client, server, 65536)
				if err := next.Return(); err != nil || siblings != 1 {
					t.Fatalf("sibling delivery=%d, return=%v", siblings, err)
				}
			})
		}
	}
}

func TestClosedStreamBeforeWriteReceipt(t *testing.T) {
	c, out := finalResponse(t)
	if err := out.Accept(); err != nil {
		t.Fatal(err)
	}
	// Both END_STREAMs have taken effect. Late frames still affect
	// connection credit and the compression context used by stream 3.
	enc := zh2.NewHpackEncoder(4096)
	tag := zh2.Header{Name: "x-late", Value: "retained"}
	for _, p := range [][]byte{
		wire(zh2.FrameData, 0, 1, []byte("late")),
		wire(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, enc.Encode(nil, []zh2.Header{tag})),
		wire(zh2.FrameWindowUpdate, 0, 1, make([]byte, 4)),
	} {
		if err := input(t, c, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	fs := outputs(t, c)
	if len(fs) != 1 || fs[0].Type != zh2.FrameWindowUpdate || fs[0].StreamID != 0 {
		t.Fatalf("expected only connection credit: %+v", fs)
	}
	if n, err := zh2.ParseWindowUpdate(fs[0]); err != nil || n != 4 {
		t.Fatalf("credit=%d err=%v", n, err)
	}
	fields := append([]zh2.Header(nil), requestFields...)
	block := enc.Encode(nil, append(fields, tag))
	if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 3, block)); err != nil {
		t.Fatal(err)
	}
	if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameHeaders || fs[0].StreamID != 3 {
		t.Fatalf("sibling response: %+v", fs)
	}
}

func TestPeerEndCrossesPreparedReset(t *testing.T) {
	for _, reason := range []string{"local", "admitted", "protocol", "local-then-protocol"} {
		t.Run(reason, func(t *testing.T) {
			resets, wakes := 0, 0
			c := core(t, zh2.ClientRole, zh2.Options{
				OnComplete: returning(t),
				OnReset:    func(zh2.StreamRef, uint32) { resets++ },
				Wake:       func() { wakes++ },
			})
			peerLimit(t, c, 1)
			s, _, err := c.Request(requestFields, true)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			feed := func(p []byte) {
				t.Helper()
				if err := input(t, c, p); err != nil {
					t.Fatal(err)
				}
			}
			// Use the same code for a voluntary reset and a required reply.
			badPriority := wire(zh2.FramePriority, 0, 1, []byte{0})
			if reason == "protocol" {
				feed(badPriority)
			} else if err := s.Reset(zh2.ErrCodeFrameSizeError); err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			before := bytes.Clone(out.Bytes())
			if reason == "admitted" {
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
			} else if reason == "local-then-protocol" {
				feed(badPriority)
			}
			feed(wire(zh2.FrameHeaders, zh2.FlagEndStream, 1, nil))
			if ok, err := out.Ready(); err != nil || !ok {
				t.Fatalf("unfinished field block: %v, %v", ok, err)
			}
			wakes = 0
			feed(wire(zh2.FrameContinuation, zh2.FlagEndHeaders, 1, []byte{0x88}))
			if !bytes.Equal(before, out.Bytes()) || resets != 1 || !s.Valid() {
				t.Fatalf("borrow or reset changed: resets=%d, valid=%t", resets, s.Valid())
			}
			ready, err := out.Ready()
			if reason == "local" {
				if ready || err != zh2.ErrStreamReset || out.Accept() != zh2.ErrStreamReset || wakes == 0 {
					t.Fatalf("withdrawal: ready=%t err=%v wakes=%d", ready, err, wakes)
				}
				if _, _, err := c.Request(requestFields, true); err != nil {
					t.Fatal("sibling while reset bytes are held", err)
				}
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			} else {
				if !ready || err != nil {
					t.Fatalf("required reset: ready=%t err=%v", ready, err)
				}
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
				if err := out.Advance(len(before), nil); err != nil {
					t.Fatal(err)
				}
			}
			if s.Valid() {
				t.Fatal("released reset retained stream")
			}
		})
	}
}

func TestOutputEndBetweenHeaderFrames(t *testing.T) {
	for _, name := range []string{"between frames", "borrowed continuation"} {
		t.Run(name, func(t *testing.T) {
			var stream zh2.StreamRef
			var completions int
			server := core(t, zh2.ServerRole, zh2.Options{
				HeaderBytes: 65536,
				OnHeaders:   func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnComplete:  func(zh2.Ticket) { completions++ },
			})
			client := core(t, zh2.ClientRole, zh2.Options{HeaderBytes: 65536, OnComplete: returning(t)})
			if _, _, err := client.Request(requestFields, true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 65536)
			ticket, err := stream.SendHeaders([]zh2.Header{
				{Name: ":status", Value: "200"},
				{Name: "x-note", Value: strings.Repeat("v", 32768)},
			}, false)
			if err != nil {
				t.Fatal(err)
			}
			first, err := server.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			frame, _, err := zh2.ParseFrame(first.Bytes())
			if err != nil || frame.Type != zh2.FrameHeaders || frame.HasFlag(zh2.FlagEndHeaders) {
				t.Fatalf("expected the first frame of a split field block: type=%d flags=%d err=%v", frame.Type, frame.Flags, err)
			}
			wire := len(first.Bytes())
			transfer(t, server, client, wire)
			if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			if r, ok := ticket.Observe(); !ok || r.Done || r.Err != zh2.ErrStreamReset || r.WireWritten != wire {
				t.Fatalf("after reset: ticket=%+v, valid=%t", r, ok)
			}
			var next zh2.Output
			if name == "borrowed continuation" {
				next, err = server.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				frame, _, err := zh2.ParseFrame(next.Bytes())
				if err != nil || frame.Type != zh2.FrameContinuation {
					t.Fatalf("expected CONTINUATION: type=%d err=%v", frame.Type, err)
				}
			}
			server.OutputEnd()
			if next != (zh2.Output{}) {
				if r, ok := ticket.Observe(); !ok || r.Done {
					t.Fatalf("ticket before discard = %+v, valid=%t", r, ok)
				}
				if err := next.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			want := zh2.Result{Done: true, Released: true, WireWritten: wire, Err: zh2.ErrStreamReset}
			if r, ok := ticket.Observe(); !ok || r != want || completions != 1 || server.Err() != zh2.ErrClosed {
				t.Errorf("ticket=%+v want=%+v completions=%d parent=%v", r, want, completions, server.Err())
			}
			if err := ticket.Return(); err != nil || !server.Retired() {
				t.Fatalf("Return=%v retired=%t", err, server.Retired())
			}
		})
	}
}

func TestPeerResetWithdrawsStreamControl(t *testing.T) {
	for _, kind := range []string{"stream-credit", "local-reset"} {
		t.Run(kind, func(t *testing.T) {
			var stream zh2.StreamRef
			var resets int
			c := rawServer(t, zh2.Options{Streams: 1,
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnReset:   func(zh2.StreamRef, uint32) { resets++ },
			})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			want := uint8(zh2.FrameRSTStream)
			if kind == "local-reset" {
				if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			} else {
				want = zh2.FrameWindowUpdate
				if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
					t.Fatal(err)
				}
				o, err := c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				f, _, err := zh2.ParseFrame(o.Bytes())
				if err != nil || f.Type != zh2.FrameWindowUpdate || f.StreamID != 0 {
					t.Fatalf("connection credit: %+v, %v", f, err)
				}
				if err := o.Advance(len(o.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			held, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			f, _, err := zh2.ParseFrame(held.Bytes())
			if err != nil || f.Type != want || f.StreamID != 1 {
				t.Fatalf("prepared stream control: %+v, %v", f, err)
			}
			for range 2 {
				if err := input(t, c, wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8})); err != nil {
					t.Fatal(err)
				}
			}
			if ready, err := held.Ready(); ready || err != zh2.ErrStreamReset || held.Accept() != zh2.ErrStreamReset {
				t.Fatalf("stream control ready=%t err=%v", ready, err)
			}
			if err := held.Discard(); err != nil || stream.Valid() || resets != 1 || len(outputs(t, c)) != 0 {
				t.Fatalf("discard=%v, live=%t, resets=%d", err, stream.Valid(), resets)
			}
			if err := input(t, c, fieldsWire(3, zh2.FlagEndHeaders, requestFields)); err != nil || stream.ID() != 3 {
				t.Fatalf("stream slot reuse: %d, %v", stream.ID(), err)
			}
		})
	}
}

func TestPeerResetWhileRefusalIsQueued(t *testing.T) {
	for _, cut := range []string{"queued", "borrowed", "admitted"} {
		t.Run(cut, func(t *testing.T) {
			c := rawServer(t, zh2.Options{Streams: 1})
			for _, id := range []uint32{1, 3} {
				if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, requestFields)); err != nil {
					t.Fatal(err)
				}
			}
			var held zh2.Output
			if cut != "queued" {
				var err error
				held, err = c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				if cut == "admitted" {
					if err := held.Accept(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := input(t, c, wire(zh2.FramePing, 0, 0, []byte("abcdefgh"))); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, fieldsWire(5, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, wire(zh2.FrameRSTStream, 0, 3, []byte{0, 0, 0, 8})); err != nil {
				t.Fatal(err)
			}
			if cut == "borrowed" {
				if ready, err := held.Ready(); ready || err != zh2.ErrStreamReset {
					t.Fatalf("borrowed refusal ready=%t err=%v", ready, err)
				}
				if err := held.Discard(); err != nil {
					t.Fatal(err)
				}
			} else if cut == "admitted" {
				if err := held.Advance(len(held.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			fs := outputs(t, c)
			if len(fs) != 2 || fs[0].Type != zh2.FramePing || !fs[0].HasFlag(zh2.FlagACK) || fs[1].Type != zh2.FrameRSTStream || fs[1].StreamID != 5 {
				t.Fatalf("surviving controls: %+v", fs)
			}
		})
	}
}

func TestPriorityOnIdleStream(t *testing.T) {
	c := rawServer(t, zh2.Options{
		OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { t.Fatal("opened a stream after a connection error") },
	})
	if err := input(t, c, wire(zh2.FramePriority, 0, 1, make([]byte, 5))); err != nil {
		t.Fatal(err)
	}
	if fs := outputs(t, c); len(fs) != 0 {
		t.Fatalf("output for valid PRIORITY: %+v", fs)
	}
	p := wire(zh2.FramePriority, 0, 1, nil)
	batch := append(p, fieldsWire(1, zh2.FlagEndHeaders, requestFields)...)
	if n, err := c.Input(batch, 2); n != len(p) || err != zh2.ErrInvalidPriorityLen || !c.Draining() {
		t.Fatalf("consumed=%d err=%v draining=%t", n, err, c.Draining())
	}
	checkPriorityGoAway(t, c, 0)
}

func finalResponse(t *testing.T) (*zh2.Conn, zh2.Output) {
	t.Helper()
	opts := zh2.Options{OnComplete: returning(t)}
	opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
			t.Fatal(err)
		}
	}
	c := rawServer(t, opts)
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	return c, out
}

func TestPriorityAcrossResponseEnd(t *testing.T) {
	for _, phase := range []string{"private", "accepted", "released"} {
		t.Run(phase, func(t *testing.T) {
			c, out := finalResponse(t)
			if phase != "private" {
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
			}
			if phase == "released" {
				if err := out.Advance(len(out.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			err := input(t, c, wire(zh2.FramePriority, 0, 1, nil))
			if phase == "private" {
				fs := outputs(t, c)
				if err != nil || len(fs) != 1 || fs[0].Type != zh2.FrameRSTStream || fs[0].StreamID != 1 {
					t.Fatalf("expected stream reset, err=%v frames=%+v", err, fs)
				}
				if code, err := zh2.ParseRSTStream(fs[0]); err != nil || code != zh2.ErrCodeFrameSizeError {
					t.Fatalf("reset code=%d err=%v", code, err)
				}
				return
			}
			if err != zh2.ErrInvalidPriorityLen {
				t.Fatalf("PRIORITY after response end: %v", err)
			}
			if phase == "accepted" {
				if err := out.Advance(len(out.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			checkPriorityGoAway(t, c, 1)
		})
	}
}

func checkPriorityGoAway(t *testing.T, c *zh2.Conn, wantLast uint32) {
	t.Helper()
	fs := outputs(t, c)
	if len(fs) != 1 || fs[0].Type != zh2.FrameGoAway {
		t.Fatalf("expected only GOAWAY: %+v", fs)
	}
	if last, code, _, err := zh2.ParseGoAway(fs[0]); err != nil || last != wantLast || code != zh2.ErrCodeFrameSizeError {
		t.Fatalf("GOAWAY last=%d code=%d err=%v", last, code, err)
	}
}
