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
				if local {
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

func TestPeerResetAfterStreamSlotAppears(t *testing.T) {
	c := rawServer(t, zh2.Options{Streams: 1})
	// A PRIORITY frame can refer to an idle stream. A size error queues a
	// stream reset by ID before HEADERS creates the corresponding stream.
	for _, p := range [][]byte{
		wire(zh2.FramePriority, 0, 1, nil),
		fieldsWire(1, zh2.FlagEndHeaders, requestFields),
		wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8}),
	} {
		if err := input(t, c, p); err != nil {
			t.Fatal(err)
		}
	}
	if fs := outputs(t, c); len(fs) != 0 {
		t.Fatalf("output after peer reset: %+v", fs)
	}
}
