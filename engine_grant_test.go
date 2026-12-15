// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func sendGrant(t testing.TB, c *zh2.Conn, id, amount uint32, pending int) {
	t.Helper()
	o, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(o.Bytes())
	if err != nil || f.Type != zh2.FrameWindowUpdate || f.StreamID != id {
		t.Fatalf("want WINDOW_UPDATE(%d,%d), got %+v, %v", id, amount, f, err)
	}
	if n, err := zh2.ParseWindowUpdate(f); err != nil || n != amount {
		t.Fatalf("grant %d = %d, %v", id, n, err)
	}
	if ok, err := o.Ready(); !ok || err != nil {
		t.Fatalf("grant ready=%t err=%v", ok, err)
	}
	if err := o.AcceptAfterInput(pending); err != nil {
		t.Fatal(err)
	}
	if err := o.Advance(1, nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	if err := o.AcceptAfterInput(pending); err != nil {
		t.Fatal(err)
	}
	if err := o.Advance(len(o.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
}

// Both admissions see the same earlier bytes. The next opening waits for
// that prefix. A new grant needs a free place, which requires a whole frame.
func TestOpeningAndGrantAcrossPartialInput(t *testing.T) {
	extension := wire(0xee, 0, 0, []byte("abcdefgh"))
	for cut := 1; cut < len(extension); cut++ {
		var held []zh2.DataLoan
		wakes := 0
		c := core(t, zh2.ClientRole, zh2.Options{
			Streams: 3, Commands: 1, Loans: 3, OnComplete: returning(t),
			Wake: func() { wakes++ },
			OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
				loan, err := d.Retain()
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, loan)
			},
		})
		feed := func(p []byte) {
			t.Helper()
			if err := input(t, c, p); err != nil {
				t.Fatal(err)
			}
		}
		request := func() uint32 {
			t.Helper()
			s, _, err := c.Request(requestFields, true)
			if err != nil {
				t.Fatal(err)
			}
			return s.ID()
		}
		feed(wire(zh2.FrameSettings, 0, 0, nil))
		outputs(t, c)
		first := request()
		outputs(t, c)
		feed(wire(zh2.FrameHeaders, zh2.FlagEndHeaders, first, []byte{0x88}))
		for range 3 {
			feed(wire(zh2.FrameData, 0, first, []byte("x")))
		}
		request()
		out, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		if err := acceptOpening(out, cut); err != nil {
			t.Fatal(err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
		if len(held) != 3 {
			t.Fatalf("cut %d: got %d loans, want 3", cut, len(held))
		}
		// Two returns occupy all four places. The third waits for service.
		for i, loan := range held {
			if err := loan.Return(); err != nil {
				t.Fatal(err)
			}
			if i < 2 {
				sendGrant(t, c, 0, 1, cut)
				sendGrant(t, c, first, 1, cut)
			}
		}
		next := request()
		for i := range len(extension) - 1 {
			wakes = 0
			if n, err := c.Input(extension[i:i+1], 1); n != 1 || err != iox.ErrWouldBlock {
				t.Fatalf("cut %d byte %d: n=%d err=%v", cut, i+1, n, err)
			}
			ready := wakes != 0
			frames := outputs(t, c)
			if i+1 == cut {
				if !ready || len(frames) != 1 || frames[0].Type != zh2.FrameHeaders || frames[0].StreamID != next {
					t.Fatalf("cut %d: wake=%t opening=%v", cut, ready, frames)
				}
			} else if len(frames) != 0 {
				t.Fatalf("cut %d byte %d: unexpected output %v", cut, i+1, frames)
			}
		}
		wakes = 0
		feed(extension[len(extension)-1:])
		if wakes == 0 {
			t.Fatalf("cut %d: missing wake for the deferred return", cut)
		}
		sendGrant(t, c, 0, 1, 0)
		sendGrant(t, c, first, 1, 0)
	}
}

func TestDataBeforeReceiveGrant(t *testing.T) {
	data := wire(zh2.FrameData, 0, 1, []byte("x"))
	for _, tc := range []struct {
		name          string
		window, spent int
	}{
		{"stream", 1, 1},
		{"connection", 131072, 65535},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for split := -1; split < len(data); split++ {
				var delivered int
				var reset uint32
				c := rawServer(t, zh2.Options{InitialWindow: tc.window, Streams: 1, Commands: 1, Loans: 1,
					OnData:  func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { delivered += len(d.Bytes()) },
					OnReset: func(_ zh2.StreamRef, code uint32) { reset = code },
				})
				if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
					t.Fatal(err)
				}
				for left := tc.spent; left > 0; left -= 16384 {
					if err := input(t, c, wire(zh2.FrameData, 0, 1, make([]byte, min(left, 16384)))); err != nil {
						t.Fatal(err)
					}
				}
				// -1 arrives later, 0 is fully queued, positive splits have
				// already reached the parser before the host accepts the grant.
				pending := 0
				if split == 0 {
					pending = len(data)
				} else if split > 0 {
					if n, err := c.Input(data[:split], 1); n != split || err != iox.ErrWouldBlock {
						t.Fatalf("split %d: %d, %v", split, n, err)
					}
				}
				sendGrant(t, c, 0, uint32(tc.spent), pending)
				if tc.spent == 1 {
					sendGrant(t, c, 1, 1, pending)
				}
				err := input(t, c, data[max(0, split):])
				switch {
				case split < 0:
					if err != nil || reset != 0 || delivered != tc.spent+1 {
						t.Fatalf("later DATA: delivered=%d reset=%d err=%v", delivered, reset, err)
					}
				case tc.spent == 1:
					if err != nil || reset != zh2.ErrCodeFlowControlError || delivered != 1 || c.Err() != nil {
						t.Fatalf("split %d: delivered=%d reset=%d err=%v", split, delivered, reset, err)
					}
				default:
					if err != zh2.ErrFlowControlExhaust || reset != 0 || delivered != tc.spent {
						t.Fatalf("split %d: delivered=%d reset=%d err=%v", split, delivered, reset, err)
					}
				}
			}
		})
	}
}

func TestReceiveGrantService(t *testing.T) {
	var stream zh2.StreamRef
	var delivered, wakes int
	c := rawServer(t, zh2.Options{Streams: 1, InitialWindow: 2, Wake: func() { wakes++ }, OnComplete: returning(t),
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
		OnData:    func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { delivered += len(d.Bytes()) },
		OnReset:   func(_ zh2.StreamRef, code uint32) { t.Fatalf("unexpected reset %d", code) },
	})
	feed := func(p []byte) {
		t.Helper()
		if err := input(t, c, p); err != nil {
			t.Fatal(err)
		}
	}
	feed(fieldsWire(1, zh2.FlagEndHeaders, requestFields))
	data := wire(zh2.FrameData, 0, 1, []byte("x"))
	ignored := wire(0xee, 0, 0, nil)
	feed(data)
	// The first cut falls inside the extension. The second is at its end.
	sendGrant(t, c, 0, 1, len(data)+1)
	sendGrant(t, c, 1, 1, len(data)+len(ignored))
	feed(data)
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("full grant queue: %v", err)
	}
	if _, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if frame, _, err := zh2.ParseFrame(out.Bytes()); err != nil || frame.Type != zh2.FrameHeaders {
		t.Fatalf("application output: %+v, %v", frame, err)
	}
	if ok, err := out.Ready(); !ok || err != nil {
		t.Fatalf("application ready=%t err=%v", ok, err)
	}
	if err := out.AcceptAfterInput(len(ignored)); err != nil {
		t.Fatal(err)
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	wakes = 0
	feed(ignored)
	if wakes == 0 {
		t.Fatal("no wake after credit service became possible")
	}
	// Both places wrap. Spend the first stream grant before the second
	// can apply, then spend the second immediately in the same parser call.
	sendGrant(t, c, 0, 1, len(data))
	sendGrant(t, c, 1, 1, len(data))
	feed(append(data, data...))
	if delivered != 4 {
		t.Fatalf("delivered %d bytes", delivered)
	}
	sendGrant(t, c, 0, 2, 0)
	sendGrant(t, c, 1, 2, 0)
}

func TestReceiveGrantAcrossPartialFrame(t *testing.T) {
	data := wire(zh2.FrameData, 0, 1, []byte("x"))
	ignored := wire(0xee, 0, 0, nil)
	for _, extra := range []int{0, 1} {
		var delivered int
		var reset uint32
		c := rawServer(t, zh2.Options{Streams: 1, InitialWindow: 2,
			OnData:  func(zh2.StreamRef, zh2.DataChunk, bool) { delivered++ },
			OnReset: func(_ zh2.StreamRef, code uint32) { reset = code },
		})
		open := fieldsWire(1, zh2.FlagEndHeaders, requestFields)
		if err := input(t, c, append(open, data...)); err != nil {
			t.Fatal(err)
		}
		sendGrant(t, c, 0, 1, len(data))
		if err := input(t, c, data[:4]); err != nil {
			t.Fatal(err)
		}
		// Only the stream grant moves by one byte. Its earlier input
		// includes both the four parsed bytes and the remaining suffix.
		sendGrant(t, c, 1, 1, len(data)-4+len(ignored)+extra)
		if err := input(t, c, data[4:]); err != nil {
			t.Fatal(err)
		}
		// The freed place wraps behind the outstanding stream grant.
		sendGrant(t, c, 0, 1, len(ignored)+len(data))
		if err := input(t, c, append(ignored, data...)); err != nil {
			t.Fatal(err)
		}
		if delivered != 3-extra || extra == 0 && reset != 0 || extra == 1 && reset != zh2.ErrCodeFlowControlError {
			t.Fatalf("extra=%d delivered=%d reset=%d", extra, delivered, reset)
		}
	}
}

func TestReceiveGrantAfterSlotReuse(t *testing.T) {
	var reset uint32
	c := rawServer(t, zh2.Options{Streams: 1, InitialWindow: 1,
		OnReset: func(s zh2.StreamRef, code uint32) {
			if s.ID() == 3 {
				reset = code
			}
		},
	})
	first := fieldsWire(1, zh2.FlagEndHeaders, requestFields)
	if err := input(t, c, append(first, wire(zh2.FrameData, 0, 1, []byte("a"))...)); err != nil {
		t.Fatal(err)
	}
	prior := append(wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8}), fieldsWire(3, zh2.FlagEndHeaders, requestFields)...)
	sendGrant(t, c, 0, 1, len(prior))
	sendGrant(t, c, 1, 1, len(prior))
	if err := input(t, c, prior); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 3, []byte("ab"))); err != nil || reset != zh2.ErrCodeFlowControlError {
		t.Fatalf("replacement spent earlier credit: reset=%d err=%v", reset, err)
	}
}
