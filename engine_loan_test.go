// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"fmt"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

// One response stays open while the peer limit parks the next n requests.
func parkedResponseClient(t testing.TB, n int, wake func(), onData func(zh2.StreamRef, zh2.DataChunk, bool)) *zh2.Conn {
	t.Helper()
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: n + 1, Commands: n + 1, Loans: 1, CommandBytes: 256,
		HeaderFields: 8, HeaderBytes: 256, HeaderBlockBytes: 256,
		Wake: wake, OnComplete: returning(t), OnData: onData,
	})
	peerLimit(t, c, uint32(n+1))
	outputs(t, c)
	if _, _, err := c.Request(requestFields, true); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, []byte{0x88})); err != nil {
		t.Fatal(err)
	}
	for range n {
		if _, _, err := c.Request(requestFields, true); err != nil {
			t.Fatal(err)
		}
	}
	peerLimit(t, c, 1)
	if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameSettings || !fs[0].HasFlag(zh2.FlagACK) {
		t.Fatalf("expected only the SETTINGS acknowledgment, got %v", fs)
	}
	return c
}

func TestEmptyDataWithParkedRequest(t *testing.T) {
	for _, name := range []string{"wake", "poll"} {
		t.Run(name, func(t *testing.T) {
			var wake func()
			var wakes, delivered int
			if name == "wake" {
				wake = func() { wakes++ }
			}
			c := parkedResponseClient(t, 1, wake, func(s zh2.StreamRef, d zh2.DataChunk, end bool) {
				delivered++
				if s.ID() != 1 || len(d.Bytes()) != 0 || end != (delivered == 3) {
					t.Fatalf("delivery %d on %d: payload=%q end=%t", delivered, s.ID(), d.Bytes(), end)
				}
			})
			receive := func(flags uint8, payload []byte) {
				t.Helper()
				wakes = 0
				frame := wire(zh2.FrameData, flags, 1, payload)
				if n, err := c.Input(frame, 1); n != len(frame) || err != nil {
					t.Fatalf("consumed %d of %d bytes, err=%v", n, len(frame), err)
				}
				if wake != nil && wakes != 1 {
					t.Fatalf("owner wakes = %d, want 1", wakes)
				}
			}
			blocked := func() {
				t.Helper()
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					t.Fatalf("expected blocked output, got %v", err)
				}
			}
			receive(0, nil)
			blocked()
			// Even with zero padding, the pad length costs one byte.
			receive(zh2.FlagPadded, []byte{0})
			admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
			admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 1, 1)
			blocked()
			receive(zh2.FlagEndStream, nil)
			admitScheduledFrame(t, c, zh2.FrameHeaders, 3, 0)
			blocked()
			if delivered != 3 {
				t.Fatalf("got %d DATA callbacks, want 3", delivered)
			}
		})
	}
}

func TestEmptyDataCallbackReset(t *testing.T) {
	c := parkedResponseClient(t, 1, nil, func(s zh2.StreamRef, _ zh2.DataChunk, _ bool) {
		if err := s.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
	})
	if err := input(t, c, wire(zh2.FrameData, 0, 1, nil)); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameRSTStream, 1, 0)
	admitScheduledFrame(t, c, zh2.FrameHeaders, 3, 0)
}

func parkedLoanClient(t testing.TB, n int, wake func(), loan *zh2.DataLoan) *zh2.Conn {
	t.Helper()
	return parkedResponseClient(t, n, wake, func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		var err error
		*loan, err = d.Retain()
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestEmptyLoanWithParkedRequest(t *testing.T) {
	var loan zh2.DataLoan
	wakes := 0
	c := parkedLoanClient(t, 1, func() { wakes++ }, &loan)
	receive := func(flags uint8, payload []byte) {
		t.Helper()
		if err := input(t, c, wire(zh2.FrameData, flags, 1, payload)); err != nil {
			t.Fatal(err)
		}
		if len(loan.Bytes()) != 0 {
			t.Fatal("expected an empty application payload")
		}
	}
	release := func() {
		t.Helper()
		wakes = 0
		if err := loan.Return(); err != nil || wakes != 1 {
			t.Fatalf("return err=%v wakes=%d", err, wakes)
		}
	}
	blocked := func() {
		t.Helper()
		if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
			t.Fatalf("expected blocked output, got %v", err)
		}
	}
	receive(0, nil)
	release()
	blocked()

	// The pad length and one padding byte count against both windows.
	receive(zh2.FlagPadded, []byte{1, 0})
	blocked()
	release()
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 2)
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 1, 2)
	blocked()

	// END_STREAM frees the opening while the empty loan is still held.
	receive(zh2.FlagEndStream, nil)
	admitScheduledFrame(t, c, zh2.FrameHeaders, 3, 0)
	c.Abort(nil)
	if c.Retired() {
		t.Fatal("retired with a live loan")
	}
	release()
	if !c.Retired() {
		t.Fatal("last return did not retire the core")
	}
}

func TestDataLoanPoolReturnOrderAndReuse(t *testing.T) {
	var loan, release zh2.DataLoan
	var retainErr error
	c, err := zh2.NewConn(zh2.ServerRole, zh2.Options{Loans: 2, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		loan, retainErr = d.Retain()
		if release != (zh2.DataLoan{}) {
			if retainErr != iox.ErrWouldBlock {
				t.Fatalf("full pool: got %v, want ErrWouldBlock", retainErr)
			}
			if err := release.Return(); err != nil {
				t.Fatal(err)
			}
			release = zh2.DataLoan{}
			loan, retainErr = d.Retain()
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	open := append([]byte(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)
	open = append(open, fieldsWire(1, zh2.FlagEndHeaders, requestFields)...)
	deliver := func(value byte, want error) zh2.DataLoan {
		t.Helper()
		if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte{value})); err != nil || retainErr != want {
			t.Fatalf("DATA %q: input=%v retain=%v, want %v", value, err, retainErr, want)
		}
		return loan
	}
	for round := range 2 {
		if round > 0 {
			if err := c.Reuse(zh2.ServerRole); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		if err := input(t, c, open); err != nil {
			t.Fatal(err)
		}
		first := deliver('a', nil)
		second := deliver('b', nil)
		release = second
		replacement := deliver('c', nil)
		if err := second.Return(); err != zh2.ErrStale {
			t.Fatalf("duplicate return = %v", err)
		}
		deliver('d', iox.ErrWouldBlock)
		c.Abort(nil)
		if string(first.Bytes()) != "a" || string(replacement.Bytes()) != "c" {
			t.Fatal("outstanding loan payload changed")
		}
		if err := first.Return(); err != nil || c.Retired() {
			t.Fatalf("first return = %v, retired=%t", err, c.Retired())
		}
		if err := replacement.Return(); err != nil || !c.Retired() {
			t.Fatalf("last return = %v, retired=%t", err, c.Retired())
		}
	}
}

func TestDataChunkRetainAfterConnectionReuse(t *testing.T) {
	var previous zh2.DataChunk
	var loan zh2.DataLoan
	first := true
	c := core(t, zh2.ServerRole, zh2.Options{Loans: 1, OnData: func(_ zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
		if first {
			previous = chunk
			first = false
			return
		}
		if _, err := previous.Retain(); err != zh2.ErrStale {
			t.Fatalf("expired chunk during the new callback: got %v, want ErrStale", err)
		}
		var err error
		if loan, err = chunk.Retain(); err != nil {
			t.Fatal(err)
		}
	}})
	deliver := func(payload []byte) {
		t.Helper()
		if err := input(t, c, append([]byte(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)); err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
		if err := input(t, c, wire(zh2.FrameData, zh2.FlagPadded, 1, payload)); err != nil {
			t.Fatal(err)
		}
	}
	deliver([]byte{0, 'a'})
	c.Abort(nil)
	if err := c.Reuse(zh2.ServerRole); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	payload := []byte{2, 'n', 'e', 'w', 0, 0}
	deliver(payload)
	if got := string(loan.Bytes()); got != "new" {
		t.Fatalf("retained payload = %q", got)
	}
	if frames := outputs(t, c); len(frames) != 0 {
		t.Fatalf("output while the loan holds credit: %+v", frames)
	}
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if len(frames) != 2 {
		t.Fatalf("got %d credit updates, want 2", len(frames))
	}
	for i, f := range frames {
		n, err := zh2.ParseWindowUpdate(f)
		if f.Type != zh2.FrameWindowUpdate || f.StreamID != uint32(i) || err != nil || n != uint32(len(payload)) {
			t.Fatalf("credit update %d: frame=%+v increment=%d err=%v", i, f, n, err)
		}
	}
}

func TestLoanAcrossStreamReuse(t *testing.T) {
	for _, role := range []zh2.Role{zh2.ClientRole, zh2.ServerRole} {
		for _, reset := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/reset=%t", role, reset), func(t *testing.T) {
				var ref zh2.StreamRef
				var loans []zh2.DataLoan
				opts := zh2.Options{Streams: 1, Loans: 2, OnComplete: returning(t)}
				opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, _ bool) { ref = s }
				opts.OnData = func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
					loan, err := d.Retain()
					if err != nil {
						t.Fatal(err)
					}
					loans = append(loans, loan)
				}
				var c *zh2.Conn
				if role == zh2.ServerRole {
					c = rawServer(t, opts)
				} else {
					c = core(t, role, opts)
					if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
						t.Fatal(err)
					}
					outputs(t, c)
				}
				response := []zh2.Header{{Name: ":status", Value: "200"}}
				open := func(id uint32) {
					t.Helper()
					fields := requestFields
					if role == zh2.ClientRole {
						if _, _, err := c.Request(requestFields, true); err != nil {
							t.Fatalf("open stream %d: %v", id, err)
						}
						outputs(t, c)
						fields = response
					}
					if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, fields)); err != nil {
						t.Fatal(err)
					}
					if ref.ID() != id {
						t.Fatalf("stream %d was not delivered; last delivered %d", id, ref.ID())
					}
					if role == zh2.ServerRole {
						if _, err := ref.SendHeaders(response, true); err != nil {
							t.Fatal(err)
						}
						outputs(t, c)
					}
				}
				open(1)
				old := ref
				flags := uint8(zh2.FlagPadded)
				if !reset {
					flags |= zh2.FlagEndStream
				}
				if err := input(t, c, wire(zh2.FrameData, flags, 1, []byte{2, 'x', 0, 0})); err != nil {
					t.Fatal(err)
				}
				if reset {
					if err := input(t, c, wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8})); err != nil {
						t.Fatal(err)
					}
				}
				open(3)
				if old.Valid() || old.Reset(zh2.ErrCodeCancel) != zh2.ErrStale {
					t.Fatal("old stream retained authority over the reused slot")
				}
				if err := input(t, c, wire(zh2.FrameData, 0, 3, []byte("yz"))); err != nil {
					t.Fatal(err)
				}
				if len(loans) != 2 || string(loans[0].Bytes()) != "x" || string(loans[1].Bytes()) != "yz" {
					t.Fatal("retained bodies changed across reuse")
				}
				if err := loans[0].Return(); err != nil {
					t.Fatal(err)
				}
				if again := loans[0].Return(); again != zh2.ErrStale {
					t.Fatalf("repeated return: %v", again)
				}
				check := func(f zh2.Frame, id, charge uint32) bool {
					return f.Type == zh2.FrameWindowUpdate && f.StreamID == id && len(f.Payload) == 4 &&
						binary.BigEndian.Uint32(f.Payload) == charge
				}
				if fs := outputs(t, c); len(fs) != 1 || !check(fs[0], 0, 4) {
					t.Fatalf("old loan increments: %+v", fs)
				}
				if err := loans[1].Return(); err != nil {
					t.Fatal(err)
				}
				if fs := outputs(t, c); len(fs) != 2 || !check(fs[0], 0, 2) || !check(fs[1], 3, 2) {
					t.Fatalf("live loan increments: %+v", fs)
				}
				c.Abort(nil)
				if !c.Retired() {
					t.Fatal("parent retained released work")
				}
			})
		}
	}
}
