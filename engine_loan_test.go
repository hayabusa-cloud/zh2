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
