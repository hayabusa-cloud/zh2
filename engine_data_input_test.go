// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestDataInputOwnership(t *testing.T) {
	payload := []byte{2, 'a', 'b', 'c', 0, 0}
	frame := wire(zh2.FrameData, zh2.FlagPadded, 1, payload)
	ping := wire(zh2.FramePing, zh2.FlagACK, 0, make([]byte, 8))
	for cut := range len(frame) {
		buf := append(append([]byte(nil), frame...), ping...)
		var checked, delivered int
		var loan zh2.DataLoan
		check := func(p []byte) {
			t.Helper()
			if string(p) != "abc" || cap(p) != len(p) || &p[0] == &buf[10] {
				t.Fatalf("cut %d: expected an isolated, clipped DATA borrow, got %q cap %d", cut, p, cap(p))
			}
		}
		c := rawServer(t, zh2.Options{
			Streams: 1, Commands: 1, Loans: 1,
			Check: func(e zh2.Event) error {
				if e.Frontier == zh2.ReceiveDataFrontier {
					check(e.Data)
					checked++
				}
				return nil
			},
			OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
				check(d.Bytes())
				delivered++
				var err error
				loan, err = d.Retain()
				if err != nil {
					t.Fatal(err)
				}
			},
		})
		if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
		if cut > 0 {
			if n, err := c.Input(buf[:cut], 1); n != cut || err != iox.ErrWouldBlock || checked != 0 || delivered != 0 {
				t.Fatalf("cut %d: incomplete frame consumed %d, %v", cut, n, err)
			}
			clear(buf[:cut])
		}
		if n, err := c.Input(buf[cut:], 1); n != len(frame)-cut || err != iox.ErrMore || checked != 1 || delivered != 1 {
			t.Fatalf("cut %d: DATA consumed %d, %v, checks %d, deliveries %d", cut, n, err, checked, delivered)
		}
		clear(buf[:len(frame)])
		// Force assembly to overwrite the previous borrow while the loan is live.
		tail := buf[len(frame):]
		if n, err := c.Input(tail[:1], 1); n != 1 || err != iox.ErrWouldBlock {
			t.Fatal(n, err)
		}
		if n, err := c.Input(tail[1:], 1); n != len(tail)-1 || err != nil {
			t.Fatal(n, err)
		}
		if string(loan.Bytes()) != "abc" || len(outputs(t, c)) != 0 {
			t.Fatalf("cut %d: retained data or credit changed before return", cut)
		}
		if err := loan.Return(); err != nil {
			t.Fatal(err)
		}
		sendGrant(t, c, 0, uint32(len(payload)), 0)
		sendGrant(t, c, 1, uint32(len(payload)), 0)
	}
}

func TestInputFailurePrefix(t *testing.T) {
	// A size violation is known at the header. Invalid padding and an
	// unexpected first frame are rejected at the end of the frame.
	large := wire(zh2.FrameData, 0, 1, make([]byte, zh2.DefaultMaxFrameSize+1))
	badPad := wire(zh2.FrameData, zh2.FlagPadded, 1, []byte{2, 0})
	ping := wire(zh2.FramePing, 0, 0, make([]byte, 8))
	opened := append([]byte(nil), zh2.ClientPreface...)
	opened = append(opened, wire(zh2.FrameSettings, 0, 0, nil)...)
	opened = append(opened, fieldsWire(1, zh2.FlagEndHeaders, requestFields)...)
	for _, tc := range []struct {
		name          string
		prefix, frame []byte
		stop          int
		err           error
	}{
		{"size", opened, large, 9, zh2.ErrFrameTooLarge},
		{"padding", opened, badPad, len(badPad), zh2.ErrInvalidPadding},
		{"first", zh2.ClientPreface, ping, len(ping), zh2.ErrProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), tc.prefix...)
			buf = append(buf, tc.frame...)
			buf = append(buf, ping...)
			stop := len(tc.prefix) + tc.stop
			for part := range tc.stop {
				c := core(t, zh2.ServerRole, zh2.Options{Streams: 1, Commands: 1, Loans: 1})
				cut := 0
				if part > 0 {
					cut = len(tc.prefix) + part
					if n, err := c.Input(buf[:cut], 4); n != cut || err != iox.ErrWouldBlock {
						t.Fatalf("cut %d: prefix consumed %d, %v", cut, n, err)
					}
				}
				n, err := c.Input(buf[cut:], 4)
				if n != stop-cut || err != tc.err {
					t.Fatalf("cut %d: stopped at %d, %v", cut, cut+n, err)
				}
				if n, err := c.Input(buf[cut+n:], 1); n != 0 || err != tc.err {
					t.Fatalf("cut %d: failed connection consumed %d, %v", cut, n, err)
				}
			}
		})
	}
}

func TestCoreDataInputAllocations(t *testing.T) {
	for _, guardOnly := range []bool{true, false} {
		opts := zh2.Options{Streams: 1, Commands: 1, Loans: 1}
		var seen bool
		check := func(p []byte) {
			seen = true
			if string(p) != "a" {
				t.Fatalf("expected one data byte, got %q", p)
			}
		}
		if guardOnly {
			opts.Check = func(e zh2.Event) error {
				if e.Frontier == zh2.ReceiveDataFrontier {
					check(e.Data)
				}
				return nil
			}
		} else {
			opts.OnData = func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { check(d.Bytes()) }
		}
		c := rawServer(t, opts)
		if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
		checkProvisionedAllocations(t, func() error {
			// A fresh local array on every turn detects an escaping caller buffer.
			data := [...]byte{0, 0, 1, zh2.FrameData, 0, 0, 0, 0, 1, 'a'}
			seen = false
			if err := receiveGrantCycle(c, data[:], 0); err != nil {
				return err
			}
			if !seen {
				t.Fatalf("DATA observer missed input, guardOnly=%t", guardOnly)
			}
			return nil
		})
	}
}

// BenchmarkCoreDataInput includes the two grants that restore the send budget.
// Split cases finish the same frame in a second Input call.
func BenchmarkCoreDataInput(b *testing.B) {
	const size = 16 << 10
	for _, tc := range []struct {
		name    string
		cut     int
		deliver bool
	}{
		{"discard", 0, false},
		{"callback", 0, true},
		{"split-header", 5, true},
		{"split-payload", 9 + size/2, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			opts := zh2.Options{Streams: 1, Commands: 1, Loans: 1}
			var delivered int
			if tc.deliver {
				opts.OnData = func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { delivered += len(d.Bytes()) }
			}
			c := rawServer(b, opts)
			if err := input(b, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				b.Fatal(err)
			}
			data := wire(zh2.FrameData, 0, 1, make([]byte, size))
			b.SetBytes(size)
			b.ReportAllocs()
			for b.Loop() {
				if tc.cut != 0 {
					if n, err := c.Input(data[:tc.cut], 1); n != tc.cut || err != iox.ErrWouldBlock {
						b.Fatal(n, err)
					}
				}
				if err := receiveGrantCycle(c, data[tc.cut:], 0); err != nil {
					b.Fatal(err)
				}
			}
			if tc.deliver && delivered != b.N*size {
				b.Fatal(delivered)
			}
		})
	}
}
