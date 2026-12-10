// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"slices"
	"strconv"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

// Hold each completed ticket while leaving the stream open for more DATA.
func fillCommandPool(t testing.TB, count int, onComplete func(zh2.Ticket)) (*zh2.Conn, zh2.StreamRef, []zh2.Ticket) {
	t.Helper()
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: 1, Commands: count, CommandBytes: 256, HeaderFields: 4,
		HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1, OnComplete: onComplete,
	})
	s, opening, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := opening.Return(); err != nil {
		t.Fatal(err)
	}
	held := make([]zh2.Ticket, count)
	for i := range held {
		if held[i], err = s.SendData(nil, false); err != nil {
			t.Fatal(err)
		}
		out, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		if ready, err := out.Ready(); !ready || err != nil {
			t.Fatalf("DATA ready=%t err=%v", ready, err)
		}
		if err := out.Accept(); err != nil {
			t.Fatal(err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
	}
	return c, s, held
}

func TestCommandReturnOrderAtAbort(t *testing.T) {
	for _, count := range []int{4, 65, 4097} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			var aborting bool
			var callbacks []zh2.Ticket
			c, s, held := fillCommandPool(t, count, func(ticket zh2.Ticket) {
				if aborting {
					callbacks = append(callbacks, ticket)
				}
			})
			if _, err := s.SendData(nil, false); err != iox.ErrWouldBlock {
				t.Fatalf("full pool returned %v", err)
			}
			for _, i := range []int{0, count - 1, count / 2} {
				if err := held[i].Return(); err != nil {
					t.Fatal(err)
				}
				held[i] = zh2.Ticket{}
			}
			var replacements [3]zh2.Ticket
			for i := range replacements {
				ticket, err := s.SendData(nil, false)
				if err != nil {
					t.Fatal(err)
				}
				replacements[i] = ticket
			}
			if _, err := s.SendData(nil, false); err != iox.ErrWouldBlock {
				t.Fatalf("refilled pool returned %v", err)
			}
			// Abort visits slots in order. Refilling the three lowest holes
			// preserves this observable order regardless of their return order.
			aborting = true
			c.Abort(zh2.ErrClosed)
			if !slices.Equal(callbacks, replacements[:]) {
				t.Fatalf("completion order %v, want %v", callbacks, replacements)
			}
			for _, ticket := range held {
				if ticket != (zh2.Ticket{}) {
					if err := ticket.Return(); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, ticket := range replacements {
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			}
			if !c.Retired() {
				t.Fatal("connection retained a command after all ticket returns")
			}
		})
	}
}

func TestPeerResetWithHeldTickets(t *testing.T) {
	for _, tc := range []struct {
		name     string
		slots    []int
		admitted bool
	}{
		{"empty", nil, false},
		{"one waiting", []int{3}, false},
		{"one admitted", []int{3}, true},
		{"reused slots", []int{3, 0}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var completed []zh2.Ticket
			c, s, tickets := fillCommandPool(t, 4, func(ticket zh2.Ticket) {
				if r, _ := ticket.Observe(); r.Err == zh2.ErrStreamReset {
					completed = append(completed, ticket)
				}
			})
			if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			for _, i := range tc.slots {
				if err := tickets[i].Return(); err != nil {
					t.Fatal(err)
				}
				var err error
				tickets[i], err = s.SendData([]byte{'x'}, false)
				if err != nil {
					t.Fatal(err)
				}
			}
			var out zh2.Output
			if tc.admitted {
				var err error
				out, err = c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				if ready, err := out.Ready(); !ready || err != nil {
					t.Fatalf("DATA ready=%t err=%v", ready, err)
				}
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
			}
			if err := input(t, c, wire(zh2.FrameRSTStream, 0, s.ID(), []byte{0, 0, 0, byte(zh2.ErrCodeCancel)})); err != nil {
				t.Fatal(err)
			}
			if tc.admitted {
				if r, _ := tickets[tc.slots[0]].Observe(); r.Done || len(completed) != 0 {
					t.Fatalf("before transport release: result=%+v completions=%v", r, completed)
				}
				if err := out.Advance(len(out.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			var wantOrder []zh2.Ticket
			for i, ticket := range tickets {
				want := zh2.Result{Done: true, Released: true, WireWritten: 9}
				if slices.Contains(tc.slots, i) {
					want.Err, want.WireWritten = zh2.ErrStreamReset, 0
					if tc.admitted {
						want.Written, want.WireWritten = 1, 10
					}
					wantOrder = append(wantOrder, ticket)
				}
				if r, ok := ticket.Observe(); !ok || r != want {
					t.Fatalf("slot %d: got %+v valid=%t, want %+v", i, r, ok, want)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal(completed, wantOrder) {
				t.Fatalf("completion order %v, want %v", completed, wantOrder)
			}
		})
	}
}

func BenchmarkCoreFullCommandPool(b *testing.B) {
	for _, count := range []int{16, 64, 512, 4097} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			_, s, _ := fillCommandPool(b, count, nil)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := s.SendData(nil, false); err != iox.ErrWouldBlock {
					b.Fatalf("full pool returned %v", err)
				}
			}
		})
	}
}
