// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"slices"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

// The receiver holds a large DATA loan until its chosen request delivers two
// bytes. Two separate one-byte loans let it advertise earlier credit together
// or in installments. An optional response marks the end of those returns.
func TestCoreIncrementalCredit(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		seed, total          int
		split, marked, reply bool
	}{
		{"one-return", 1, 1, false, false, true},
		{"two-returns-late", 1, 2, true, false, false},
		{"two-returns-late-with-room", 2, 2, true, false, true},
		{"two-returns-together-with-room", 2, 2, false, false, true},
		{"marked-one", 1, 1, false, true, true},
		{"marked-two-together", 1, 2, false, true, true},
		{"marked-two-split", 1, 2, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var held []zh2.DataLoan
			var increments []int
			var primer, target, tail, marker uint32
			var markerStream zh2.StreamRef
			received := make(map[uint32]int)
			replied := make(map[uint32]bool)
			release := func(i int) {
				if err := held[i].Return(); err != nil {
					t.Fatal(err)
				}
				held[i] = zh2.DataLoan{}
			}
			respond := func(s zh2.StreamRef) {
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
					t.Fatal(err)
				}
			}
			client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
					if !end || len(h) != 1 || h[0].Value != "204" {
						t.Fatalf("unexpected response: %v, end=%v", h, end)
					}
					replied[s.ID()] = true
				}})
			server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, end bool) {
					if end && s.ID() == marker {
						markerStream = s
					} else if end {
						respond(s)
					}
				},
				OnData: func(s zh2.StreamRef, data zh2.DataChunk, end bool) {
					loan, err := data.Retain()
					if err != nil {
						t.Fatal(err)
					}
					held = append(held, loan)
					received[s.ID()] += len(data.Bytes())
					if s.ID() == target && received[target] == 2 {
						release(0)
					}
					if s.ID() == tail {
						if !end || string(data.Bytes()) != "!" {
							t.Fatal("incorrect final body")
						}
						respond(s)
					}
				}})
			t.Cleanup(func() {
				client.Abort(nil)
				server.Abort(nil)
				for i, loan := range held {
					if loan.Bytes() != nil {
						release(i)
					}
				}
				if !client.Retired() || !server.Retired() {
					t.Error("outstanding loan, ticket or output")
				}
			})
			drive := func() {
				t.Helper()
				for range 128 {
					moved := transfer(t, client, server, 65536)
					out, err := server.NextOutput()
					if err == iox.ErrWouldBlock {
						if !moved {
							return
						}
						continue
					}
					if err != nil {
						t.Fatal(err)
					}
					f, _, err := zh2.ParseFrame(out.Bytes())
					if err != nil {
						t.Fatal(err)
					}
					if f.Type == zh2.FrameWindowUpdate && f.StreamID == 0 {
						increments = append(increments, int(binary.BigEndian.Uint32(f.Payload)))
					}
					transfer(t, server, client, 65536)
				}
				t.Fatal("exchange did not reach a waiting frontier")
			}
			open := func(end bool) zh2.StreamRef {
				s, _, err := client.Request(requestFields, end)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			send := func(s zh2.StreamRef, p []byte, end bool) {
				if _, err := s.SendData(p, end); err != nil {
					t.Fatal(err)
				}
				drive()
			}
			drive()
			p, a, b, final := open(false), open(false), open(false), open(false)
			streams := []zh2.StreamRef{a, b}
			primer, target, tail = p.ID(), streams[tc.total-1].ID(), final.ID()
			if tc.marked {
				marker = open(true).ID()
			}
			drive()
			send(p, make([]byte, 65535-tc.seed-2), false)
			unit := len(held)
			send(p, []byte{1}, false)
			send(p, []byte{2}, false)
			if len(held) != unit+2 || received[primer] != 65535-tc.seed || len(increments) != 0 {
				t.Fatal("primer did not establish the initial credit")
			}
			release(unit)
			if tc.total == 2 && !tc.split {
				release(unit + 1)
			}
			drive()
			if tc.marked && tc.split {
				release(unit + 1)
				drive()
			}
			if tc.marked {
				respond(markerStream)
				drive()
				if !replied[marker] {
					t.Fatal("missing disclosure marker")
				}
				sum := 0
				for _, amount := range increments {
					sum += amount
				}
				want := []int{tc.total}
				if tc.split {
					want = []int{1, 1}
				}
				if !slices.Equal(increments, want) {
					t.Fatalf("credit increments %v, want %v", increments, want)
				}
				send(streams[sum-1], []byte("xx"), false)
			} else {
				early := tc.total
				if tc.split {
					early = 1
				}
				if !slices.Equal(increments, []int{early}) {
					t.Fatalf("initial wire increment %v, want %d", increments, early)
				}
				send(a, []byte("xx"), false)
				if tc.split {
					release(unit + 1)
					drive()
					if !slices.Equal(increments, []int{1, 1}) {
						t.Fatalf("split wire increments %v", increments)
					}
				}
				send(b, []byte("xx"), false)
			}
			send(final, []byte("!"), true)
			if replied[tail] != tc.reply {
				t.Fatalf("final response=%v, body bytes=%v, increments=%v", replied[tail], received, increments)
			}
			if !tc.reply {
				other := open(true)
				drive()
				if received[a.ID()] != 2 || received[b.ID()] != 1 || received[tail] != 0 || !replied[other.ID()] {
					t.Fatalf("waiting DATA and concurrent response: received=%v replies=%v", received, replied)
				}
			}
		})
	}
}
