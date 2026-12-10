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

func TestStreamCreditAtPeerEnd(t *testing.T) {
	request := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/upload"}}
	data := wire(zh2.FrameData, zh2.FlagEndStream, 1, []byte("bc"))
	trailers := fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: "x-end", Value: "yes"}})
	peerError := zh2.GoAwayError(zh2.ErrCodeInternalError)
	goaway := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, zh2.ErrCodeInternalError))
	status := []zh2.Header{{Name: ":status", Value: "204"}}
	for _, tc := range []struct {
		name                 string
		end                  []byte
		accepted, replyEarly bool
		confirmed            int
		finalCredit          uint32
		cause                error
	}{
		{name: "private before final DATA", end: data, replyEarly: true, finalCredit: 2},
		{name: "accepted before final DATA", end: data, accepted: true, replyEarly: true, finalCredit: 2},
		{name: "private before trailers", end: trailers},
		{name: "partly written before trailers", end: trailers, accepted: true, confirmed: 1},
		{name: "private before error GOAWAY", end: goaway, cause: peerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stream zh2.StreamRef
			c := rawServer(t, zh2.Options{Streams: 1, OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
			})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, request)); err != nil {
				t.Fatal(err)
			}
			respond := func() {
				t.Helper()
				if _, err := stream.SendHeaders(status, true); err != nil {
					t.Fatal(err)
				}
				if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameHeaders || !frames[0].HasFlag(zh2.FlagEndStream) {
					t.Fatalf("response frames: %v", frames)
				}
			}
			if tc.replyEarly {
				respond()
			}
			if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
				t.Fatal(err)
			}
			update := func(id, increment uint32) zh2.Output {
				t.Helper()
				o, err := c.NextOutput()
				want := wire(zh2.FrameWindowUpdate, 0, id, zh2.EncodeWindowUpdate(increment))
				if err != nil || !slices.Equal(o.Bytes(), want) {
					t.Fatalf("expected WINDOW_UPDATE(%d, %d), got %x, %v", id, increment, o.Bytes(), err)
				}
				return o
			}
			connCredit := update(0, 1)
			if err := connCredit.Advance(len(connCredit.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			held := update(1, 1)
			if tc.accepted {
				if err := held.Accept(); err != nil {
					t.Fatal(err)
				}
				if err := held.Advance(tc.confirmed, nil); err != iox.ErrWouldBlock {
					t.Fatalf("confirmed prefix %d: %v", tc.confirmed, err)
				}
			}
			suffix := slices.Clone(held.Bytes())
			if err := input(t, c, tc.end); err != tc.cause {
				t.Fatalf("peer end: got %v, want %v", err, tc.cause)
			}
			if !slices.Equal(held.Bytes(), suffix) {
				t.Fatal("peer end changed the borrowed bytes")
			}
			ready, err := held.Ready()
			if tc.accepted {
				if !ready || err != nil || held.Discard() != zh2.ErrInvalidTransition {
					t.Fatalf("accepted credit after peer end: ready=%t err=%v", ready, err)
				}
				if err := held.Advance(len(suffix), nil); err != nil {
					t.Fatal(err)
				}
			} else {
				want := tc.cause
				if want == nil {
					want = zh2.ErrStreamClosed
				}
				if acceptErr := held.Accept(); ready || err != want || acceptErr != want {
					t.Fatalf("private credit after peer end: ready=%t err=%v accept=%v, want %v", ready, err, acceptErr, want)
				}
				if err := held.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.cause != nil {
				frames := outputs(t, c)
				if len(frames) != 1 || frames[0].Type != zh2.FrameGoAway || c.Err() != tc.cause {
					t.Fatalf("terminal output: %v, cause=%v", frames, c.Err())
				}
				return
			}
			if tc.finalCredit != 0 {
				remaining := update(0, tc.finalCredit)
				if err := remaining.Advance(len(remaining.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.replyEarly {
				respond()
			}
			if _, err := c.NextOutput(); stream.Valid() || c.Closed() || err != iox.ErrWouldBlock {
				t.Fatalf("after settlement: stream live=%t closed=%t next output=%v", stream.Valid(), c.Closed(), err)
			}
		})
	}
}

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
