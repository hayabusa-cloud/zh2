// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"net"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

type retentionCase struct {
	name            string
	extra, spare    int
	batch, pressure bool
	frames          []string
}

// Control when the client processes each update, independently of how TCP
// groups them. The native receiver returns one two-byte loan in every case.
func TestNativeRetentionAcrossGrants(t *testing.T) {
	for _, tc := range []retentionCase{
		{"equal", 0, 1, false, false, []string{"a", "bc"}},
		{"together", 1, 1, true, false, []string{"a", "bc"}},
		{"separate", 1, 2, false, false, []string{"a", "b", "c"}},
		{"retry", 1, 1, false, true, []string{"a", "b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) { testRetention(t, tc) })
	}
}

func testRetention(t *testing.T, tc retentionCase) {
	const window = zh2.DefaultInitialWindowSize
	const prior = 5 // two bytes, then four frames totaling window - 3
	var server *zh2.Conn
	var held []zh2.DataLoan
	var frames []string
	var done, pressure bool
	rt, _ := native(t, zh2.Options{
		InitialWindow: window + tc.extra, Loans: prior + tc.spare,
		OnReady: func(c *zh2.Conn) { server = c },
		OnData: func(_ zh2.StreamRef, d zh2.DataChunk, end bool) {
			if len(held) >= prior {
				frames = append(frames, string(d.Bytes()))
			}
			loan, err := d.Retain()
			if err == iox.ErrWouldBlock && end && tc.pressure {
				// Consume the first new fragment and retry before returning.
				first := held[prior]
				if string(first.Bytes()) != "a" || first.Return() != nil || first.Bytes() != nil {
					t.Fatal("lost first fragment")
				}
				pressure = true
				loan, err = d.Retain()
			}
			if err != nil {
				t.Fatal(err)
			}
			held = append(held, loan)
			done = end
		},
	})
	t.Cleanup(func() {
		for _, loan := range held {
			if loan.Bytes() != nil {
				_ = loan.Return()
			}
		}
	})
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}

	client, err := zh2.NewConn(zh2.ClientRole, zh2.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	flush := func() {
		t.Helper()
		for {
			out, err := client.NextOutput()
			if err == iox.ErrWouldBlock {
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := out.Ready(); err != nil || !ok {
				t.Fatalf("ready=%v err=%v", ok, err)
			}
			if err := out.Accept(); err != nil {
				t.Fatal(err)
			}
			n, err := peer.Write(out.Bytes())
			if err := out.Advance(n, err); err != nil {
				t.Fatal(err)
			}
		}
	}
	receive := func() zh2.Frame {
		t.Helper()
		f := peerOutput(t, rt, peer)
		buf := make([]byte, zh2.FrameSize(len(f.Payload)))
		zh2.EncodeFrame(buf, f.Type, f.Flags, f.StreamID, f.Payload)
		if n, err := client.Input(buf, 1); err != nil || n != len(buf) {
			t.Fatalf("input %d/%d: %v", n, len(buf), err)
		}
		return f
	}
	flush()
	for range 2 {
		if receive().Type != zh2.FrameSettings {
			t.Fatal("expected SETTINGS")
		}
	}
	fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	s, opening, err := client.Request(fields, false)
	if err != nil {
		t.Fatal(err)
	}
	send := func(data []byte, end bool) zh2.Ticket {
		t.Helper()
		ticket, err := s.SendData(data, end)
		if err != nil {
			t.Fatal(err)
		}
		return ticket
	}
	old := send([]byte("xy"), false)
	fill := send(make([]byte, window-3), false)
	last := send([]byte("abc"), true)
	flush()
	poll(t, rt, func() bool { return len(held) >= prior+1 })
	if partial, ok := last.Observe(); !ok || partial != (zh2.Result{Released: true, Written: 1, WireWritten: 10}) || !slices.Equal(frames, []string{"a"}) {
		t.Fatalf("before return: frames=%q ticket=%+v live=%t", frames, partial, ok)
	}
	if string(held[0].Bytes()) != "xy" || held[0].Return() != nil {
		t.Fatal("missing two-byte return")
	}
	// The first grant is useful only if the stream has room.
	for _, id := range []uint32{0, s.ID()} {
		f := receive()
		if n, err := zh2.ParseWindowUpdate(f); err != nil || f.Type != zh2.FrameWindowUpdate || n != 2 || f.StreamID != id {
			t.Fatalf("grant on %d: %d, %v", f.StreamID, n, err)
		}
		if id != 0 || !tc.batch {
			flush()
		}
	}
	poll(t, rt, func() bool { return done })
	if !slices.Equal(frames, tc.frames) || pressure != tc.pressure {
		t.Fatalf("frames=%q pressure=%t", frames, pressure)
	}
	want := zh2.Result{Done: true, Released: true, Written: 3, WireWritten: 3 + 9*len(frames)}
	if r, ok := last.Observe(); !ok || r != want {
		t.Fatalf("last ticket %+v, live=%t", r, ok)
	}
	for _, ticket := range []zh2.Ticket{opening, old, fill, last} {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	client.Abort(nil)
	server.Abort(nil)
	for i, loan := range held {
		if i == 0 || i == prior && pressure {
			if loan.Bytes() != nil {
				t.Fatal("returned loan revived")
			}
			continue
		}
		if i >= prior && string(loan.Bytes()) != tc.frames[i-prior] {
			t.Fatal("retained bytes changed")
		}
		if err := loan.Return(); err != nil {
			t.Fatal(err)
		}
	}
	poll(t, rt, func() bool { return server.Retired() && client.Retired() })
}
