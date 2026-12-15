// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestInputEndWithAnOpenStream(t *testing.T) {
	data := wire(zh2.FrameData, 0, 1, []byte("ok"))
	for _, tc := range []struct {
		name     string
		tail     []byte
		inputErr error
		want     error
	}{
		{"frame-boundary", nil, nil, zh2.ErrClosed},
		{"partial-header", data[:4], iox.ErrWouldBlock, zh2.ErrProtocolError},
		{"partial-payload", data[:10], iox.ErrWouldBlock, zh2.ErrProtocolError},
		{"unfinished-field-block", fieldsWire(3, 0, requestFields), nil, zh2.ErrProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var closed error
			c := rawServer(t, zh2.Options{OnClose: func(_ *zh2.Conn, err error) { closed = err }})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			if len(tc.tail) > 0 {
				if n, err := c.Input(tc.tail, 1); n != len(tc.tail) || err != tc.inputErr {
					t.Fatalf("partial input consumed %d bytes with %v", n, err)
				}
			}
			c.InputEnd()
			c.NotifyClosed()
			if closed != tc.want || c.Err() != tc.want {
				t.Fatalf("close callback = %v, parent = %v, want %v", closed, c.Err(), tc.want)
			}
		})
	}
}

func TestDrainedDuringPeerReset(t *testing.T) {
	var resets []uint32
	c := rawServer(t, zh2.Options{Streams: 2, OnReset: func(s zh2.StreamRef, _ uint32) {
		// The callback holds its own closed stream. Only the sibling can
		// keep the connection busy after the peer's reset.
		resets = append(resets, s.ID())
		if !s.Valid() || s.Connection().Drained() != (s.ID() == 3) {
			t.Fatalf("stream %d during reset: valid=%t drained=%t", s.ID(), s.Valid(), s.Connection().Drained())
		}
	}})
	for _, id := range []uint32{1, 3} {
		if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Drain(time.Time{}); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameGoAway, 0, 0)
	for _, id := range []uint32{1, 3} {
		if err := input(t, c, wire(zh2.FrameRSTStream, 0, id, zh2.EncodeRSTStream(zh2.ErrCodeCancel))); err != nil {
			t.Fatal(err)
		}
		if c.Drained() != (id == 3) {
			t.Fatalf("after reset of stream %d: drained=%t", id, c.Drained())
		}
	}
	if !slices.Equal(resets, []uint32{1, 3}) {
		t.Fatalf("reset callbacks: %v", resets)
	}
}

func TestDrainedWithFinalResponse(t *testing.T) {
	var stream zh2.StreamRef
	c := rawServer(t, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s }})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
		t.Fatal(err)
	}
	ticket, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Drain(time.Time{}); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameGoAway, 0, 0)
	if c.Drained() {
		t.Fatal("queued final response still needs a write")
	}
	admitScheduledFrame(t, c, zh2.FrameHeaders, 1, 0)
	if !c.Drained() {
		t.Fatal("completed ticket delayed drain")
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestInputEndWithBorrowedStreamCredit(t *testing.T) {
	c := rawServer(t, zh2.Options{OnComplete: returning(t),
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
				t.Fatal(err)
			}
		},
	})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameHeaders, 1, 0)
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameWindowUpdate, 0, 1)
	update, err := c.NextOutput()
	if err != nil || !slices.Equal(update.Bytes(), wire(zh2.FrameWindowUpdate, 0, 1, zh2.EncodeWindowUpdate(1))) {
		t.Fatalf("stream update: %x, %v", update.Bytes(), err)
	}
	if err := input(t, c, wire(zh2.FrameData, zh2.FlagEndStream, 1, nil)); err != nil {
		t.Fatal(err)
	}
	c.InputEnd()
	if c.Err() != nil || c.Retired() {
		t.Fatalf("EOF before discard: err=%v retired=%t", c.Err(), c.Retired())
	}
	if err := update.Discard(); err != nil || !c.Retired() {
		t.Fatalf("discard: err=%v retired=%t", err, c.Retired())
	}
}

func TestTerminalWriteCallbackSeesClosedParent(t *testing.T) {
	writeErr := errors.New("transport write stopped")
	for _, prior := range []error{nil, errors.New("transport previously revoked")} {
		var client *zh2.Conn
		var observations int
		client = core(t, zh2.ClientRole, zh2.Options{OnComplete: func(ticket zh2.Ticket) {
			r, ok := ticket.Observe()
			if !ok || !r.Done || !r.Released {
				t.Fatalf("completion %+v, live = %v", r, ok)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if r.Err == nil {
				return
			}
			observations++
			want := prior
			if want == nil {
				want = writeErr
			}
			if !client.Closed() || client.Err() != want {
				t.Errorf("parent during callback: closed = %v, err = %v, want %v", client.Closed(), client.Err(), want)
			}
			if _, _, err := client.Request(requestFields, true); err != zh2.ErrClosed {
				t.Errorf("request during terminal callback returned %v", err)
			}
			if r.Err != writeErr || r.Written != 1 || r.WireWritten != 10 {
				t.Errorf("terminal receipt = %+v", r)
			}
		}})
		server := core(t, zh2.ServerRole, zh2.Options{})
		pump(t, client, server, 65535)
		stream, _, err := client.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		pump(t, client, server, 65535)
		if _, err = stream.SendData([]byte("ab"), false); err != nil {
			t.Fatal(err)
		}
		out, err := client.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		if ready, err := out.Ready(); !ready || err != nil {
			t.Fatalf("ready = %v, err = %v", ready, err)
		}
		if err := out.Accept(); err != nil {
			t.Fatal(err)
		}
		if prior != nil {
			client.Revoke(prior)
		}
		if err := out.Advance(10, writeErr); err != writeErr {
			t.Fatal(err)
		}
		if observations != 1 || !client.Retired() {
			t.Fatalf("terminal observations = %d, retired = %v", observations, client.Retired())
		}
	}
}

func TestGoAwayExcludesRefusedOpenings(t *testing.T) {
	for _, tc := range []struct {
		name       string
		drainFirst bool
		refused    uint32
		admitLater bool
		want       []uint32
	}{
		{"drain before any request", true, 1, false, nil},
		{"drain after first request", true, 3, false, []uint32{1}},
		{"last slot awaiting write completion", false, 3, false, []uint32{1}},
		{"later admission after slot returns", false, 3, true, []uint32{1, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen []uint32
			var response zh2.Output
			c := rawServer(t, zh2.Options{Streams: 1, OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					seen = append(seen, s.ID())
					if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
						t.Fatal(err)
					}
					if s.ID() == 5 {
						if err := s.Connection().Drain(time.Time{}); err != nil {
							t.Fatal(err)
						}
					}
				}})
			request := func(id uint32) {
				t.Helper()
				if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.refused > 1 {
				request(1)
				var err error
				response, err = c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				// The peer can receive the final response before local write completion releases the slot.
				if err := response.Accept(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.drainFirst {
				if err := c.Drain(time.Time{}); err != nil {
					t.Fatal(err)
				}
			}
			request(tc.refused)
			if response != (zh2.Output{}) {
				if err := response.Advance(len(response.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if tc.admitLater {
				request(5) // Its header callback starts the drain.
			} else if !tc.drainFirst {
				if err := c.Drain(time.Time{}); err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal(seen, tc.want) {
				t.Fatalf("delivered streams %v, want %v", seen, tc.want)
			}
			var cutoff uint32
			if len(seen) > 0 {
				cutoff = seen[len(seen)-1]
			}
			var resets, goaways int
			for _, f := range outputs(t, c) {
				switch f.Type {
				case zh2.FrameRSTStream:
					code, err := zh2.ParseRSTStream(f)
					if err != nil || f.StreamID != tc.refused || code != zh2.ErrCodeRefusedStream {
						t.Fatalf("reset stream %d, code %d, err %v", f.StreamID, code, err)
					}
					resets++
				case zh2.FrameGoAway:
					last, code, _, err := zh2.ParseGoAway(f)
					if err != nil || last != cutoff || code != zh2.ErrCodeNoError {
						t.Fatalf("GOAWAY last %d, want %d, code %d, err %v", last, cutoff, code, err)
					}
					goaways++
				}
			}
			if resets != 1 || goaways != 1 {
				t.Fatalf("got %d refusals and %d GOAWAY frames", resets, goaways)
			}
		})
	}
}

func TestCoreGoAwayLastStreamNeverIncreases(t *testing.T) {
	for _, pending := range []bool{false, true} {
		name := "completed"
		if pending {
			name = "pending"
		}
		t.Run(name, func(t *testing.T) {
			c := rawServer(t, zh2.Options{})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			if err := c.Drain(time.Time{}); err != nil {
				t.Fatal(err)
			}
			o, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			f, _, err := zh2.ParseFrame(o.Bytes())
			if err != nil || f.Type != zh2.FrameGoAway || binary.BigEndian.Uint32(f.Payload) != 1 {
				t.Fatalf("first GOAWAY: %+v, %v", f, err)
			}
			if !pending {
				if err := o.Advance(len(o.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if err := input(t, c, fieldsWire(3, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			if pending {
				if binary.BigEndian.Uint32(o.Bytes()[9:]) != 1 {
					t.Fatal("prepared GOAWAY changed while outstanding")
				}
				if err := o.Advance(len(o.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if err := input(t, c, wire(zh2.FramePing, 0, 0, nil)); err == nil {
				t.Fatal("accepted malformed PING")
			}
			found := false
			for _, f := range outputs(t, c) {
				if f.Type == zh2.FrameGoAway {
					found = true
					if last := binary.BigEndian.Uint32(f.Payload); last != 1 {
						t.Fatalf("later GOAWAY increased last stream from 1 to %d", last)
					}
				}
			}
			if !found || !c.Retired() {
				t.Fatal("fatal GOAWAY did not retire the connection")
			}
			if err := c.Reuse(zh2.ServerRole); err != nil {
				t.Fatal(err)
			}
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, append([]byte(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)); err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err := input(t, c, fieldsWire(5, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			if err := c.Drain(time.Time{}); err != nil {
				t.Fatal(err)
			}
			frames := outputs(t, c)
			if len(frames) != 1 || frames[0].Type != zh2.FrameGoAway || binary.BigEndian.Uint32(frames[0].Payload) != 5 {
				t.Fatalf("GOAWAY boundary survived parent reuse: %+v", frames)
			}
		})
	}
}

func TestPeerResetWakesDrainOnWithdrawnRefusal(t *testing.T) {
	for _, cut := range []string{"queued", "private", "accepted"} {
		t.Run(cut, func(t *testing.T) {
			wakes := 0
			c := rawServer(t, zh2.Options{Wake: func() { wakes++ }})
			if err := c.Drain(time.Time{}); err != nil {
				t.Fatal(err)
			}
			admitScheduledFrame(t, c, zh2.FrameGoAway, 0, 0)
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			var refusal zh2.Output
			if cut != "queued" {
				refusal = borrowScheduledFrame(t, c, zh2.FrameRSTStream, 1, 0)
				if cut == "accepted" {
					if err := refusal.Accept(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if c.Drained() {
				t.Fatal("drained with refusal outstanding")
			}
			wakes = 0
			for range 2 {
				if err := input(t, c, wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8})); err != nil {
					t.Fatal(err)
				}
			}
			want := 1
			if cut == "accepted" {
				want = 0
			}
			if wakes != want || c.Drained() != (cut == "queued") {
				t.Errorf("wakes=%d, want %d, drained=%t", wakes, want, c.Drained())
			}
			switch cut {
			case "private":
				if err := refusal.Discard(); err != nil {
					t.Fatal(err)
				}
			case "accepted":
				if err := refusal.Advance(len(refusal.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
			if !c.Drained() {
				t.Fatal("still draining after refusal settled")
			}
		})
	}
}

func TestCoreDrainWakesOnlyForNewWork(t *testing.T) {
	for _, initiator := range []string{"local", "peer"} {
		t.Run(initiator, func(t *testing.T) {
			wakes := 0
			c := rawServer(t, zh2.Options{Wake: func() { wakes++ }})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			wakes = 0
			if initiator == "peer" {
				peerGoAway(t, c, 0)
			} else if err := c.Drain(time.Time{}); err != nil {
				t.Fatal(err)
			}
			if wakes != 1 {
				t.Fatalf("entering drain produced %d wakes, want 1", wakes)
			}
			if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameGoAway || c.Drained() {
				t.Fatalf("expected one GOAWAY while stream 1 awaits its response, got %+v", frames)
			}

			checkDrain := func(deadline time.Time, wantWakes int) {
				t.Helper()
				wakes = 0
				if err := c.Drain(deadline); err != nil || wakes != wantWakes {
					t.Errorf("Drain(%v) produced %d wakes and %v, want %d wakes and nil", deadline, wakes, err, wantWakes)
				}
			}
			checkDrain(time.Time{}, 0)
			due := time.Unix(100, 0)
			checkDrain(due, 1)
			checkDrain(time.Time{}, 0)
			checkDrain(due.Add(-time.Second), 0)
			checkDrain(due.Add(time.Second), 0)
			if c.Deadline() != due {
				t.Fatalf("deadline = %v, want %v", c.Deadline(), due)
			}
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatalf("idle drain output = %v, want ErrWouldBlock", err)
			}
			c.Tick(due)
			if !c.Closed() || c.Err() != zh2.ErrDeadline {
				t.Fatalf("at first deadline: closed=%t err=%v", c.Closed(), c.Err())
			}
		})
	}
}

func TestCoreDrainedWaitsForResetOutput(t *testing.T) {
	var stream zh2.StreamRef
	c := rawServer(t, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s }})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
		t.Fatal(err)
	}
	if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := c.Drain(time.Time{}); err != nil {
		t.Fatal(err)
	}
	o, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(o.Bytes())
	if err != nil || f.Type != zh2.FrameGoAway {
		t.Fatalf("GOAWAY: %+v, %v", f, err)
	}
	if err := o.Advance(len(o.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if c.Drained() {
		t.Fatal("reported drained before pending RST_STREAM output")
	}
	o, err = c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err = zh2.ParseFrame(o.Bytes())
	if err != nil || f.Type != zh2.FrameRSTStream || f.StreamID != 1 {
		t.Fatalf("RST_STREAM: %+v, %v", f, err)
	}
	if err := o.Advance(8, nil); err != iox.ErrWouldBlock || c.Drained() {
		t.Fatalf("partial RST_STREAM: err=%v drained=%v", err, c.Drained())
	}
	if err := o.Advance(len(o.Bytes()), nil); err != nil || !c.Drained() {
		t.Fatalf("complete RST_STREAM: err=%v drained=%v", err, c.Drained())
	}
}

func TestCoreEnablePushRoleRules(t *testing.T) {
	for _, tc := range []struct {
		name  string
		role  zh2.Role
		value uint32
		valid bool
	}{
		{"server-disables", zh2.ClientRole, 0, true},
		{"server-enables", zh2.ClientRole, 1, false},
		{"server-invalid", zh2.ClientRole, 2, false},
		{"client-disables", zh2.ServerRole, 0, true},
		{"client-enables", zh2.ServerRole, 1, true},
		{"client-invalid", zh2.ServerRole, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := core(t, tc.role, zh2.Options{})
			outputs(t, c)
			settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsEnablePush, Value: tc.value}})
			p := wire(zh2.FrameSettings, 0, 0, settings)
			if tc.role == zh2.ServerRole {
				p = append([]byte(zh2.ClientPreface), p...)
			}
			err := input(t, c, p)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
			frames := outputs(t, c)
			if len(frames) != 1 {
				t.Fatalf("output=%+v", frames)
			}
			f := frames[0]
			if tc.valid {
				if f.Type != zh2.FrameSettings || !f.HasFlag(zh2.FlagACK) || !c.Ready() {
					t.Fatalf("setting not acknowledged: %+v", f)
				}
			} else if f.Type != zh2.FrameGoAway || binary.BigEndian.Uint32(f.Payload[4:]) != zh2.ErrCodeProtocolError {
				t.Fatalf("invalid setting not rejected: %+v", f)
			}
		})
	}
}
