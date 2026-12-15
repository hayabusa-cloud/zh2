// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/tempo"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/urex/examples/match"
	"code.hybscloud.com/urex/lobby"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

func TestNativeReplayedReply(t *testing.T) {
	t.Run("both", func(t *testing.T) { replayReply(t, 0) })
	t.Run("reset-first", func(t *testing.T) { replayReply(t, 1) })
	t.Run("reset-second", func(t *testing.T) { replayReply(t, 3) })
}

// The first caller still needs DATA when the second caller replays the
// same request. They can share the bytes while each keeps its own progress.
func replayReply(t *testing.T, reset uint32) {
	var calls [2]roomCall
	owner, origin := roomSessions(t, calls[:1], 1)
	calls[1] = calls[0]
	table, err := match.New()
	if err != nil {
		t.Fatal(err)
	}
	var body [match.ReplySize]byte
	var readers, changes, openings, completed, resets int
	var held zh2.Ticket
	release := func(c *roomCall) {
		c.stream = zh2.StreamRef{}
		readers--
		if readers == 0 {
			// The core has copied any admitted DATA, even with a ticket out.
			clear(body[:])
		}
	}
	work, err := urex.NewDriver(urex.DriverOptions{
		Stop: origin.Stop,
		Step: func(_ time.Time, stopping bool) urex.DriverState {
			if stopping {
				owner.Step(nil)
				origin.StepReady(func(lobby.Decision) bool {
					t.Error("answer after stop")
					return true
				})
				done := origin.Settled()
				return urex.DriverState{Ready: !done, Retired: done}
			}
			for i := range calls {
				c := &calls[i]
				if c.stream == (zh2.StreamRef{}) {
					continue
				}
				if !c.headers {
					if _, err := c.stream.SendHeaders(healthy, false); err == iox.ErrWouldBlock {
						break
					} else if err != nil {
						t.Fatal(err)
					}
					c.headers = true
				}
				if _, err := c.stream.SendData(body[:], true); err == iox.ErrWouldBlock {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				release(c)
			}
			return urex.DriverState{}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	open := route.Handler(func(s zh2.StreamRef, target route.Target, end bool) {
		if host, _ := target.Authority(); host != "localhost" || !end || target.Method() != "POST" || target.RawPath() != "/match/fill" {
			t.Fatal("wrong opening")
		}
		c := &calls[openings]
		openings++
		c.stream = s
		c.publish(t, table, target.RawPath(), nil)
		if !owner.Step(func(lobby.Change) { changes++ }) {
			t.Fatal("missing publication")
		}
		if !origin.StepReady(func(d lobby.Decision) bool {
			if !d.Decided || d.Session != c.session || d.Sequence != c.request.Sequence || d.Result != lobby.OK {
				t.Fatal(d)
			}
			if readers == 0 {
				body = match.Reply(d)
			} else if body != match.Reply(d) {
				t.Fatal("replayed bytes differ")
			}
			readers++
			return true
		}) || origin.Pending() {
			t.Fatal("session turn still held")
		}
		_ = work.Wake()
	})
	core := zh2.Options{
		Commands:  1,
		OnHeaders: open.Wrap(nil),
		OnReset: func(s zh2.StreamRef, _ uint32) {
			for i := range calls {
				if calls[i].stream == s {
					release(&calls[i])
					resets++
					return
				}
			}
			t.Fatal("unknown destination")
		},
		OnComplete: func(ticket zh2.Ticket) {
			if r, ok := ticket.Observe(); !ok || !r.Done || !r.Released || r.Err != nil {
				t.Fatal(r)
			}
			completed++
			if completed == 1 {
				held = ticket
				return
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if readers != 0 {
				_ = work.Wake()
			}
		},
	}
	rt, _ := nativeWith(t, h2urex.Options{Residents: 1, Core: core}, func(bind urex.Middleware) urex.Handler {
		return urex.Apply(urex.NoopHandler{}, work.Middleware(), bind)
	})
	t.Cleanup(func() {
		if _, ok := held.Observe(); ok {
			if err := held.Return(); err != nil {
				t.Error(err)
			}
		}
	})
	peer, send := roomPeer(t, rt)
	headers := func(id uint32) {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.Flags != zh2.FlagEndHeaders || f.StreamID != id || string(f.Payload) != "\x88" {
			t.Fatal(f)
		}
	}
	send(1)
	headers(1)
	poll(t, rt, func() bool { return completed == 1 })
	send(3)
	poll(t, rt, func() bool { return readers == 2 })
	if changes != 1 || !calls[0].headers || calls[1].headers || calls[0].request != calls[1].request {
		t.Fatal("lost the two independent command positions")
	}
	history := tempo.Both(calls[0].wait(), calls[1].wait())
	want := body
	if reset != 0 {
		peerInput(t, peer, zh2.FrameRSTStream, 0, reset, []byte{0, 0, 0, byte(zh2.ErrCodeCancel)})
		poll(t, rt, func() bool { return resets == 1 })
		if readers != 1 {
			t.Fatal("reset affected a sibling")
		}
	}
	if err := held.Return(); err != nil {
		t.Fatal(err)
	}
	_ = work.Wake()
	tickets := 1
	for _, id := range []uint32{1, 3} {
		if id == reset {
			continue
		}
		if id == 3 {
			headers(id)
			tickets++
		}
		f := peerOutput(t, rt, peer)
		d, ok := match.ReadReply(f.Payload)
		if f.Type != zh2.FrameData || f.Flags != zh2.FlagEndStream || f.StreamID != id || !ok || !bytes.Equal(f.Payload, want[:]) {
			t.Fatalf("wrong reply on stream %d: got %+v, expected body %x", id, f, want)
		}
		tickets++
		history = history.Step(roomDelivery{f.StreamID, d})
		if got := history.Observe(); got.Left.Decided != (reset != 1) || got.Right.Decided != (id == 3) {
			t.Fatal("reply delivered to wrong caller", got)
		}
	}
	poll(t, rt, func() bool { return completed == tickets })
	if readers != 0 || body != ([match.ReplySize]byte{}) || openings != 2 || origin.Pending() {
		t.Fatal("unsettled reply")
	}
	if err := rt.Shutdown(); err != nil || !origin.Settled() {
		t.Fatal("shutdown", err)
	}
}
