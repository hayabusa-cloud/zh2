// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"net"
	"testing"
	"time"

	"code.hybscloud.com/cove"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/tempo"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/urex/dispatch"
	"code.hybscloud.com/urex/examples/match"
	"code.hybscloud.com/urex/lobby"
	"code.hybscloud.com/urex/lobby/bridge"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

// Each role publishes one prepared request. Closing the role leaves the
// answer with the bridge until the application takes it.
type roomCall struct {
	origin  *bridge.Origin
	session lobby.Session
	stream  zh2.StreamRef
	request lobby.Request
	headers bool
}

func (c *roomCall) Dispatch(op kont.Operation) (kont.Resumed, error) {
	switch op := op.(type) {
	case sess.Send[*lobby.Request]:
		fresh, err := c.origin.Publish(c.session, *op.Value)
		if err != nil {
			return nil, err
		}
		if !fresh {
			return nil, bridge.ErrPending
		}
	case sess.Close:
	default:
		panic("unexpected publication operation")
	}
	return struct{}{}, nil
}

// The owner steps a fixed Send followed by Close. A non-nil request
// identifies the send. After it succeeds only Close remains.
type roomTurn struct {
	request *lobby.Request
}

func (s roomTurn) Op() kont.Operation {
	if s.request == nil {
		return sess.Close{}
	}
	return sess.Send[*lobby.Request]{Value: s.request}
}

func (s roomTurn) Resume(kont.Resumed) (done bool, next roomTurn) {
	return s.request == nil, roomTurn{}
}

func (c *roomCall) publish(t *testing.T, table *match.Protocol, path string, transfer func()) {
	access := match.Access{Session: c.session, Allowed: true}
	q, status := table.Apply(dispatch.Path(path), cove.Observe(access, match.Body{Sequence: 1}))
	if status != dispatch.Hit {
		t.Fatal(status)
	}
	c.request = q
	send := roomTurn{&c.request}
	done, next, err := takt.AdvanceSuspension(c, send)
	if err == iox.ErrWouldBlock && transfer != nil {
		if next != send {
			t.Fatal("refusal replaced the pending send")
		}
		transfer()
		done, next, err = takt.AdvanceSuspension(c, next)
	}
	if err != nil || done || next.request != nil {
		t.Fatal("publish", err)
	}
	if done, _, err := takt.AdvanceSuspension(c, next); err != nil || !done {
		t.Fatal("close", err)
	}
}

func roomSessions(t *testing.T, calls []roomCall, depth int) (*bridge.Owner, *bridge.Origin) {
	t.Helper()
	domain, err := lobby.New(len(calls), []lobby.Pool{{Rooms: 1, Seats: 2}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := bridge.New(domain, 1, len(calls), depth)
	if err != nil {
		t.Fatal(err)
	}
	origin := owner.Origin(0)
	for i := range calls {
		s, err := origin.Claim(lobby.Player(i + 1))
		if err != nil || !owner.Step(nil) {
			t.Fatal("claim", err)
		}
		if !origin.StepReady(func(d lobby.Decision) bool {
			if d.Session != s || d.Result != lobby.OK {
				t.Fatal(d)
			}
			calls[i] = roomCall{origin: origin, session: s}
			return true
		}) {
			t.Fatal("missing claim answer")
		}
	}
	return owner, origin
}

// Each history belongs to one stream on this peer connection.
// A session can replay the same decision on another stream.
type roomDelivery struct {
	id    uint32
	reply lobby.Decision
}

type roomWait struct {
	id uint32
	match.Pending
}

func (c *roomCall) wait() roomWait {
	return roomWait{c.stream.ID(), match.Pending{Session: c.session, Request: c.request}}
}

func (w roomWait) Step(d roomDelivery) roomWait {
	if w.id == d.id {
		w.Pending = w.Pending.Step(d.reply)
	}
	return w
}

func roomPeer(t *testing.T, rt *urex.Runtime) (net.Conn, func(uint32)) {
	t.Helper()
	peer := dialResident(t, listen(t, rt))
	for range 2 {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings {
			t.Fatal(f)
		}
	}
	peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	encoder := zh2.NewHpackEncoder(4096)
	fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/match/fill"}}
	send := func(id uint32) {
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, id, encoder.Encode(nil, fields))
	}
	return peer, send
}

func TestNativeAnswerCapacity(t *testing.T) {
	for _, mode := range []string{"held", "transfer", "reset", "shutdown"} {
		t.Run(mode, func(t *testing.T) { testRoomReplies(t, mode) })
	}
}

// Two players use separate sessions on one connection. Hold the first
// HEADERS ticket while both decisions arrive. With only one exchange,
// the first decision must move before the second request can enter.
func testRoomReplies(t *testing.T, mode string) {
	depth := 1
	if mode == "held" {
		depth = 2
	}
	var calls [2]roomCall
	owner, origin := roomSessions(t, calls[:], depth)

	var saved lobby.Decision
	var scratch [match.ReplySize]byte
	var blocked, disposed, returned int
	offer := func(d lobby.Decision) bool {
		c := &calls[0]
		if d.Session != c.session {
			c = &calls[1]
		}
		if d.Session != c.session || !d.Decided || d.Sequence != c.request.Sequence || d.Result != lobby.OK {
			t.Fatal(d)
		}
		if c.stream == (zh2.StreamRef{}) {
			disposed++
			return true
		}
		if !c.headers {
			if _, err := c.stream.SendHeaders(healthy, false); err == iox.ErrWouldBlock {
				blocked++
				return false
			} else if err != nil {
				t.Fatal(err)
			}
			c.headers = true
		}
		// SendData copies on admission. A refused offer keeps the decision.
		scratch = match.Reply(d)
		if _, err := c.stream.SendData(scratch[:], true); err == iox.ErrWouldBlock {
			blocked++
			return false
		} else if err != nil {
			t.Fatal(err)
		}
		return true
	}

	work, err := urex.NewDriver(urex.DriverOptions{
		Stop: func() {
			if saved.Decided {
				saved = lobby.Decision{}
				disposed++
			}
			origin.Stop()
		},
		Step: func(_ time.Time, stopping bool) urex.DriverState {
			if stopping {
				owner.Step(nil)
				origin.StepReady(func(d lobby.Decision) bool {
					t.Errorf("offered after stop: %+v", d)
					return true
				})
				done := origin.Settled()
				return urex.DriverState{Ready: !done, Retired: done}
			}
			if saved.Decided && returned > 0 && offer(saved) {
				saved = lobby.Decision{}
			}
			origin.StepReady(offer)
			return urex.DriverState{Ready: origin.Runnable()}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	table, err := match.New()
	if err != nil {
		t.Fatal(err)
	}
	var parent *zh2.Conn
	var activations, changes, transfers int
	core := zh2.Options{
		Commands: 1,
		OnReady:  func(c *zh2.Conn) { parent = c },
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			target, ok := route.Opening(fields)
			site, _ := target.Authority()
			if !ok || !end || target.Method() != "POST" || site != "localhost" || target.RawPath() != "/match/fill" {
				t.Fatal("unexpected opening")
			}
			// The fixture assigns a distinct established grant to each opening.
			c := &calls[activations]
			activations++
			c.stream = s
			c.publish(t, table, target.RawPath(), func() {
				first := &calls[0]
				if saved.Decided || !first.headers || !origin.Wake(first.session) {
					t.Fatal("missing parked answer")
				}
				// Taking the decision preserves its DATA suffix. Capacity
				// returns only after the offer callback has returned.
				if !origin.StepReady(func(d lobby.Decision) bool {
					saved = d
					transfers++
					return true
				}) || saved.Session != first.session {
					t.Fatal("wrong transfer")
				}
			})
			if !owner.Step(func(lobby.Change) { changes++ }) {
				t.Fatal("missing request")
			}
			_ = work.Wake()
		},
		OnReset: func(s zh2.StreamRef, _ uint32) {
			second := &calls[1]
			if s != second.stream || !origin.Wake(second.session) {
				t.Fatal("unexpected reset")
			}
			second.stream = zh2.StreamRef{}
			_ = work.Wake()
		},
		OnComplete: func(ticket zh2.Ticket) {
			r, ok := ticket.Observe()
			if !ok || !r.Done || !r.Released || ticket.Return() != nil {
				t.Fatal(r)
			}
			returned++
			if mode == "shutdown" {
				if r.Err != zh2.ErrClosed || r.WireWritten != 0 || r.Written != 0 {
					t.Errorf("interrupted HEADERS: %+v", r)
				}
				return
			}
			want := 0
			if returned%2 == 0 {
				want = match.ReplySize
			}
			if r.Err != nil || r.Written != want {
				t.Fatal(r)
			}
			origin.Recheck()
			_ = work.Wake()
		},
	}
	p := oneOutputRecord(t)
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Core: core, Policy: p, Check: p.Check}, func(bind urex.Middleware) urex.Handler {
		return urex.Apply(urex.NoopHandler{}, work.Middleware(), bind)
	})
	peer, send := roomPeer(t, rt)
	poll(t, rt, func() bool { return parent != nil })
	release := holdOutputRecord(t, rt, b, p, parent)
	for i := range calls {
		send(uint32(2*i + 1))
		poll(t, rt, func() bool { return activations == i+1 && !origin.Runnable() })
		// An identical pending request shares the existing answer.
		if fresh, err := origin.Publish(calls[i].session, calls[i].request); err != nil || fresh || owner.Step(nil) {
			t.Fatal("duplicate publication", fresh, err)
		}
	}
	if transfers != 2-depth || !calls[0].headers || calls[1].headers || returned != 0 || blocked != 2 || changes != 2 || !origin.Pending() {
		t.Fatalf("transfers=%d returns=%d blocked=%d changes=%d", transfers, returned, blocked, changes)
	}
	shutdown := func() {
		t.Helper()
		if err := rt.Shutdown(); err != nil {
			t.Fatal(err)
		}
		if !origin.Settled() || owner.Step(nil) || saved.Decided {
			t.Fatal("unfinished retirement")
		}
	}
	if mode == "shutdown" {
		release()
		shutdown()
		if disposed != 1 || returned != 1 {
			t.Fatalf("disposed=%d returned=%d", disposed, returned)
		}
		return
	}
	history := tempo.Both(calls[0].wait(), calls[1].wait())
	replies := 2
	if mode == "reset" {
		peerInput(t, peer, zh2.FrameRSTStream, 0, 3, []byte{0, 0, 0, byte(zh2.ErrCodeCancel)})
		poll(t, rt, func() bool { return disposed == 1 && !origin.Pending() })
		replies--
	}
	release()
	for i := range replies {
		id := uint32(2*i + 1)
		f := peerOutput(t, rt, peer)
		if f.Type != zh2.FrameHeaders || f.StreamID != id || f.Flags != zh2.FlagEndHeaders || string(f.Payload) != "\x88" {
			t.Fatal(f)
		}
		f = peerOutput(t, rt, peer)
		d, ok := match.ReadReply(f.Payload)
		if f.Type != zh2.FrameData || f.StreamID != id || f.Flags != zh2.FlagEndStream || !ok || d.Session != calls[i].session {
			t.Fatal(f, d)
		}
		history = history.Step(roomDelivery{f.StreamID, d})
	}
	got := history.Observe()
	if !got.Left.Decided || got.Right.Decided != (replies == 2) {
		t.Fatal(got)
	}
	poll(t, rt, func() bool { return returned == 2*replies })
	if origin.Pending() || saved.Decided || activations != 2 || owner.Step(nil) {
		t.Fatal("unsettled request")
	}
	shutdown()
}
