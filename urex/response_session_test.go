// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"strconv"
	"testing"

	"code.hybscloud.com/cove"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/tempo"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

// In this application the final status and END_STREAM arrive together.
// The observation owns its scalar status after the header callback returns.
type statusEvent struct {
	stream zh2.StreamRef
	status int
	end    bool
}

type responseStatus struct {
	stream zh2.StreamRef
	status int
}

func (r responseStatus) Step(e statusEvent) responseStatus {
	if r.status == 0 && e.stream == r.stream && e.end && e.status >= 200 {
		r.status = e.status
	}
	return r
}

func (r responseStatus) Observe() int { return r.status }

func headRole(fields []zh2.Header) kont.Expr[int] {
	return sess.ExprSendThen(fields, sess.ExprRecvBind(sess.ExprCloseDone[int]))
}

type headCall struct {
	binding  *h2urex.Binding
	endpoint urex.Endpoint
	stream   zh2.StreamRef
	status   func() int
}

func (c *headCall) Dispatch(op kont.Operation) (kont.Resumed, error) {
	switch op := op.(type) {
	case sess.Send[[]zh2.Header]:
		stream, _, err := c.binding.Request(c.endpoint, op.Value, true)
		if err == nil {
			c.stream = stream
		}
		return struct{}{}, err
	case sess.Recv[int]:
		if status := c.status(); status != 0 {
			return status, nil
		}
		if !c.stream.Valid() {
			return nil, zh2.ErrStreamClosed
		}
		return nil, iox.ErrWouldBlock
	case sess.Close:
		return struct{}{}, nil // The local role ends. The HTTP/2 parent serves both roles.
	default:
		panic("unexpected HEAD session operation")
	}
}

func TestNativeResponseSessions(t *testing.T) {
	for _, left := range []int{0, 204, 404} {
		for _, right := range []int{0, 204, 404} {
			t.Run(strconv.Itoa(left)+"-"+strconv.Itoa(right), func(t *testing.T) {
				runResponseSessions(t, [2]int{left, right}, [2]int{1, 0})
			})
		}
	}
	t.Run("left-first", func(t *testing.T) { runResponseSessions(t, [2]int{204, 404}, [2]int{0, 1}) })
}

func runResponseSessions(t *testing.T, replies, order [2]int) {
	t.Helper()
	var binding *h2urex.Binding
	var endpoint urex.Endpoint
	var peers []zh2.StreamRef
	var history tempo.Product[responseStatus, responseStatus, statusEvent, int, int]
	var observed, returned int
	rt, b := native(t, zh2.Options{Streams: 2, Commands: 1,
		OnReady: func(c *zh2.Conn) {
			if c.Role() == zh2.ClientRole {
				endpoint, _ = binding.Endpoint(c)
			}
		},
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			if s.Connection().Role() == zh2.ServerRole {
				peers = append(peers, s)
				return
			}
			for _, h := range fields {
				if h.Name == ":status" {
					code, err := strconv.Atoi(h.Value)
					if err != nil {
						t.Fatal(err)
					}
					history = history.Step(statusEvent{s, code, end})
					observed++
				}
			}
		},
		OnComplete: func(ticket zh2.Ticket) {
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != nil {
				t.Fatalf("local command: %+v, live=%t", r, ok)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			returned++
		},
	})
	binding = b
	addr := listen(t, rt)
	if _, err := rt.Connect("tcp4", addr); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return endpoint != (urex.Endpoint{}) })

	calls := [2]headCall{
		{binding: b, endpoint: endpoint, status: func() int { return history.Observe().Left }},
		{binding: b, endpoint: endpoint, status: func() int { return history.Observe().Right }},
	}
	var waits [2]*kont.Suspension[int]
	for i, path := range []string{"/left", "/right"} {
		fields := []zh2.Header{{Name: ":method", Value: "HEAD"}, {Name: ":scheme", Value: "http"},
			{Name: ":authority", Value: addr}, {Name: ":path", Value: path}}
		_, send := takt.Step(headRole(fields))
		if i == 1 {
			if _, next, err := takt.Advance(&calls[i], send); next != send || err != iox.ErrWouldBlock {
				t.Fatalf("second send at capacity: same=%t err=%v", next == send, err)
			}
			poll(t, rt, func() bool { return returned == 1 })
		}
		var err error
		_, waits[i], err = takt.Advance(&calls[i], send)
		if err != nil || waits[i] == nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	history = tempo.Both(responseStatus{stream: calls[0].stream}, responseStatus{stream: calls[1].stream})
	poll(t, rt, func() bool { return len(peers) == 2 && returned == 2 })

	reply := func(i, status int, end bool) {
		t.Helper()
		before, tickets := observed, returned
		if _, err := peers[i].SendHeaders([]zh2.Header{{Name: ":status", Value: strconv.Itoa(status)}}, end); err != nil {
			t.Fatal(err)
		}
		poll(t, rt, func() bool { return observed == before+1 && returned == tickets+1 })
	}
	for i := range calls {
		reply(i, 103, false)
	}
	for _, i := range order {
		if replies[i] != 0 {
			reply(i, replies[i], true)
		}
	}

	permit := cove.ExprAtom(func(granted bool) bool { return granted })
	if got := history.Observe(); got.Left != replies[0] || got.Right != replies[1] {
		t.Fatalf("observed statuses (%d, %d), want %v", got.Left, got.Right, replies)
	}
	for i, want := range replies {
		if view, ok := cove.CheckSuspensionExpr(false, waits[i], permit); ok || view.Suspension != nil {
			t.Fatal("denied application wait was available for dispatch")
		}
		view, ok := cove.CheckSuspensionExpr(true, waits[i], permit)
		if !ok {
			t.Fatal("authorized wait refused")
		}
		if want == 0 {
			_, next, err := takt.AdvanceSuspension(&calls[i], view)
			if next.Suspension != waits[i] || err != iox.ErrWouldBlock {
				t.Fatalf("pending receive: same=%t err=%v", next.Suspension == waits[i], err)
			}
			want = 204
			reply(i, want, true)
			view, ok = cove.CheckSuspensionExpr(true, next.Suspension, permit)
			if !ok {
				t.Fatal("authorized retry refused")
			}
		}
		if calls[i].stream.Valid() {
			t.Fatal("expected the terminal HTTP/2 stream to be retired before application delivery")
		}
		_, closeRole, err := takt.AdvanceSuspension(&calls[i], view)
		if err != nil || closeRole.Suspension == nil {
			t.Fatalf("receive %d: %v", i, err)
		}
		status, next, err := takt.Advance(&calls[i], closeRole.Suspension)
		if err != nil || next != nil || status != want {
			t.Fatalf("role %d returned %d, want %d, err=%v", i, status, want, err)
		}
	}
}
