// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"testing"
	"time"
	"weak"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestInputAbortCause(t *testing.T) {
	// With a one-frame budget the same SETTINGS prefix can leave a live
	// PING suffix or close the parent with the same control result.
	settings := wire(zh2.FrameSettings, 0, 0, nil)
	input := append(settings, wire(zh2.FramePing, 0, 0, []byte("12345678"))...)
	for _, abort := range []bool{false, true} {
		c := core(t, zh2.ClientRole, zh2.Options{
			OnReady: func(c *zh2.Conn) {
				if abort {
					c.Abort(iox.ErrMore)
				}
			},
		})
		n, err := c.Input(input, 1)
		if n != len(settings) || err != iox.ErrMore || c.Closed() != abort {
			t.Fatalf("abort=%t n=%d err=%v closed=%t", abort, n, err, c.Closed())
		}
		if c.Closed() {
			if c.Err() != iox.ErrMore {
				t.Fatalf("close cause %v", c.Err())
			}
			continue
		}
		if m, err := c.Input(input[n:], 1); m != len(input)-n || err != nil {
			t.Fatalf("remaining input %d, %v", m, err)
		}
		c.Abort(nil)
	}
}

func TestOutputWrappedWouldBlock(t *testing.T) {
	blocked := fmt.Errorf("writer: %w", iox.ErrWouldBlock)
	closed := errors.New("binding closed")
	for _, tc := range []struct {
		name   string
		prefix int
		revoke bool
	}{
		{"empty", 0, false}, {"partial", 10, false},
		{"complete", 14, false}, {"revoked", 10, true},
		{"revoked without progress", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := core(t, zh2.ClientRole, zh2.Options{Streams: 2, Commands: 2})
			stream, first, err := c.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			sibling, _, err := c.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err := first.Return(); err != nil {
				t.Fatal(err)
			}
			ticket, err := stream.SendData([]byte("hello"), false)
			if err != nil {
				t.Fatal(err)
			}
			o, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if err := o.Accept(); err != nil {
				t.Fatal(err)
			}
			suffix := bytes.Clone(o.Bytes()[tc.prefix:])
			if tc.revoke {
				c.Revoke(closed)
				if err := o.Discard(); err != zh2.ErrInvalidTransition {
					t.Fatalf("discard before host release: %v", err)
				}
			}
			err = o.Advance(tc.prefix, blocked)
			r, ok := ticket.Observe()
			if !ok || r.WireWritten != tc.prefix || r.Written != max(0, tc.prefix-9) {
				t.Fatalf("prefix %d: %+v, observed=%t", tc.prefix, r, ok)
			}
			if tc.revoke {
				if err != closed || !r.Done || r.Err != closed {
					t.Fatalf("revocation: %+v, err=%v", r, err)
				}
				return
			}
			if len(suffix) != 0 {
				if !iox.IsWouldBlock(err) || r.Done || !bytes.Equal(o.Bytes(), suffix) {
					t.Fatalf("remaining bytes %x, result %+v, err=%v", o.Bytes(), r, err)
				}
				err = o.Advance(len(suffix), nil)
			}
			r, ok = ticket.Observe()
			if err != nil || !ok || !r.Done || r.Err != nil || r.Written != 5 || r.WireWritten != 14 || !sibling.Valid() {
				t.Fatalf("finished: %+v, err=%v, sibling live=%t", r, err, sibling.Valid())
			}
		})
	}
}

func TestReturnedTicketReleasesErrorOnReuse(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 1})
	// Drop the caller's strong references before checking what the reused core retains.
	ref := func() weak.Pointer[net.OpError] {
		_, ticket, err := c.Request(requestFields, true)
		if err != nil {
			t.Fatal(err)
		}
		cause := &net.OpError{Op: "write", Net: "tcp", Err: io.ErrClosedPipe}
		c.Abort(cause)
		if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != cause {
			t.Fatalf("ticket result = %+v, valid = %t", r, ok)
		}
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
		if c.Err() != cause {
			t.Fatal("returning the ticket changed the connection error")
		}
		return weak.Make(cause)
	}()
	if err := c.Reuse(zh2.ServerRole); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	if ref.Value() != nil {
		t.Error("reused connection retains a returned ticket's error")
	}
	runtime.KeepAlive(c)
}

func TestRetirementPreservesCloseObservation(t *testing.T) {
	first, second := errors.New("first close"), errors.New("second close")
	for _, role := range []zh2.Role{zh2.ServerRole, zh2.ClientRole} {
		var observed []error
		c, err := zh2.NewConn(role, zh2.Options{OnClose: func(c *zh2.Conn, cause error) {
			if !c.Closed() || c.Err() != cause {
				t.Fatalf("close observed on a different incarnation: %v, %v", c.Err(), cause)
			}
			observed = append(observed, cause)
		}})
		if err != nil {
			t.Fatal(err)
		}
		c.NotifyClosed()
		if len(observed) != 0 || !c.Retired() {
			t.Fatal("an unstarted connection owes no close observation")
		}
		for i, cause := range []error{first, second} {
			if err := c.Reuse(role); err != nil {
				t.Fatal(err)
			}
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				c.Revoke(cause)
			} else {
				c.Abort(cause)
			}
			if c.Retired() || c.Reuse(role) != zh2.ErrInvalidTransition || len(observed) != i {
				t.Fatalf("role %v, generation %d: reusable before close delivery", role, i)
			}
			c.Abort(nil)
			c.NotifyClosed()
			c.NotifyClosed()
			if !c.Retired() || len(observed) != i+1 || observed[i] != cause {
				t.Fatalf("role %v, generation %d: observed %v, retired %v", role, i, observed, c.Retired())
			}
		}
	}
}

func TestRetirementDuringStreamCallbacks(t *testing.T) {
	for _, event := range []string{"headers", "reset"} {
		t.Run(event, func(t *testing.T) {
			cause := errors.New("application stopped")
			calls := 0
			stop := func(s zh2.StreamRef) {
				calls++
				c := s.Connection()
				c.Abort(cause)
				if !c.Closed() || c.Retired() {
					t.Errorf("inside %s: closed=%t retired=%t", event, c.Closed(), c.Retired())
				}
			}
			opts := zh2.Options{}
			if event == "headers" {
				opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stop(s) }
			} else {
				opts.OnReset = func(s zh2.StreamRef, _ uint32) { stop(s) }
			}
			c := rawServer(t, opts)
			err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields))
			if event == "reset" {
				if err != nil {
					t.Fatal(err)
				}
				err = input(t, c, wire(zh2.FrameRSTStream, 0, 1, zh2.EncodeRSTStream(zh2.ErrCodeCancel)))
			}
			if calls != 1 || err != cause || !c.Retired() {
				t.Fatalf("after %s: calls=%d err=%v retired=%t", event, calls, err, c.Retired())
			}
		})
	}
}

func TestRetirementAfterNestedReset(t *testing.T) {
	for _, target := range []string{"same stream", "sibling stream"} {
		t.Run(target, func(t *testing.T) {
			var first zh2.StreamRef
			var resets int
			c := rawServer(t, zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					if s.ID() == 1 {
						first = s
						return
					}
					toReset := s
					if target == "sibling stream" {
						toReset = first
					}
					if err := toReset.Reset(zh2.ErrCodeCancel); err != nil {
						t.Fatal(err)
					}
					if resets != 1 || s.Connection().Retired() {
						t.Error("the header callback still holds its stream after OnReset returns")
					}
				},
				OnReset: func(s zh2.StreamRef, _ uint32) {
					resets++
					s.Connection().Abort(zh2.ErrClosed)
				},
			})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			err := input(t, c, fieldsWire(3, zh2.FlagEndHeaders, requestFields))
			if err != zh2.ErrClosed || resets != 1 || !c.Retired() {
				t.Fatalf("after both callbacks: resets=%d err=%v retired=%t", resets, err, c.Retired())
			}
		})
	}
}

func TestStreamCommandAfterRevocation(t *testing.T) {
	var current zh2.StreamRef
	c := rawServer(t, zh2.Options{Streams: 1, Commands: 1,
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { current = s },
	})
	stale := func(s zh2.StreamRef) {
		t.Helper()
		if s.Valid() || s.Tunnel() || s.Reset(zh2.ErrCodeCancel) != zh2.ErrStale {
			t.Fatal("revoked stream is usable")
		}
		if _, err := s.SendHeaders(nil, false); err != zh2.ErrStale {
			t.Fatalf("SendHeaders = %v", err)
		}
		if _, err := s.SendData(nil, false); err != zh2.ErrStale {
			t.Fatalf("SendData = %v", err)
		}
		if ticket, err := s.SendConnectResponse("200", false); err != zh2.ErrStale || ticket != (zh2.Ticket{}) {
			t.Fatalf("SendConnectResponse on stale stream %d = %v", s.ID(), err)
		}
	}
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	old := current
	if _, err := old.SendConnectResponse("200", false); err != zh2.ErrInvalidTransition {
		t.Fatalf("live ordinary request = %v", err)
	}
	if err := old.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	connect := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: "example.org:443"}}
	if err := input(t, c, fieldsWire(3, zh2.FlagEndHeaders, connect)); err != nil {
		t.Fatal(err)
	}
	stale(old)
	ticket, err := current.SendConnectResponse("200", false)
	if err != nil || !current.Tunnel() {
		t.Fatalf("tunnel admission = %v", err)
	}
	c.Revoke(zh2.ErrDeadline)
	stale(current)
	c.Abort(nil)
	stale(current)
	if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zh2.ErrDeadline {
		t.Fatalf("revoked response = %+v, live=%t", r, ok)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	if err := c.Reuse(zh2.ServerRole); err != nil {
		t.Fatal(err)
	}
	stale(current)
}

func TestPreRevokedAbortWake(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		streams, resets, wakes int
	}{
		{"empty", 0, 0, 0},
		{"open", 1, 0, 1},
		{"pending reset", 1, 1, 0},
		{"open sibling", 2, 1, 1},
		{"two resets", 2, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wakes := 0
			var refs []zh2.StreamRef
			c := rawServer(t, zh2.Options{
				Wake:      func() { wakes++ },
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { refs = append(refs, s) },
			})
			for i := range tc.streams {
				if err := input(t, c, fieldsWire(uint32(2*i+1), zh2.FlagEndHeaders, requestFields)); err != nil {
					t.Fatal(err)
				}
			}
			for _, s := range refs[:tc.resets] {
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			wakes = 0
			c.Revoke(zh2.ErrDeadline)
			if wakes != 0 {
				t.Fatal("Revoke invoked Wake")
			}
			c.Abort(nil)
			c.Abort(nil)
			if wakes != tc.wakes || !c.Retired() || c.Err() != zh2.ErrDeadline {
				t.Fatalf("wakes=%d, retired=%t, cause=%v", wakes, c.Retired(), c.Err())
			}
		})
	}
}

func TestRevokedRequestWake(t *testing.T) {
	for _, tc := range []struct {
		name     string
		signaled bool
		retry    bool
		want     int
	}{
		{"parked", false, false, 1},
		{"already signaled", true, false, 0},
		{"parked again", true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wakes := 0
			c := core(t, zh2.ClientRole, zh2.Options{Wake: func() { wakes++ }})
			peerLimit(t, c, 0)
			outputs(t, c)
			park := func() {
				t.Helper()
				s, ticket, err := c.Request(requestFields, true)
				if err != iox.ErrWouldBlock || s != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
					t.Fatalf("request at zero limit: stream=%d ticket=%v err=%v", s.ID(), ticket, err)
				}
			}
			wakes = 0
			park()
			park()
			if wakes != 0 {
				t.Fatal("refusal scheduled its own retry")
			}
			if tc.signaled {
				peerLimit(t, c, 0)
				if wakes == 0 {
					t.Fatal("missing settings wake")
				}
				wakes = 0
				if tc.retry {
					park()
				}
			}
			c.Revoke(zh2.ErrDeadline)
			if wakes != 0 || c.Retired() != (tc.want == 0) {
				t.Errorf("before Abort: wakes=%d retired=%t", wakes, c.Retired())
			}
			if tc.want != 0 && c.Reuse(zh2.ClientRole) != zh2.ErrInvalidTransition {
				t.Fatal("reuse lost a pending wake")
			}
			c.Abort(nil)
			c.Abort(nil)
			if wakes != tc.want || !c.Retired() || c.Err() != zh2.ErrDeadline {
				t.Fatalf("wakes=%d retired=%t cause=%v", wakes, c.Retired(), c.Err())
			}
		})
	}
}

func TestTerminalRequestRejectionNeedsNoWake(t *testing.T) {
	for _, role := range []zh2.Role{zh2.ServerRole, zh2.ClientRole} {
		wakes := 0
		c := core(t, role, zh2.Options{Wake: func() { wakes++ }})
		if wakes != 1 {
			t.Fatalf("Start: wakes=%d", wakes)
		}
		want := zh2.ErrRole
		if role == zh2.ClientRole {
			if err := c.Drain(time.Time{}); err != nil {
				t.Fatal(err)
			}
			want = zh2.ErrDraining
		}
		wakes = 0
		if _, _, err := c.Request(requestFields, true); err != want {
			t.Fatalf("got %v, want %v", err, want)
		}
		c.Revoke(nil)
		c.Abort(nil)
		if wakes != 0 || !c.Retired() {
			t.Fatalf("after %v: wakes=%d retired=%t", want, wakes, c.Retired())
		}
	}
}

func TestRequestWakeOnGuardRefusal(t *testing.T) {
	for _, cause := range []error{fmt.Errorf("busy: %w", iox.ErrWouldBlock), zh2.ErrDeadline} {
		wakes, closes := 0, 0
		c := core(t, zh2.ClientRole, zh2.Options{
			Check:   func(zh2.Event) error { return cause },
			Wake:    func() { wakes++ },
			OnClose: func(*zh2.Conn, error) { closes++ },
		})
		wakes = 0
		if _, _, err := c.Request(requestFields, true); err != cause {
			t.Fatalf("guard error changed: %v", err)
		}
		c.Revoke(nil)
		c.NotifyClosed()
		if wakes != 0 || closes != 1 || c.Retired() {
			t.Fatal("close notification consumed the request wake")
		}
		c.Abort(nil)
		c.NotifyClosed()
		if wakes != 1 || closes != 1 || !c.Retired() {
			t.Fatalf("wakes=%d closes=%d retired=%t", wakes, closes, c.Retired())
		}
	}
}

func TestRequestWakeAtLocalCapacity(t *testing.T) {
	for _, pool := range []string{"commands", "streams"} {
		t.Run(pool, func(t *testing.T) {
			wakes := 0
			c := core(t, zh2.ClientRole, zh2.Options{
				Streams: 1, Commands: 1, Wake: func() { wakes++ },
			})
			peerLimit(t, c, 2)
			s, ticket, err := c.Request(requestFields, true)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if pool == "commands" {
				// Keep the completed ticket after the stream retires.
				final := fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{{Name: ":status", Value: "204"}})
				if err := input(t, c, final); err != nil {
					t.Fatal(err)
				}
			} else {
				// Only the unsent reset still occupies the stream slot.
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
			wakes = 0
			c.Revoke(nil)
			c.Abort(nil)
			if wakes != 1 {
				t.Fatalf("wakes=%d", wakes)
			}
			if pool == "commands" {
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			}
			if !c.Retired() {
				t.Fatal("connection still held")
			}
		})
	}
}

func TestRequestWakeAllocations(t *testing.T) {
	busy := fmt.Errorf("busy: %w", iox.ErrWouldBlock)
	for _, wake := range []func(){nil, func() {}} {
		c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{
			Wake: wake, Check: func(zh2.Event) error { return busy },
		})
		if err != nil {
			t.Fatal(err)
		}
		checkProvisionedAllocations(t, func() error {
			if err := c.Start(); err != nil {
				return err
			}
			if _, _, err := c.Request(requestFields, true); err != busy {
				t.Fatal(err)
			}
			c.Revoke(nil)
			if c.Retired() != (wake == nil) {
				t.Fatal("wrong retirement state before Abort")
			}
			c.Abort(nil)
			return c.Reuse(zh2.ClientRole)
		})
	}
}

func TestAbortWithDeferredStreamCredit(t *testing.T) {
	var wakes, received int
	c := rawServer(t, zh2.Options{
		Streams: 1,
		Wake:    func() { wakes++ },
		OnData: func(s zh2.StreamRef, _ zh2.DataChunk, _ bool) {
			received++
			if received == 3 {
				s.Connection().Abort(zh2.ErrDeadline)
			}
		},
	})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	data := wire(zh2.FrameData, 0, 1, []byte("x"))
	update := func(id uint32, pending int) {
		t.Helper()
		out := borrowScheduledFrame(t, c, zh2.FrameWindowUpdate, id, 1)
		if err := out.AcceptAfterInput(pending); err != nil {
			t.Fatal(err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := input(t, c, data); err != nil {
		t.Fatal(err)
	}
	update(0, 0)
	update(1, 2*len(data))
	if err := input(t, c, data); err != nil {
		t.Fatal(err)
	}
	update(0, len(data))
	// The last queued frame releases both deferred grants. Its callback
	// also closes the parent, so the unsent stream credit needs no turn.
	wakes = 0
	if err := input(t, c, data); err != zh2.ErrDeadline || wakes != 1 || !c.Retired() {
		t.Fatalf("after abort: err=%v wakes=%d retired=%t", err, wakes, c.Retired())
	}
}

func TestCoreSettledAbortDoesNotWake(t *testing.T) {
	for _, revoke := range []bool{false, true} {
		name := "abort"
		if revoke {
			name = "revoke-then-abort"
		}
		t.Run(name, func(t *testing.T) {
			var stream zh2.StreamRef
			var loan zh2.DataLoan
			wakes := 0
			c := rawServer(t, zh2.Options{Wake: func() { wakes++ }, OnData: func(s zh2.StreamRef, d zh2.DataChunk, _ bool) {
				stream = s
				var err error
				loan, err = d.Retain()
				if err != nil {
					t.Fatal(err)
				}
			}})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("held"))); err != nil {
				t.Fatal(err)
			}
			head, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			o, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			body, err := stream.SendData([]byte("queued"), true)
			if err != nil {
				t.Fatal(err)
			}
			wakes = 0
			if revoke {
				c.Revoke(zh2.ErrClosed)
				if wakes != 0 {
					t.Fatal("Revoke invoked Wake")
				}
			}
			c.Abort(zh2.ErrClosed)
			if result, _ := body.Observe(); !result.Done || result.Err != zh2.ErrClosed || wakes == 0 {
				t.Fatalf("eligible command not settled: %+v, wakes=%d", result, wakes)
			}
			if result, _ := head.Observe(); result.Done {
				t.Fatal("outstanding output completed before feedback")
			}
			wakes = 0
			for range 4 {
				c.Abort(nil)
			}
			if wakes != 0 || c.Retired() || string(loan.Bytes()) != "held" {
				t.Fatalf("settled abort changed residuals or woke: wakes=%d", wakes)
			}
			if err := o.Advance(0, zh2.ErrClosed); err != zh2.ErrClosed || wakes == 0 {
				t.Fatalf("terminal feedback lost its wake: err=%v wakes=%d", err, wakes)
			}
			for _, ticket := range []zh2.Ticket{head, body} {
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			}
			wakes = 0
			if err := loan.Return(); err != nil || wakes == 0 || !c.Retired() {
				t.Fatalf("loan return did not finish retirement: err=%v wakes=%d", err, wakes)
			}
		})
	}
}

func TestConnSettingsPreservesZeroStreamLimit(t *testing.T) {
	s := zh2.ServerSettings()
	s.MaxConcurrentStreams = 0
	settings, err := zh2.ParseSettings(zh2.EncodeSettings(s.ToSettings()))
	if err != nil {
		t.Fatal(err)
	}
	peer := zh2.DefaultConnSettings()
	if err := peer.ApplySettings(settings); err != nil {
		t.Fatal(err)
	}
	if peer.MaxConcurrentStreams != 0 {
		t.Fatalf("zero limit was omitted: peer limit=%d", peer.MaxConcurrentStreams)
	}
}

func TestRetirementAfterMixedReturns(t *testing.T) {
	for _, last := range []string{"ticket", "loan"} {
		t.Run(last, func(t *testing.T) {
			var stream zh2.StreamRef
			var loan zh2.DataLoan
			c := rawServer(t, zh2.Options{Commands: 1, Loans: 1, OnData: func(s zh2.StreamRef, d zh2.DataChunk, _ bool) {
				var err error
				stream = s
				loan, err = d.Retain()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := d.Retain(); err != zh2.ErrStale {
					t.Fatalf("second retain returned %v", err)
				}
			}})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("held"))); err != nil {
				t.Fatal(err)
			}
			ticket, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			if err := ticket.Return(); err != iox.ErrWouldBlock {
				t.Fatalf("unfinished ticket return = %v", err)
			}
			if _, err := stream.SendData([]byte("full"), false); err != iox.ErrWouldBlock {
				t.Fatalf("admission at capacity = %v", err)
			}
			c.Abort(zh2.ErrClosed)
			first, second := loan.Return, ticket.Return
			if last == "loan" {
				first, second = ticket.Return, loan.Return
			}
			if err := first(); err != nil || c.Retired() {
				t.Fatalf("first return = %v, retired = %t", err, c.Retired())
			}
			if err := first(); err != zh2.ErrStale || c.Retired() {
				t.Fatalf("duplicate return = %v, retired = %t", err, c.Retired())
			}
			if err := second(); err != nil || !c.Retired() {
				t.Fatalf("last return = %v, retired = %t", err, c.Retired())
			}
			if err := c.Reuse(zh2.ServerRole); err != nil {
				t.Fatal(err)
			}
			if ticket.Return() != zh2.ErrStale || loan.Return() != zh2.ErrStale || !c.Retired() {
				t.Fatal("old handles affected the next incarnation")
			}
		})
	}
}

func TestAbortDuringCompletionSettlesRemainingTickets(t *testing.T) {
	var c *zh2.Conn
	var tickets [3]zh2.Ticket
	callbacks := make(map[zh2.Ticket]int)
	cause := errors.New("owner stopped")
	c = core(t, zh2.ClientRole, zh2.Options{Streams: 3, Commands: 3, OnComplete: func(ticket zh2.Ticket) {
		callbacks[ticket]++
		if len(callbacks) != 1 || callbacks[ticket] != 1 {
			return
		}
		c.Abort(zh2.ErrClosed)
		for _, sibling := range tickets {
			if r, ok := sibling.Observe(); !ok || !r.Done || r.Err != cause {
				t.Fatalf("nested Abort returned before sibling settled: %+v, live=%t", r, ok)
			}
		}
	}})
	for i := range tickets {
		var err error
		_, tickets[i], err = c.Request(requestFields, true)
		if err != nil {
			t.Fatal(err)
		}
	}
	c.Revoke(cause)
	c.Abort(nil)
	c.Abort(nil)
	if len(callbacks) != len(tickets) || c.Retired() {
		t.Fatalf("callbacks = %v, retired = %t", len(callbacks), c.Retired())
	}
	for i, ticket := range tickets {
		if callbacks[ticket] != 1 || ticket.Return() != nil {
			t.Fatalf("unexpected completion or return for ticket %d", i)
		}
	}
	if !c.Retired() {
		t.Fatal("all tickets returned")
	}
}

func TestNestedAbortWithBorrowedOutput(t *testing.T) {
	var c *zh2.Conn
	var opening, exposed zh2.Ticket
	var pending [3]zh2.Ticket
	var seen, wakes int
	cause := errors.New("owner stopped")
	c = core(t, zh2.ClientRole, zh2.Options{
		Streams: 1, Commands: len(pending) + 1,
		Wake: func() { wakes++ },
		OnComplete: func(ticket zh2.Ticket) {
			if ticket == opening || ticket == exposed {
				return
			}
			r, ok := ticket.Observe()
			if seen == len(pending) || ticket != pending[seen] || !ok || !r.Done || r.Err != cause {
				t.Fatalf("completion %d: %+v, live=%t", seen, r, ok)
			}
			seen++
			depth := seen
			if depth < len(pending) {
				if next, ok := pending[depth].Observe(); !ok || next.Done {
					t.Fatal("next ticket settled before its turn")
				}
			}
			c.Abort(zh2.ErrClosed)
			c.Abort(nil)
			if seen != len(pending) || wakes != len(pending)-depth {
				t.Fatalf("return at depth %d: completions=%d wakes=%d", depth, seen, wakes)
			}
		},
	})
	s, opening, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	// Keep the opening ticket until DATA occupies slot 1, then queue work on both sides.
	exposed, err = s.SendData([]byte("body"), false)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if ready, err := out.Ready(); err != nil || !ready {
		t.Fatalf("ready=%t err=%v", ready, err)
	}
	if err := out.Accept(); err != nil {
		t.Fatal(err)
	}
	if err := out.Advance(10, iox.ErrWouldBlock); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	if err := opening.Return(); err != nil {
		t.Fatal(err)
	}
	for i := range pending {
		if pending[i], err = s.SendData(nil, false); err != nil {
			t.Fatal(err)
		}
	}
	wakes = 0
	c.Abort(cause)
	c.Abort(nil)
	if seen != len(pending) || wakes != len(pending) {
		t.Fatalf("completions=%d wakes=%d", seen, wakes)
	}
	for _, ticket := range pending {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	if r, ok := exposed.Observe(); !ok || r.Done || r.Written != 1 || r.WireWritten != 10 || string(out.Bytes()) != "ody" {
		t.Fatalf("during abort: %+v, remaining=%q", r, out.Bytes())
	}
	if err := out.Advance(1, nil); err != cause {
		t.Fatalf("release: %v", err)
	}
	if r, ok := exposed.Observe(); !ok || !r.Done || r.Err != cause || r.Written != 2 || r.WireWritten != 11 {
		t.Fatalf("after release: %+v", r)
	}
	if err := exposed.Return(); err != nil || !c.Retired() {
		t.Fatalf("return: %v, retired=%t", err, c.Retired())
	}
}

// Stop the transport with one accepted HEADERS write awaiting its receipt.
func provisionRevocation(t testing.TB, commands int) func() error {
	t.Helper()
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{
		Streams: 1, Commands: commands, CommandBytes: 256, Loans: 1,
		HeaderFields: 8, HeaderBytes: 256, HeaderBlockBytes: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	return func() error {
		if err := c.Start(); err != nil {
			return err
		}
		_, ticket, err := c.Request(requestFields, true)
		if err != nil {
			return err
		}
		// Send the client preface and SETTINGS before the opening HEADERS.
		for range 2 {
			out, err := c.NextOutput()
			if err != nil {
				return err
			}
			if err := acceptOpening(out, 0); err != nil {
				return err
			}
			if err := out.Advance(len(out.Bytes()), nil); err != nil {
				return err
			}
		}
		out, err := c.NextOutput()
		if err != nil {
			return err
		}
		if err := acceptOpening(out, 0); err != nil {
			return err
		}
		c.Revoke(zh2.ErrDeadline)
		c.Abort(nil)
		if r, ok := ticket.Observe(); !ok || r.Done {
			t.Fatal("borrowed ticket lost before receipt")
		}
		if err := out.Advance(1, nil); err != zh2.ErrDeadline {
			t.Fatalf("late feedback = %v", err)
		}
		if r, ok := ticket.Observe(); !ok || !r.Done || r.WireWritten != 1 || r.Err != zh2.ErrDeadline {
			t.Fatalf("late receipt = %+v, live=%t", r, ok)
		}
		if err := ticket.Return(); err != nil {
			return err
		}
		return c.Reuse(zh2.ClientRole)
	}
}

func TestCoreRevocationAllocations(t *testing.T) {
	checkProvisionedAllocations(t, provisionRevocation(t, 65))
}

func BenchmarkCoreRevocation(b *testing.B) {
	for _, n := range []int{16, 4096, 65535} {
		b.Run(fmt.Sprintf("slots=%d", n), func(b *testing.B) {
			run := provisionRevocation(b, n)
			b.ReportAllocs()
			for b.Loop() {
				if err := run(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func provisionAbort(t testing.TB, count int, nested bool) func() error {
	t.Helper()
	var c *zh2.Conn
	var err error
	c, err = zh2.NewConn(zh2.ClientRole, zh2.Options{
		Streams: 1, Commands: count, CommandBytes: 256, Loans: 1,
		OnComplete: func(ticket zh2.Ticket) {
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if nested {
				c.Abort(zh2.ErrClosed)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return func() error {
		if err := c.Start(); err != nil {
			return err
		}
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			return err
		}
		for i := 1; i < count; i++ {
			if _, err := s.SendData(nil, false); err != nil {
				return err
			}
		}
		c.Abort(nil)
		return c.Reuse(zh2.ClientRole)
	}
}

func TestCoreAbortAllocations(t *testing.T) {
	checkProvisionedAllocations(t, provisionAbort(t, 16, true))
}

func BenchmarkCoreAbort(b *testing.B) {
	for _, n := range []int{16, 256, 1024} {
		for _, mode := range []string{"flat", "nested"} {
			b.Run(fmt.Sprintf("slots=%d/%s", n, mode), func(b *testing.B) {
				run := provisionAbort(b, n, mode == "nested")
				b.ReportAllocs()
				for b.Loop() {
					if err := run(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
