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
	"weak"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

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
