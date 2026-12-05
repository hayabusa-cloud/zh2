// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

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
