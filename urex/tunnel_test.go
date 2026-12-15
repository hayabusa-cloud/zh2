// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/zh2"
)

// An ordinary GET shares the connection window with a tunnel. Resetting
// the tunnel can withdraw a queued update, but cannot refund a frame that
// the transport has started writing.
func TestNativeTunnelSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		split bool
		spare int
	}{
		{"queued", false, 0},
		{"split-zero", true, 0},
		{"split-one", true, 1},
	} {
		for _, transport := range []string{"core", "urex"} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				tunnelSnapshot(t, transport == "urex", tc.split, tc.spare)
			})
		}
	}
}

func tunnelSnapshot(t *testing.T, native, split bool, spare int) {
	const frame = zh2.DefaultMaxFrameSize
	const body = "ok"
	var update, reply zh2.Ticket
	var reset, complete zh2.Result
	x := duplexExchange{pending: make(map[zh2.Ticket]int)}
	client, server := &x.client, &x.server
	opts := x.options(t, len(body))
	other := opts.OnComplete
	opts.OnComplete = func(ticket zh2.Ticket) {
		switch ticket {
		case update:
			reset, _ = ticket.Observe()
		case reply:
			complete, _ = ticket.Observe()
		default:
			other(ticket)
			return
		}
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	drive, open := x.start(t, native, opts)
	open("GET", "/snapshot")
	drive(func() bool { return x.opened })

	send := func(s zh2.StreamRef, data []byte, end bool) zh2.Ticket {
		t.Helper()
		ticket, err := s.SendData(data, end)
		if err != nil {
			t.Fatal(err)
		}
		return ticket
	}
	// Retain the peer's byte independently of the credit for the response.
	prime := zh2.DefaultInitialWindowSize - frame - spare
	x.pending[send(client.tunnel, []byte("v"), false)] = 1
	history := bytes.Repeat([]byte("p"), prime)
	x.pending[send(server.tunnel, history, false)] = prime
	drive(func() bool { return len(x.pending) == 0 && client.held == prime && server.held == 1 })

	message := bytes.Repeat([]byte("u"), frame+1)
	update = send(server.tunnel, message, false)
	reply = send(x.snapshot, []byte(body), true)
	charged := 0
	want := zh2.Result{Done: true, Released: true, Err: zh2.ErrStreamReset}
	if split {
		drive(func() bool {
			r, live := update.Observe()
			return !live || r.WireWritten > 0
		})
		if r, live := update.Observe(); !live || r != (zh2.Result{Released: true, Written: frame - 9, WireWritten: frame}) {
			t.Fatalf("first receipt %+v, live=%t", r, live)
		}
		charged = frame
		want.Written, want.WireWritten = frame, frame+9
	}
	if err := server.tunnel.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if split {
		inFlight := zh2.Result{Released: true, Written: frame - 9, WireWritten: frame, Err: zh2.ErrStreamReset}
		if r, live := update.Observe(); !live || r != inFlight {
			t.Fatalf("reset with frame outstanding %+v, live=%t", r, live)
		}
	}
	drive(func() bool { return client.reset && server.reset && !client.tunnel.Valid() && !server.tunnel.Valid() })
	// HEAD can finish even if there is no credit for DATA. Its response
	// follows both the reset and any eligible prefix of the older GET.
	open("HEAD", "/probe")
	drive(func() bool { return x.probe && len(x.pending) == 0 })
	if reset != want || client.held != prime+charged || string(server.loans[0].Bytes()) != "v" {
		t.Fatalf("update %+v, received %d tunnel bytes", reset, client.held)
	}
	// Tunnel loans precede any GET bytes. Check their contents after the
	// reset has freed the stream slot for the probe.
	var got []byte
	for _, loan := range client.loans {
		if len(got) >= client.held {
			break
		}
		got = append(got, loan.Bytes()...)
	}
	if !bytes.Equal(got, append(history, message[:charged]...)) {
		t.Fatal("retained tunnel bytes changed after reset")
	}
	if split {
		waiting := zh2.Result{Released: true, Written: spare, WireWritten: spare * 10}
		if r, live := reply.Observe(); !live || r != waiting || client.body != body[:spare] {
			t.Fatalf("snapshot before grant %+v, live=%t body=%q", r, live, client.body)
		}
		client.give(t, 0)
	}
	drive(func() bool { return complete.Done && len(client.body) == len(body) })
	wire := len(body) + 9
	if split && spare == 1 {
		wire += 9 // The grant splits the response into two frames.
	}
	if complete != (zh2.Result{Done: true, Released: true, Written: len(body), WireWritten: wire}) || client.body != body {
		t.Fatalf("snapshot %+v body=%q", complete, client.body)
	}
	client.core.Abort(nil)
	server.core.Abort(nil)
	drive(func() bool { return client.closed && server.closed })
	if client.core.Retired() || server.core.Retired() || string(server.loans[0].Bytes()) != "v" {
		t.Fatal("close lost a retained loan")
	}
	client.release(t)
	server.release(t)
	drive(func() bool { return client.core.Retired() && server.core.Retired() })
}
