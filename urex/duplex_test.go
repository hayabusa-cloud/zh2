// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

// Each peer holds the other sender's connection credit across a tunnel reset.
// Its own completed DATA commands decide when to return a retained grant.
type duplexPeer struct {
	core                 *zh2.Conn
	tunnel               zh2.StreamRef
	reset, closed        bool
	loans                []zh2.DataLoan
	held                 int
	body                 string
	bodyStart            int
	parts                []string // one SendData per part
	writes               []zh2.Ticket
	completed            int
	confirmed, releaseAt int // payload bytes in completed tickets
	wire                 int // confirmed bytes including DATA frame headers
}

func (p *duplexPeer) give(t *testing.T, i int) {
	t.Helper()
	loan := p.loans[i]
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	if loan.Bytes() != nil {
		t.Fatal("returned loan still readable")
	}
	p.loans[i] = zh2.DataLoan{}
}

func (p *duplexPeer) release(t *testing.T) {
	t.Helper()
	for i, loan := range p.loans {
		if loan != (zh2.DataLoan{}) {
			p.give(t, i)
		}
	}
}

func (p *duplexPeer) send(t *testing.T, s zh2.StreamRef) {
	t.Helper()
	for i, part := range p.parts {
		ticket, err := s.SendData([]byte(part), i+1 == len(p.parts))
		if err != nil {
			t.Fatal(err)
		}
		p.writes = append(p.writes, ticket)
	}
}

// The client releases after both upload bytes and the server after its first
// reply byte. A single byte of response credit can therefore unblock both.
func TestNativeDuplexCredit(t *testing.T) {
	for _, tc := range []struct {
		name          string
		upload, reply int
		late          zh2.Role // receiver returning one more byte when stalled
	}{
		{"both-wait", 0, 0, zh2.ClientRole},
		{"one-upload-then-reply", 1, 0, zh2.ClientRole},
		{"one-upload-then-upload", 1, 0, zh2.ServerRole},
		{"one-reply", 0, 1, 0},
		{"two-upload", 2, 0, 0},
	} {
		for _, transport := range []string{"core", "urex"} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				duplexCredit(t, transport == "urex", tc.upload, tc.reply, tc.late)
			})
		}
	}
}

// Both peers start with one byte. An early return needs at least one
// completed byte of the sender's own body. A late return needs both.
// Each policy pair runs the same four choices of DATA command boundaries.
func TestNativeDuplexTickets(t *testing.T) {
	for _, policy := range []struct {
		name                     string
		clientEarly, serverEarly bool
	}{
		{"both-early", true, true},
		{"client-early", true, false},
		{"server-early", false, true},
		{"both-late", false, false},
	} {
		for _, layout := range []struct {
			name                    string
			splitUpload, splitReply bool
		}{
			{"both-whole", false, false},
			{"split-upload", true, false},
			{"split-reply", false, true},
			{"split-both", true, true},
		} {
			for _, transport := range []string{"core", "urex"} {
				t.Run(transport+"/"+layout.name+"/"+policy.name, func(t *testing.T) {
					x := duplexExchange{pending: make(map[zh2.Ticket]int)}
					client, server := &x.client, &x.server
					client.parts, server.parts = []string{"ab"}, []string{"OK"}
					if layout.splitUpload {
						client.parts = []string{"a", "b"}
					}
					if layout.splitReply {
						server.parts = []string{"O", "K"}
					}
					client.releaseAt, server.releaseAt = 2, 2
					if policy.clientEarly {
						client.releaseAt = 1
					}
					if policy.serverEarly {
						server.releaseAt = 1
					}
					// Only a split on an early sender can trigger the first return.
					var late *duplexPeer
					if !(policy.clientEarly && layout.splitUpload || policy.serverEarly && layout.splitReply) {
						late = server
					}
					x.exchange(t, transport == "urex", "ab", "OK", "rr", late)
				})
			}
		}
	}
}

// Each command carries at most two bytes. The server returns credit after
// one completed reply byte. The client needs two completed upload bytes.
// Four tickets force both to start with two bytes. Five suffice if the
// reply starts with one. Shortening both first commands takes six tickets.
func TestNativeDuplexCommandLimits(t *testing.T) {
	for _, tc := range []struct {
		name          string
		upload, reply []string
		stall         bool
	}{
		{"four", []string{"ab", "cd"}, []string{"OK", "AY"}, true},
		{"five-upload", []string{"a", "bc", "d"}, []string{"OK", "AY"}, true},
		{"five-reply", []string{"ab", "cd"}, []string{"O", "KA", "Y"}, false},
		{"six", []string{"a", "bc", "d"}, []string{"O", "KA", "Y"}, false},
	} {
		for _, transport := range []string{"core", "urex"} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				x := duplexExchange{pending: make(map[zh2.Ticket]int)}
				x.client.parts, x.server.parts = tc.upload, tc.reply
				x.client.releaseAt, x.server.releaseAt = 2, 1
				var late *duplexPeer
				if tc.stall {
					late = &x.client
				}
				x.exchange(t, transport == "urex", "abcd", "OKAY", "rrr", late)
			})
		}
	}
}

// Initially each side has one byte, even when the first ticket needs two.
func (x *duplexExchange) exchange(t *testing.T, native bool, upload, reply, grant string, late *duplexPeer) {
	t.Helper()
	client, server := &x.client, &x.server
	drive, open := x.start(t, native, x.options(t, len(upload)))
	x.holdWindows(t, drive, grant)
	client.send(t, open("POST", "/upload"))
	client.give(t, 0)
	server.give(t, 0)
	if late != nil {
		drive(func() bool { return client.body == reply[:1] && server.body == upload[:1] })
		open("HEAD", "/probe")
		drive(func() bool { return x.probe && len(x.pending) == 0 })
		client.checkWaiting(t, grant)
		server.checkWaiting(t, grant)
		late.give(t, 1) // Supply the extra byte only after checking the stalled tickets.
	}
	x.finish(t, drive, upload, reply)
}

// The other stream made a round trip. Here the first frame is confirmed,
// but neither peer has returned the loan that would fund the second byte.
func (p *duplexPeer) checkWaiting(t *testing.T, grant string) {
	t.Helper()
	want := zh2.Result{Released: true}
	completed := 1
	if len(p.parts[0]) == 2 {
		completed = 0
		want.Written, want.WireWritten = 1, 10
	}
	r, live := p.writes[completed].Observe()
	if !live || r != want || p.completed != completed || string(p.loans[2].Bytes()) != grant {
		t.Fatalf("waiting ticket %+v, live=%t callbacks=%d", r, live, p.completed)
	}
}

type duplexExchange struct {
	client, server duplexPeer
	pending        map[zh2.Ticket]int // expected DATA bytes on setup and probe commands
	snapshot       zh2.StreamRef
	opened, probe  bool
}

func (x *duplexExchange) options(t *testing.T, bodyBytes int) zh2.Options {
	peers := [...]*duplexPeer{zh2.ClientRole: &x.client, zh2.ServerRole: &x.server}
	// Seven retained tunnel frames and at most one new frame per body byte.
	opts := zh2.Options{EnableConnect: true, Streams: 2, Commands: 6, CommandBytes: zh2.DefaultInitialWindowSize, Loans: 7 + bodyBytes}
	opts.OnReady = func(c *zh2.Conn) { peers[c.Role()].core = c }
	opts.OnClose = func(c *zh2.Conn, _ error) {
		p := peers[c.Role()]
		if p.closed {
			t.Fatal("duplicate close")
		}
		p.closed = true
	}
	opts.OnReset = func(s zh2.StreamRef, code uint32) {
		p := peers[s.Connection().Role()]
		if p.reset || s != p.tunnel || code != zh2.ErrCodeCancel {
			t.Fatalf("unexpected reset stream=%d code=%d", s.ID(), code)
		}
		p.reset = true
	}
	serve := route.Handler(func(s zh2.StreamRef, target route.Target, end bool) {
		switch target.RawPath() {
		case "/room":
			x.server.tunnel = s
			if _, err := s.SendConnectResponse("200", false); err != nil {
				t.Fatal(err)
			}
		case "/upload", "/snapshot":
			if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
				t.Fatal(err)
			}
			if target.RawPath() == "/snapshot" {
				x.snapshot = s
			} else {
				// The response does not depend on the request body.
				x.server.send(t, s)
			}
		case "/probe":
			ticket, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true)
			if err != nil {
				t.Fatal(err)
			}
			x.pending[ticket] = 0
		default:
			t.Fatal("unexpected opening")
		}
	})
	opts.OnHeaders = serve.Wrap(func(s zh2.StreamRef, fields []zh2.Header, end bool) {
		switch s.ID() {
		case 1:
			if !s.Tunnel() {
				t.Fatal("CONNECT refused")
			}
		case 3:
			x.opened = !end && fields[0].Value == "200"
		case 5:
			x.probe = end && fields[0].Value == "204"
		default:
			t.Fatalf("unexpected response stream=%d", s.ID())
		}
	})
	opts.OnData = func(s zh2.StreamRef, d zh2.DataChunk, end bool) {
		p := peers[s.Connection().Role()]
		loan, err := d.Retain()
		if err != nil {
			t.Fatal(err)
		}
		p.loans = append(p.loans, loan)
		if s == p.tunnel {
			if end || p.reset {
				t.Fatal("unexpected tunnel end or DATA after reset")
			}
			p.held += len(loan.Bytes())
			return
		}
		p.body += string(loan.Bytes())
		if s.ID() != 3 || len(loan.Bytes()) == 0 || len(p.body) > bodyBytes || end != (len(p.body) == bodyBytes) {
			t.Fatalf("DATA stream=%d body=%q end=%v", s.ID(), p.body, end)
		}
	}
	opts.OnComplete = func(ticket zh2.Ticket) {
		r, ok := ticket.Observe()
		if !ok || !r.Done || !r.Released || r.Err != nil {
			t.Fatalf("completion %+v", r)
		}
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
		if _, live := ticket.Observe(); live {
			t.Fatal("returned ticket still observable")
		}
		if size, ok := x.pending[ticket]; ok {
			if r.Written != size {
				t.Fatalf("command wrote %d of %d bytes", r.Written, size)
			}
			delete(x.pending, ticket)
			return
		}
		if r.Written == 0 {
			return // HEADERS
		}
		for _, p := range peers {
			if p.completed < len(p.writes) && ticket == p.writes[p.completed] {
				// Two bytes may span two frames when only one byte fits at first.
				n := len(p.parts[p.completed])
				wireOK := r.WireWritten == n+9 || n == 2 && r.WireWritten == 20
				if r.Written != n || !wireOK {
					t.Fatalf("receipt for %d bytes: %+v", n, r)
				}
				p.wire += r.WireWritten
				p.completed++
				before := p.confirmed
				p.confirmed += r.Written
				if before < p.releaseAt && p.confirmed >= p.releaseAt {
					p.give(t, 2)
				}
				return
			}
		}
		t.Fatal("unexpected DATA receipt")
	}
	return opts
}

func (x *duplexExchange) start(t *testing.T, native bool, opts zh2.Options) (
	func(func() bool), func(method, path string) zh2.StreamRef,
) {
	t.Helper()
	client, server := &x.client, &x.server
	drive, request := duplexTransport(t, native, opts, client)
	t.Cleanup(func() {
		client.release(t)
		server.release(t)
	})
	drive(func() bool { return client.core != nil && server.core != nil })
	open := func(method, path string) zh2.StreamRef {
		fields := []zh2.Header{{Name: ":method", Value: method}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: path}}
		if method == "CONNECT" {
			fields = append(fields, zh2.Header{Name: ":protocol", Value: "room"})
		}
		s, ticket, err := request(fields, method == "HEAD" || method == "GET")
		if err != nil {
			t.Fatal(err)
		}
		if method == "HEAD" {
			x.pending[ticket] = 0
		}
		return s
	}
	client.tunnel = open("CONNECT", "/room")
	drive(func() bool { return client.tunnel.Tunnel() && server.tunnel.Tunnel() })
	return drive, open
}

func (x *duplexExchange) holdWindows(t *testing.T, drive func(func() bool), grant string) {
	t.Helper()
	client, server := &x.client, &x.server
	peers := [...]*duplexPeer{client, server}
	// Each direction reserves two single-byte grants, one larger grant
	// for the write callback and enough held DATA to fill the window.
	const window = zh2.DefaultInitialWindowSize
	for _, p := range peers {
		for _, data := range [][]byte{{'1'}, {'2'}, []byte(grant), make([]byte, window-2-len(grant))} {
			ticket, err := p.tunnel.SendData(data, false)
			if err != nil {
				t.Fatal(err)
			}
			x.pending[ticket] = len(data)
		}
	}
	drive(func() bool { return len(x.pending) == 0 && client.held == window && server.held == window })
	if err := client.tunnel.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	drive(func() bool { return client.reset && server.reset && !client.tunnel.Valid() && !server.tunnel.Valid() })
	for _, p := range peers {
		if string(p.loans[0].Bytes()) != "1" || string(p.loans[1].Bytes()) != "2" || string(p.loans[2].Bytes()) != grant {
			t.Fatal("reset lost the retained grant")
		}
		p.bodyStart = len(p.loans)
	}
}

func duplexCredit(t *testing.T, native bool, upload, reply int, late zh2.Role) {
	x := duplexExchange{pending: make(map[zh2.Ticket]int)}
	client, server := &x.client, &x.server
	client.releaseAt, server.releaseAt = 2, 1
	client.parts, server.parts = []string{"a", "b"}, []string{"O", "K"}
	drive, open := x.start(t, native, x.options(t, 2))
	x.holdWindows(t, drive, "rr")
	client.send(t, open("POST", "/upload"))
	for i := range upload {
		server.give(t, i)
	}
	for i := range reply {
		client.give(t, i)
	}
	if reply == 0 && upload < 2 {
		drive(func() bool { return x.opened && client.completed == upload && len(server.body) == upload })
		// Use a successful round trip as the checkpoint. Neither side has
		// enough credit to reach its next release, but HEAD needs no DATA.
		open("HEAD", "/probe")
		drive(func() bool { return x.probe && len(x.pending) == 0 })
		if server.body != "ab"[:upload] || client.body != "" || server.completed != 0 || client.completed != upload {
			t.Fatalf("stalled at upload=%q response=%q writes=%d/%d", server.body, client.body, client.completed, server.completed)
		}
		for _, p := range [...]*duplexPeer{client, server} {
			r, ok := p.writes[p.completed].Observe()
			if !ok || r.Done || r.Written != 0 || r.WireWritten != 0 {
				t.Fatalf("waiting ticket %+v", r)
			}
		}
		if late == zh2.ClientRole {
			client.give(t, reply)
		} else {
			server.give(t, upload)
		}
	}
	x.finish(t, drive, "ab", "OK")
}

func (x *duplexExchange) finish(t *testing.T, drive func(func() bool), upload, reply string) {
	t.Helper()
	client, server := &x.client, &x.server
	peers := [...]*duplexPeer{client, server}
	drive(func() bool {
		return client.completed == len(client.parts) && server.completed == len(server.parts) && len(server.body) == len(upload) && len(client.body) == len(reply)
	})
	if !x.opened || server.body != upload || client.body != reply {
		t.Fatalf("upload=%q response=%q", server.body, client.body)
	}
	for _, p := range peers {
		p.core.Abort(nil)
	}
	drive(func() bool { return client.closed && server.closed })
	for i, p := range peers {
		body := p.loans[p.bodyStart:]
		if wire, want := peers[1-i].wire, len(p.body)+9*len(body); wire != want {
			t.Fatalf("sender confirmed %d wire bytes, received %d", wire, want)
		}
		if p.loans[2] != (zh2.DataLoan{}) {
			t.Fatal("completion did not return the retained grant")
		}
		var retained string
		for _, loan := range body {
			retained += string(loan.Bytes())
		}
		if p.core.Retired() || retained != p.body || len(p.loans[3].Bytes()) == 0 {
			t.Fatal("connection lost retained DATA during close")
		}
		p.release(t)
	}
	drive(func() bool { return client.core.Retired() && server.core.Retired() })
}

func duplexTransport(t *testing.T, native bool, opts zh2.Options, client *duplexPeer) (
	func(func() bool), func([]zh2.Header, bool) (zh2.StreamRef, zh2.Ticket, error),
) {
	if native {
		rt, b := nativeWith(t, h2urex.Options{Residents: 2, Quantum: 1, Core: opts}, nil)
		if _, err := rt.Connect("tcp4", listen(t, rt)); err != nil {
			t.Fatal(err)
		}
		poll(t, rt, func() bool { return client.core != nil })
		endpoint, ok := b.Endpoint(client.core)
		if !ok {
			t.Fatal("missing client admission")
		}
		t.Cleanup(func() {
			if _, ok := b.Connection(endpoint); ok {
				t.Error("retired endpoint still attached")
			}
		})
		return func(done func() bool) { poll(t, rt, done) }, func(fields []zh2.Header, end bool) (zh2.StreamRef, zh2.Ticket, error) {
			return b.Request(endpoint, fields, end)
		}
	}
	start := func(role zh2.Role) *zh2.Conn {
		c, err := zh2.NewConn(role, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		return c
	}
	c, s := start(zh2.ClientRole), start(zh2.ServerRole)
	move := func(from, to *zh2.Conn) bool {
		if from.Closed() {
			from.NotifyClosed()
			return false
		}
		out, err := from.NextOutput()
		if err == iox.ErrWouldBlock {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		if ready, err := out.Ready(); !ready || err != nil {
			t.Fatalf("output ready=%v err=%v", ready, err)
		}
		if err := out.Accept(); err != nil {
			t.Fatal(err)
		}
		// Match the native binding's two-block record limit. A full DATA
		// frame needs a second receipt for its last nine bytes.
		const record = 16 << 10
		wire := out.Bytes()
		var input, advance error
		if len(wire) > record {
			wire = wire[:record]
			input, advance = iox.ErrWouldBlock, iox.ErrWouldBlock
		} else if bytes.Equal(wire, zh2.ClientPreface) {
			input = iox.ErrWouldBlock
		}
		if n, err := to.Input(wire, 1); n != len(wire) || err != input {
			t.Fatalf("input %d/%d err=%v, want %v", n, len(wire), err, input)
		}
		if err := out.Advance(len(wire), nil); err != advance {
			t.Fatalf("advance=%v, want %v", err, advance)
		}
		return true
	}
	return func(done func() bool) {
		t.Helper()
		for !done() {
			first := move(c, s)
			if !move(s, c) && !first && !done() {
				t.Fatal("no output before checkpoint")
			}
		}
	}, c.Request
}
