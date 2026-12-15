// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func core(t testing.TB, role zh2.Role, o zh2.Options) *zh2.Conn {
	t.Helper()
	c, err := zh2.NewConn(role, o)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(); err != nil {
		t.Fatal(err)
	}
	return c
}

func transfer(t testing.TB, a, b *zh2.Conn, fragment int) bool {
	t.Helper()
	o, err := a.NextOutput()
	if err == iox.ErrWouldBlock || err == zh2.ErrClosed {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	ready, err := o.Ready()
	if err != nil {
		if e := o.Discard(); e != nil {
			t.Fatal(e)
		}
		return true
	}
	if !ready {
		if err := o.Discard(); err != nil {
			t.Fatal(err)
		}
		return true
	}
	if err = o.Accept(); err != nil {
		t.Fatal(err)
	}
	p := o.Bytes()
	n := min(len(p), fragment)
	used, err := b.Input(p[:n], 1)
	if err != nil && err != iox.ErrWouldBlock && err != iox.ErrMore {
		t.Fatalf("input role=%v: %v", b.Role(), err)
	}
	if used != n {
		t.Fatalf("consumed %d/%d", used, n)
	}
	err = o.Advance(n, nil)
	if err != nil && err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	return true
}

func pump(t testing.TB, a, b *zh2.Conn, fragment int) {
	t.Helper()
	for range 100000 {
		x := transfer(t, a, b, fragment)
		y := transfer(t, b, a, fragment)
		if !x && !y {
			return
		}
	}
	t.Fatal("protocol did not quiesce")
}

func returning(t testing.TB) func(zh2.Ticket) {
	return func(ticket zh2.Ticket) {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
}

var requestFields = []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}

func TestCoreClientServerFragmented(t *testing.T) {
	for _, fragment := range []int{1, 7, 16393} {
		t.Run(strconv.Itoa(fragment), func(t *testing.T) {
			var response []byte
			server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
				if !end {
					t.Error("request did not end")
				}
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}, {Name: "content-length", Value: "5"}}, false); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SendData([]byte("hello"), true); err != nil {
					t.Fatal(err)
				}
			}})
			client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { response = append(response, d.Bytes()...) }})
			if _, _, err := client.Request(requestFields, true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, fragment)
			if string(response) != "hello" || !client.Ready() || !server.Ready() {
				t.Fatalf("response=%q", response)
			}
		})
	}
}

func TestReleasedOutputCannotChangeSuccessor(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	preface, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := preface.Discard(); err != zh2.ErrInvalidTransition {
		t.Fatalf("discard ready output: %v", err)
	}
	if err := preface.Advance(len(preface.Bytes())+1, nil); err != zh2.ErrInvalidTransition {
		t.Fatalf("overstated prefix: %v", err)
	}
	if err := preface.Advance(len(zh2.ClientPreface), nil); err != nil {
		t.Fatal(err)
	}
	settings := borrowScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
	before := bytes.Clone(settings.Bytes())
	if ready, err := preface.Ready(); ready || err != zh2.ErrStale {
		t.Fatalf("released preface: ready=%t err=%v", ready, err)
	}
	if preface.Accept() != zh2.ErrStale || preface.Advance(1, nil) != zh2.ErrStale || preface.Discard() != zh2.ErrStale {
		t.Fatal("released preface remained usable")
	}
	if !bytes.Equal(settings.Bytes(), before) {
		t.Fatal("stale call changed the next frame")
	}
	if err := settings.Advance(len(before), nil); err != nil {
		t.Fatal(err)
	}
}

func TestCoreAtomicAdmissionAndStaleTicket(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 1, CommandBytes: 4})
	s, ticket, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.SendData([]byte("x"), false); err != iox.ErrWouldBlock {
		t.Fatalf("pressure: %v", err)
	}
	server := core(t, zh2.ServerRole, zh2.Options{})
	pump(t, c, server, 17)
	if result, ok := ticket.Observe(); !ok || !result.Done || !result.Released || result.Err != nil {
		t.Fatalf("ticket: %+v %v", result, ok)
	}
	if err = ticket.Return(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.SendData([]byte("12345"), true); err != zh2.ErrCapacity {
		t.Fatal(err)
	}
	data, err := s.SendData([]byte("ok"), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ticket.Observe(); ok {
		t.Fatal("old ticket regained authority")
	}
	pump(t, c, server, 17)
	if result, _ := data.Observe(); !result.Done || result.Written != 2 {
		t.Fatalf("data: %+v", result)
	}
	if err = data.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestCoreRetainedInputAndCredit(t *testing.T) {
	var loan zh2.DataLoan
	var body int
	server := core(t, zh2.ServerRole, zh2.Options{InitialWindow: 16384, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		body += len(d.Bytes())
		if len(loan.Bytes()) == 0 {
			var err error
			loan, err = d.Retain()
			if err != nil {
				t.Fatal(err)
			}
		}
	}})
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	pump(t, client, server, 20000)
	s, _, err := client.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{'x'}, 32768)
	if _, err = s.SendData(payload, true); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 20000)
	if body != 16384 || len(loan.Bytes()) != 16384 {
		t.Fatalf("body=%d loan=%d", body, len(loan.Bytes()))
	}
	old := loan
	if err = loan.Return(); err != nil {
		t.Fatal(err)
	}
	loan = zh2.DataLoan{}
	pump(t, client, server, 20000)
	if body != 32768 {
		t.Fatalf("body=%d", body)
	}
	if old.Bytes() != nil || old.Return() != zh2.ErrStale {
		t.Fatal("stale loan")
	}
	server.Abort(zh2.ErrClosed)
	if len(loan.Bytes()) != 16384 {
		t.Fatal("parent revoked retained bytes")
	}
	if err = loan.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestCoreExtendedConnectBothRoles(t *testing.T) {
	var serverStream, clientStream zh2.StreamRef
	var received string
	var responses int
	server := core(t, zh2.ServerRole, zh2.Options{EnableConnect: true, OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		serverStream = s
		if _, err := s.SendConnectResponse("103", false); err != nil || s.Tunnel() {
			t.Fatalf("informational response: err=%v tunnel=%v", err, s.Tunnel())
		}
		if _, err := s.SendConnectResponse("200", false); err != nil {
			t.Fatal(err)
		}
		if !s.Tunnel() {
			t.Fatal("server tunnel was not admitted")
		}
		if _, err := s.SendData([]byte("tunnel"), false); err != nil {
			t.Fatal(err)
		}
	}})
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, end bool) {
		want := [...]string{"103", "200"}
		if responses >= len(want) || len(fields) != 1 || end {
			t.Fatalf("response %d: fields=%v end=%v", responses, fields, end)
		}
		status := fields[0]
		if status.Name != ":status" || status.Value != want[responses] || s.Tunnel() != (responses == 1) {
			t.Fatalf("response %d: header=%v tunnel=%v", responses, status, s.Tunnel())
		}
		clientStream = s
		responses++
	}, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { received += string(d.Bytes()) }})
	fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "websocket"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	if _, _, err := client.Request(fields, false); err != zh2.ErrConnectNotEnabled {
		t.Fatal(err)
	}
	pump(t, client, server, 20000)
	if _, _, err := client.Request(fields, false); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 5)
	if responses != 2 || !clientStream.Tunnel() || !serverStream.Tunnel() || received != "tunnel" {
		t.Fatal("tunnel did not open")
	}
}

func TestCoreDrainDeadlineAndReuse(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	s, ticket, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	due := time.Now().Add(time.Second)
	if err = c.Drain(due); err != nil {
		t.Fatal(err)
	}
	if err = c.Drain(due.Add(time.Hour)); err != nil || c.Deadline() != due {
		t.Fatal("deadline changed")
	}
	c.Tick(due)
	if !c.Closed() || c.Err() != zh2.ErrDeadline {
		t.Fatal("deadline not applied")
	}
	if err = ticket.Return(); err != nil {
		t.Fatal(err)
	}
	if !c.Retired() {
		t.Fatal("not retired")
	}
	if err = c.Reuse(zh2.ClientRole); err != nil {
		t.Fatal(err)
	}
	if err = c.Start(); err != nil {
		t.Fatal(err)
	}
	if s.Valid() {
		t.Fatal("stale stream")
	}
}
