// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package route_test

import (
	"slices"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
)

func peer(t testing.TB, role zh2.Role, opts zh2.Options) *zh2.Conn {
	t.Helper()
	opts.OnComplete = func(ticket zh2.Ticket) {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	c, err := zh2.NewConn(role, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	return c
}

func transfer(t testing.TB, from, to *zh2.Conn) {
	t.Helper()
	for {
		out, err := from.NextOutput()
		if err == iox.ErrWouldBlock {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if ready, err := out.Ready(); !ready || err != nil {
			t.Fatalf("unexpected output state: ready=%t, err=%v", ready, err)
		}
		if err := out.Accept(); err != nil {
			t.Fatal(err)
		}
		n, err := to.Input(out.Bytes(), 16)
		if n != len(out.Bytes()) || (err != nil && err != iox.ErrWouldBlock) {
			t.Fatalf("input consumed %d of %d bytes: %v", n, len(out.Bytes()), err)
		}
		if err := out.Advance(n, nil); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOpeningHandlers(t *testing.T) {
	var events []string
	var request zh2.StreamRef
	send := func(s zh2.StreamRef, name, value string, end bool) {
		t.Helper()
		if _, err := s.SendHeaders([]zh2.Header{{Name: name, Value: value}}, end); err != nil {
			t.Fatal(err)
		}
	}
	serve := func(s zh2.StreamRef, target route.Target, end bool) {
		events = append(events, "serve")
		if end || target.Method() != "POST" || target.RawPath() != "/items" {
			t.Fatal("wrong opening")
		}
		request = s
		send(s, ":status", "103", false)
	}
	trace := func(next route.Handler) route.Handler {
		return func(s zh2.StreamRef, target route.Target, end bool) {
			events = append(events, "enter")
			next(s, target, end)
			events = append(events, "leave")
		}
	}
	site := func(next route.Handler) route.Handler {
		return func(s zh2.StreamRef, target route.Target, end bool) {
			fields := target.Fields()
			if cap(fields) != len(fields) || fields[len(fields)-1].Name != "accept" {
				t.Fatal("missing or unbounded request fields")
			}
			if host, _ := target.Authority(); host != "example.test" {
				if !end {
					t.Fatal("lost END_STREAM")
				}
				events = append(events, "reject")
				send(s, ":status", "421", true)
				return
			}
			events = append(events, "pass")
			next(s, target, end)
		}
	}
	// Install the same callback on both roles, just as in a mixed binding.
	h := route.Apply(serve, trace, site)
	opts := zh2.Options{
		OnHeaders: h.Wrap(func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			if s.Connection().Role() == zh2.ClientRole {
				if end != (fields[0].Name == "x-done" || fields[0].Value == "421") {
					t.Fatal("wrong response end flag")
				}
				events = append(events, "response "+fields[0].Value)
				return
			}
			if s != request || !end || fields[0].Name != "x-end" {
				t.Fatal("wrong request trailers")
			}
			events = append(events, "trailers")
			send(s, ":status", "200", false)
			send(s, "x-done", "yes", true)
		}),
		OnData: func(s zh2.StreamRef, data zh2.DataChunk, end bool) {
			if s != request || end || string(data.Bytes()) != "body" {
				t.Fatal("wrong request DATA")
			}
			events = append(events, "data")
		},
	}
	client, server := peer(t, zh2.ClientRole, opts), peer(t, zh2.ServerRole, opts)
	fields := []zh2.Header{
		{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.test"}, {Name: ":path", Value: "/items"},
		{Name: "accept", Value: "*/*"},
	}
	s, _, err := client.Request(fields, false)
	if err != nil {
		t.Fatal(err)
	}
	transfer(t, client, server)
	transfer(t, server, client)
	if _, err := s.SendData([]byte("body"), false); err != nil {
		t.Fatal(err)
	}
	send(s, "x-end", "yes", true)
	transfer(t, client, server)
	transfer(t, server, client)

	fields[2].Value = "other.test"
	if _, _, err := client.Request(fields, true); err != nil {
		t.Fatal(err)
	}
	transfer(t, client, server)
	transfer(t, server, client)
	want := []string{
		"enter", "pass", "serve", "leave", "response 103", "data", "trailers",
		"response 200", "response yes", "enter", "reject", "leave", "response 421",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("got %v, want %v", events, want)
	}
}

func TestApplyCapturesLayers(t *testing.T) {
	var order []string
	var layers [2]route.Middleware
	layers[0] = func(next route.Handler) route.Handler {
		order = append(order, "outer")
		return next
	}
	layers[1] = func(next route.Handler) route.Handler {
		order = append(order, "inner")
		layers[0] = nil
		return next
	}
	route.Apply(func(zh2.StreamRef, route.Target, bool) {}, layers[:]...)
	if !slices.Equal(order, []string{"inner", "outer"}) {
		t.Fatal(order)
	}
}

// Keep a real server stream open. The caller owns the original fields and
// can use them to measure delivery separately from parsing and compression.
func openRequest(t testing.TB) (zh2.StreamRef, []zh2.Header) {
	t.Helper()
	var stream zh2.StreamRef
	server := peer(t, zh2.ServerRole, zh2.Options{
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
	})
	client := peer(t, zh2.ClientRole, zh2.Options{})
	fields := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.test"}, {Name: ":path", Value: "/healthz?live"},
	}
	if _, _, err := client.Request(fields, false); err != nil {
		t.Fatal(err)
	}
	transfer(t, client, server)
	if stream.ID() == 0 {
		t.Fatal("missing request")
	}
	return stream, fields
}
