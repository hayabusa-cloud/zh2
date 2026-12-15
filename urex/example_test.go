// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"context"
	"log"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

func ExampleBinding_server() {
	pong := []zh2.Header{{Name: ":status", Value: "204"}}
	miss := []zh2.Header{{Name: ":status", Value: "404"}}
	wrongSite := []zh2.Header{{Name: ":status", Value: "421"}}
	reply := func(s zh2.StreamRef, fields []zh2.Header) {
		if _, err := s.SendHeaders(fields, true); err != nil {
			_ = s.Reset(zh2.ErrCodeInternalError)
		}
	}
	site := func(next route.Handler) route.Handler {
		return func(s zh2.StreamRef, target route.Target, end bool) {
			if host, _ := target.Authority(); host != "example.test" {
				reply(s, wrongSite)
				return
			}
			next(s, target, end)
		}
	}
	serve := func(s zh2.StreamRef, target route.Target, _ bool) {
		if target.Method() == "GET" && target.RawPath() == "/ping" {
			reply(s, pong)
			return
		}
		reply(s, miss)
	}
	core := zh2.Options{
		OnHeaders:  route.Apply(serve, site).Wrap(nil),
		OnComplete: func(ticket zh2.Ticket) { _ = ticket.Return() },
	}
	binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: core})
	if err != nil {
		panic(err)
	}
	options, err := binding.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		panic(err)
	}
	var events urex.ServeMux
	events.OnError(func(_ context.Context, err error) { log.Print(err) })
	handler := urex.Apply(&events, binding.Middleware())
	runtime, err := urex.NewRuntime(handler, options)
	if err != nil {
		panic(err)
	}
	defer runtime.Shutdown()
	// Start, Listen and Poll on the owner. Each accepted native connection gets
	// its own server core. Drain its core before Shutdown for graceful completion.
}

func ExampleBinding_client() {
	request := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "example.test"}, {Name: ":path", Value: "/"},
	}
	var opening struct {
		stream zh2.StreamRef
		err    error
	}
	_, err := h2urex.New(h2urex.Options{Residents: 1, Core: zh2.Options{
		OnReady: func(c *zh2.Conn) {
			if c.Role() != zh2.ClientRole {
				return
			}
			opening.stream, _, opening.err = c.Request(request, true)
		},
		OnData: func(s zh2.StreamRef, data zh2.DataChunk, end bool) {
			// Consume data.Bytes() here, or Retain and later Return its loan.
		},
		OnComplete: func(ticket zh2.Ticket) { _ = ticket.Return() },
	}})
	if err != nil {
		panic(err)
	}
	// Configure and mount as in the server example. Start the runtime, connect
	// to one peer, and poll. After OnReady, the owner can read opening.stream
	// for an admitted GET or opening.err for a refused attempt.
}
