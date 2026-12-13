// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

func ExampleBinding_server() {
	pong := []zh2.Header{{Name: ":status", Value: "204"}}
	miss := []zh2.Header{{Name: ":status", Value: "404"}}
	binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: zh2.Options{
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, _ bool) {
			target, ok := route.Opening(fields)
			if !ok {
				return
			}
			response := miss
			if target.Method() == "GET" && target.RawPath() == "/ping" {
				response = pong
			}
			if _, err := s.SendHeaders(response, true); err != nil {
				_ = s.Reset(zh2.ErrCodeInternalError)
			}
		},
		OnComplete: func(ticket zh2.Ticket) { _ = ticket.Return() },
	}})
	if err != nil {
		panic(err)
	}
	options, err := binding.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		panic(err)
	}
	runtime, err := urex.NewRuntime(binding.Middleware()(urex.NoopHandler{}), options)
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
