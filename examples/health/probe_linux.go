// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

// This runtime owns one request. A shared client would match each response
// by its StreamRef and each local write by its Ticket.
func probe(ctx context.Context, addr string, opts urex.RuntimeOptions) (status int, err error) {
	request := []zh2.Header{
		{Name: ":method", Value: "HEAD"},
		{Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: addr},
		{Name: ":path", Value: "/healthz"},
	}
	var complete bool
	var failure error
	fail := func(cause error) {
		if !complete && failure == nil {
			failure = cause
		}
	}
	var binding *h2urex.Binding
	var endpoint urex.Endpoint
	var pending, wake bool
	client := zh2.Options{
		OnReady: func(c *zh2.Conn) {
			// Request checks the saved endpoint on every attempt.
			endpoint, _ = binding.Endpoint(c)
			pending, wake = true, true
		},
		Wake: func() { wake = true },
		OnHeaders: func(_ zh2.StreamRef, fields []zh2.Header, end bool) {
			// The core validates :status. Copy its number before the fields expire.
			for _, f := range fields {
				if f.Name == ":status" {
					if code, _ := strconv.Atoi(f.Value); code >= 200 {
						status = code
					}
					break
				}
			}
			complete = end
		},
		OnData: func(_ zh2.StreamRef, _ zh2.DataChunk, end bool) { complete = end },
		OnReset: func(_ zh2.StreamRef, code uint32) {
			fail(fmt.Errorf("stream reset with code %d", code))
		},
		OnClose: func(_ *zh2.Conn, cause error) {
			if cause == nil {
				cause = io.ErrUnexpectedEOF
			}
			fail(cause)
		},
		OnComplete: func(t zh2.Ticket) {
			// The request write can finish while the response is pending.
			result, _ := t.Observe()
			if result.Err != nil {
				fail(result.Err)
			}
			if err := t.Return(); err != nil {
				fail(err)
			}
		},
	}
	var events urex.ServeMux
	events.OnError(func(_ context.Context, err error) { fail(err) })

	binding, err = h2urex.New(h2urex.Options{Residents: 1, Core: client})
	if err != nil {
		return 0, err
	}
	opts, err = binding.Configure(opts)
	if err != nil {
		return 0, err
	}
	rt, err := urex.NewRuntime(binding.Middleware()(&events), opts)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, rt.Shutdown()) }()
	if err := rt.Start(ctx); err != nil {
		return 0, err
	}
	if _, err := rt.Connect("tcp4", addr); err != nil {
		return 0, err
	}

	var backoff iox.Backoff
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if pending && wake {
			// A wake permits one attempt. Only admission consumes the request.
			wake = false
			_, _, err := binding.Request(endpoint, request, true)
			if err == nil {
				pending = false
			} else if !iox.IsWouldBlock(err) {
				return 0, err
			}
		}
		err := rt.Poll()
		// A later close in the same poll leaves a complete response intact.
		if complete {
			return status, nil
		}
		if failure != nil {
			return 0, failure
		}
		switch iox.Classify(err) {
		case iox.OutcomeOK:
			backoff.Reset()
		case iox.OutcomeWouldBlock:
			backoff.Wait()
		default:
			return 0, err
		}
	}
}
