// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

// Command health serves two HTTP/2 endpoints or probes one with HEAD.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

func main() {
	probeOnly := flag.Bool("probe", false, "send HEAD /healthz and exit")
	flag.Parse()

	const addr = "127.0.0.1:8080"
	opts := urex.DefaultRuntimeOptions()
	// Each process owns a ring. Keep the registered buffers small for loopback.
	opts.Options = append(opts.Options, func(o *uring.Options) {
		o.LockedBufferMem = 256 << 10
		o.ReadBufferNum = 2
	})

	if *probeOnly {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		status, err := probe(ctx, addr, opts)
		cancel()
		if err != nil {
			log.Fatal(err)
		}
		if status != 200 {
			log.Fatalf("HEAD /healthz returned %d", status)
		}
		fmt.Println("HEAD /healthz", status)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := serve(ctx, addr, opts); err != nil && err != context.Canceled {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, addr string, opts urex.RuntimeOptions) error {
	var events urex.ServeMux
	events.OnListen(func(context.Context, urex.Listener) {
		fmt.Println("Listening on", addr)
	})
	return serveHTTP2(ctx, addr, opts, &events)
}

func serveHTTP2(ctx context.Context, addr string, opts urex.RuntimeOptions, events urex.Handler) error {
	ping := []zh2.Header{{Name: ":status", Value: "204"}}
	ok := []zh2.Header{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "text/plain; charset=utf-8"},
	}
	body := []byte("ok\n")
	missing := []zh2.Header{{Name: ":status", Value: "404"}}
	methodNotAllowed := []zh2.Header{
		{Name: ":status", Value: "405"},
		{Name: "allow", Value: "GET, HEAD"},
	}

	var handle route.Handler = func(s zh2.StreamRef, req route.Target, _ bool) {
		path, _, _ := strings.Cut(req.RawPath(), "?")
		method := req.Method()
		var err error
		switch {
		case req.Form() != route.Path || (path != "/ping" && path != "/healthz"):
			_, err = s.SendHeaders(missing, true)
		case method != "GET" && method != "HEAD":
			_, err = s.SendHeaders(methodNotAllowed, true)
		case path == "/ping":
			_, err = s.SendHeaders(ping, true)
		default:
			// HEAD ends with the headers. GET ends with the body.
			head := method == "HEAD"
			_, err = s.SendHeaders(ok, head)
			if err == nil && !head {
				_, err = s.SendData(body, true)
			}
		}
		if err != nil {
			_ = s.Reset(zh2.ErrCodeInternalError)
		}
	}

	core := zh2.Options{
		OnHeaders: handle.Wrap(nil),
		OnComplete: func(t zh2.Ticket) {
			// Each queued command occupies a slot until its ticket is returned.
			if err := t.Return(); err != nil {
				log.Print(err)
			}
		},
	}
	binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: core})
	if err != nil {
		return err
	}
	opts, err = binding.Configure(opts)
	if err != nil {
		return err
	}
	handler := binding.Middleware()(events)
	return urex.ListenAndServe(ctx, "tcp4", addr, handler, opts)
}
