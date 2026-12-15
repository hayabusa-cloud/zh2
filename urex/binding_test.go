// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	h2urex "code.hybscloud.com/zh2/urex"
)

func native(t *testing.T, core zh2.Options) (*urex.Runtime, *h2urex.Binding) {
	return nativeWith(t, h2urex.Options{Residents: 2, Quantum: 2, Core: core}, nil)
}

func nativeWith(t testing.TB, opts h2urex.Options, mount func(urex.Middleware) urex.Handler, ringOptions ...func(*uring.Options)) (*urex.Runtime, *h2urex.Binding) {
	t.Helper()
	b, err := h2urex.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	o, err := b.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	if mount == nil {
		mount = func(bind urex.Middleware) urex.Handler { return bind(urex.NoopHandler{}) }
	}
	return startNative(t, o, mount(b.Middleware()), ringOptions...), b
}

func testRing(o *uring.Options) {
	o.Entries = uring.EntriesPico
	o.LockedBufferMem = 256 << 10
	// ByteStream supplies its own read slices. Keep the provided group
	// at its minimum even when a test needs a larger submission queue.
	o.ReadBufferNum = 2
}

func startNative(t testing.TB, o urex.RuntimeOptions, h urex.Handler, ringOptions ...func(*uring.Options)) *urex.Runtime {
	t.Helper()
	o.Options = []func(*uring.Options){testRing}
	o.Options = append(o.Options, ringOptions...)
	rt, err := urex.NewRuntime(h, o)
	if err != nil {
		t.Fatalf("urex.NewRuntime: %v", err)
	}
	t.Cleanup(func() {
		if err := rt.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	if err = rt.Start(context.Background()); err != nil {
		t.Fatalf("runtime.Start: %v", err)
	}
	return rt
}

func TestNativeSetupPreservesWireOwner(t *testing.T) {
	for _, opts := range []h2urex.Options{
		{Residents: 1, InputBytes: 8191},
		{Residents: 1, Core: zh2.Options{HeaderBytes: 256, HeaderBlockBytes: 128}},
	} {
		if b, err := h2urex.New(opts); err != zh2.ErrOptions || b != nil {
			t.Fatalf("invalid storage returned binding %p, err=%v", b, err)
		}
	}
	b, err := h2urex.New(h2urex.Options{})
	if err != nil {
		t.Fatal(err)
	}
	other, err := h2urex.New(h2urex.Options{Residents: 1})
	if err != nil {
		t.Fatal(err)
	}
	opts, err := b.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	got, err := other.Configure(opts)
	if err != zh2.ErrOptions || got.Stream != opts.Stream || got.Policy != opts.Policy {
		t.Fatalf("wire owner changed on refusal: %v", err)
	}
	mount := b.Middleware()
	func() {
		defer func() {
			if v := recover(); v != "zh2/urex: binding already mounted" {
				t.Fatalf("unexpected result of second mount: %v", v)
			}
		}()
		b.Middleware()
	}()
	rt := startNative(t, opts, mount(urex.NoopHandler{}))
	if b.BoundRuntime() != rt || other.BoundRuntime() != nil {
		t.Fatal("wrong owner published after refused setup")
	}
}

func TestNativeMiddlewareCapturesChildren(t *testing.T) {
	b, err := h2urex.New(h2urex.Options{Residents: 1})
	if err != nil {
		t.Fatal(err)
	}
	o, err := b.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	var ran bool
	work, err := urex.NewDriver(urex.DriverOptions{
		Step: func(_ time.Time, stopping bool) urex.DriverState {
			ran = !stopping
			return urex.DriverState{Retired: stopping}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	children := []any{work.Middleware()(urex.NoopHandler{})}
	mount := b.Middleware(children...)
	clear(children)
	rt := startNative(t, o, urex.Apply(urex.NoopHandler{}, mount))
	poll(t, rt, func() bool { return ran })
	if b.BoundRuntime() != rt {
		t.Fatal("binding and child must share the runtime")
	}
}

func TestNativeBindingAfterSetupConflict(t *testing.T) {
	var ready bool
	b, err := h2urex.New(h2urex.Options{Residents: 1, Core: zh2.Options{
		OnReady: func(*zh2.Conn) { ready = true },
	}})
	if err != nil {
		t.Fatal(err)
	}
	opts, err := b.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	mount := b.Middleware()
	var events urex.ServeMux
	first := mount(&events)
	second := mount(urex.NoopHandler{})

	// The first handler passes initial inspection. Its downstream mux
	// acquires an owner while the outer ring is being configured.
	var winner *urex.Runtime
	opts.Options = []func(*uring.Options){testRing, func(*uring.Options) {
		winner = startNative(t, urex.DefaultRuntimeOptions(), &events)
	}}
	if rt, err := urex.NewRuntime(first, opts); err != urex.ErrHandlerBound || rt != nil || winner == nil || b.BoundRuntime() != nil {
		t.Fatalf("conflict: runtime=%p, error=%v, winner=%p, owner=%p", rt, err, winner, b.BoundRuntime())
	}
	if err := winner.Shutdown(); err != nil {
		t.Fatal(err)
	}

	// Shutdown preserves the mux claim. The other handler can still
	// publish the binding, driver, policy and stream together.
	opts.Options = []func(*uring.Options){func(*uring.Options) { t.Fatal("claimed mux reached ring setup") }}
	if rt, err := urex.NewRuntime(first, opts); err != urex.ErrHandlerBound || rt != nil {
		t.Fatalf("claimed mux: runtime=%p, error=%v", rt, err)
	}
	rt := startNative(t, opts, second)
	dialResident(t, listen(t, rt))
	poll(t, rt, func() bool { return ready })
	if b.BoundRuntime() != rt {
		t.Fatal("the serving runtime must own the binding")
	}
}

func suppress(bind urex.Middleware) urex.Handler {
	return urex.Apply(bind(urex.NoopHandler{}),
		urex.AcceptMiddleware(func(urex.Handler) func(context.Context, urex.Conn, urex.Listener) {
			return func(context.Context, urex.Conn, urex.Listener) {}
		}),
		urex.ConnectMiddleware(func(urex.Handler) func(context.Context, urex.Conn) { return func(context.Context, urex.Conn) {} }),
		urex.DisconnectMiddleware(func(urex.Handler) func(context.Context, urex.Conn) { return func(context.Context, urex.Conn) {} }),
		urex.CloseMiddleware(func(urex.Handler) func(context.Context, int32) { return func(context.Context, int32) {} }),
		urex.StopMiddleware(func(urex.Handler) func(context.Context) { return func(context.Context) {} }),
	)
}

func TestNativeSuppressedObserversRetainDataThroughShutdown(t *testing.T) {
	var loan zh2.DataLoan
	var stream zh2.StreamRef
	closed := 0
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, Core: zh2.Options{OnClose: func(*zh2.Conn, error) { closed++ }, OnData: func(s zh2.StreamRef, d zh2.DataChunk, _ bool) {
		stream = s
		var err error
		loan, err = d.Retain()
		if err != nil {
			t.Error(err)
		}
	}}}, suppress)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	e := zh2.NewHpackEncoder(4096)
	block := e.Encode(nil, []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}})
	data := append([]byte(nil), zh2.ClientPreface...)
	add := func(typ, flags uint8, id uint32, p []byte) {
		off := len(data)
		data = append(data, make([]byte, 9+len(p))...)
		zh2.EncodeFrame(data[off:], typ, flags, id, p)
	}
	add(zh2.FrameSettings, 0, 0, nil)
	add(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, block)
	add(zh2.FrameData, 0, 1, []byte("retained"))
	add(zh2.FramePing, 0, 0, []byte("12345678"))
	if _, err = peer.Write(data); err != nil {
		t.Fatal(err)
	}
	acked := make(chan error, 1)
	go func() {
		_ = peer.SetReadDeadline(time.Now().Add(4 * time.Second))
		for {
			var header [9]byte
			if _, err := io.ReadFull(peer, header[:]); err != nil {
				acked <- err
				return
			}
			n := int(header[0])<<16 | int(header[1])<<8 | int(header[2])
			payload := make([]byte, n)
			if _, err := io.ReadFull(peer, payload); err != nil {
				acked <- err
				return
			}
			if header[3] == zh2.FramePing && header[4]&zh2.FlagACK != 0 {
				if string(payload) != "12345678" {
					acked <- errors.New("PING payload changed")
				} else {
					acked <- nil
				}
				return
			}
		}
	}()
	var ackErr error
	poll(t, rt, func() bool {
		select {
		case ackErr = <-acked:
			return true
		default:
			return false
		}
	})
	if ackErr != nil || string(loan.Bytes()) != "retained" {
		t.Fatalf("control=%v loan=%q", ackErr, loan.Bytes())
	}
	endpoint, ok := b.Endpoint(stream.Connection())
	if !ok {
		t.Fatal("missing admission")
	}
	if err = rt.Shutdown(); !errors.Is(err, urex.ErrDrainTimeout) {
		t.Fatalf("held loan shutdown=%v", err)
	}
	if stream.Valid() || closed != 1 || string(loan.Bytes()) != "retained" {
		t.Fatal("revocation changed retained observation")
	}
	if _, ok = b.Connection(endpoint); ok {
		t.Fatal("retired admission remains usable")
	}
	if err = loan.Return(); err != nil {
		t.Fatal(err)
	}
	if err = rt.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if closed != 1 {
		t.Fatal("duplicate close")
	}
}

func TestNativeClientFilteredConnectAndGracefulDrain(t *testing.T) {
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Protocols: protocols, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	go server.Serve(ln)
	var ready, previousCore *zh2.Conn
	var previous urex.Endpoint
	ended, closed := 0, 0
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, Core: zh2.Options{Commands: 1, OnComplete: returnTicket(t), OnReady: func(c *zh2.Conn) {
		ready = c
	}, OnHeaders: func(_ zh2.StreamRef, _ []zh2.Header, end bool) {
		if end {
			ended++
		}
	}, OnClose: func(_ *zh2.Conn, err error) {
		if err != nil {
			t.Error(err)
		}
		closed++
	}}}, suppress)
	request := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: ln.Addr().String()}, {Name: ":path", Value: "/"}}
	for i := range 2 {
		ready = nil
		poll(t, rt, func() bool {
			_, err := rt.Connect("tcp4", ln.Addr().String())
			if err != nil && err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
			return err == nil
		})
		poll(t, rt, func() bool { return ready != nil })
		e, ok := b.Endpoint(ready)
		if !ok || i == 1 && (ready != previousCore || e == previous) {
			t.Fatal("expected the one core to serve two distinct native admissions")
		}
		if s, ticket, err := b.Request(previous, request, true); err != zh2.ErrStale || s != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
			t.Fatalf("request on old or zero endpoint: %v, %v, %v", s, ticket, err)
		}
		if s, _, err := b.Request(e, request, true); err != nil || s.ID() != 1 {
			t.Fatalf("first live request: stream=%d err=%v", s.ID(), err)
		}
		if s, ticket, err := b.Request(e, request, true); err != iox.ErrWouldBlock || s != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
			t.Fatalf("request with occupied command slot: %v, %v, %v", s, ticket, err)
		}
		poll(t, rt, func() bool { return ended == i+1 })
		deadline := time.Now().Add(time.Second)
		if err := ready.Drain(deadline); err != nil {
			t.Fatal(err)
		}
		poll(t, rt, func() bool { return closed == i+1 })
		if _, ok := b.Connection(e); ok || ready.Deadline() != deadline {
			t.Fatal("drained admission or deadline changed")
		}
		previousCore, previous = ready, e
	}
	if err = rt.Shutdown(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeFailedConnectNeverActivatesCore(t *testing.T) {
	t.Run("single resident", func(t *testing.T) { testFailedConnect(t, 1) })
	t.Run("indexed residents", func(t *testing.T) { testFailedConnect(t, 65) })
}

func testFailedConnect(t *testing.T, residents int) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	peer, err := net.DialTimeout("tcp4", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	var events urex.ServeMux
	var transportErr error
	var disconnected urex.Conn
	events.OnError(func(_ context.Context, err error) { transportErr = err })
	events.OnDisconnect(func(_ context.Context, conn urex.Conn) { disconnected = conn })
	ready, closed := 0, 0
	rt, b := nativeWith(t, h2urex.Options{Residents: residents, InputBytes: 8192, Core: zh2.Options{
		Streams: 1, Commands: 1, CommandBytes: 64, Loans: 1, HeaderFields: 4, HeaderBytes: 256, HeaderBlockBytes: 256,
		OnReady: func(*zh2.Conn) { ready++ },
		OnClose: func(*zh2.Conn, error) { closed++ },
	}}, func(bind urex.Middleware) urex.Handler { return bind(&events) })
	// The peer keeps its local TCP port bound without listening on it.
	conn, err := rt.Connect("tcp4", peer.LocalAddr().String())
	if err != nil {
		t.Fatalf("submit connect: %v", err)
	}
	e, ok := rt.Endpoint(conn)
	if !ok {
		t.Fatal("pending endpoint missing")
	}
	poll(t, rt, func() bool { _, ok := rt.Endpoint(conn); return !ok })
	if !iox.IsFailure(transportErr) {
		t.Fatalf("refused connection reported transport error %v", transportErr)
	}
	if disconnected != conn {
		t.Fatalf("disconnect identified connection %v, want %v", disconnected, conn)
	}
	if _, ok = b.Connection(e); ok || ready != 0 || closed != 0 {
		t.Fatal("failed connect activated protocol")
	}
}

func TestNativeProvisionedSendAllocations(t *testing.T) {
	var stream zh2.StreamRef
	completed := 0
	rt, _ := native(t, zh2.Options{OnComplete: func(x zh2.Ticket) {
		if err := x.Return(); err != nil {
			t.Error(err)
		}
		completed++
	}, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s }})
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	e := zh2.NewHpackEncoder(4096)
	block := e.Encode(nil, []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}})
	p := append([]byte(nil), zh2.ClientPreface...)
	p = append(p, make([]byte, 9+9+len(block))...)
	zh2.EncodeFrame(p[len(zh2.ClientPreface):], zh2.FrameSettings, 0, 0, nil)
	zh2.EncodeFrame(p[len(zh2.ClientPreface)+9:], zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, block)
	if _, err = peer.Write(p); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return stream.Valid() })
	fields := []zh2.Header{{Name: ":status", Value: "200"}}
	payload := []byte("data")
	var backoff iox.Backoff
	backoff.SetMax(time.Millisecond)
	wait := func(want int) {
		for completed < want {
			err := rt.Poll()
			if err == iox.ErrWouldBlock {
				backoff.Wait()
			} else if err != nil {
				t.Fatal(err)
			} else {
				backoff.Reset()
			}
		}
	}
	// ReadMemStats counts the whole process. Use one scheduler processor and
	// provision the wait loop's sleep timer before the first command.
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	gc := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(gc)
	time.Sleep(time.Nanosecond)
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	start := stats.Mallocs
	if _, err = stream.SendHeaders(fields, false); err != nil {
		t.Fatal(err)
	}
	wait(1)
	if _, err = stream.SendData(payload, false); err != nil {
		t.Fatal(err)
	}
	wait(2)
	runtime.ReadMemStats(&stats)
	if n := stats.Mallocs - start; n != 0 {
		t.Fatalf("first native output allocations=%d", n)
	}
	start = stats.Mallocs
	for range 100 {
		want := completed + 1
		if _, err := stream.SendData(payload, false); err != nil {
			t.Fatal(err)
		}
		wait(want)
	}
	runtime.ReadMemStats(&stats)
	if n := stats.Mallocs - start; n != 0 {
		t.Fatalf("allocations across 100 reused native sends=%d", n)
	}
}

func poll(t testing.TB, rt *urex.Runtime, done func() bool) {
	t.Helper()
	due := time.Now().Add(5 * time.Second)
	var backoff iox.Backoff
	backoff.SetMax(time.Millisecond)
	for !done() {
		if !time.Now().Before(due) {
			t.Fatal("protocol deadline")
		}
		err := rt.Poll()
		if err == iox.ErrWouldBlock {
			backoff.Wait()
		} else if err != nil {
			t.Fatal(err)
		} else {
			backoff.Reset()
		}
	}
}

func listen(t testing.TB, rt *urex.Runtime) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	raw, err := ln.(*net.TCPListener).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var fd iofd.FD
	var dupErr error
	if err = raw.Control(func(source uintptr) { original := iofd.FD(source); fd, dupErr = original.Dup() }); err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()
	if dupErr != nil {
		t.Fatal(dupErr)
	}
	if err = rt.ListenFD(int32(fd)); err != nil {
		_ = fd.Close()
		t.Fatal(err)
	}
	return addr
}

func returnTicket(t *testing.T) func(zh2.Ticket) {
	return func(x zh2.Ticket) {
		if err := x.Return(); err != nil {
			t.Error(err)
		}
	}
}

func TestNativeServerIndependentHTTP2(t *testing.T) {
	const path = "/native%2Fhealth?check=a+b"
	var addr string
	var requests, closed int
	rt, _ := native(t, zh2.Options{OnComplete: returnTicket(t), OnClose: func(*zh2.Conn, error) { closed++ },
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			requests++
			target, ok := route.Opening(fields)
			authority, source := target.Authority()
			if !ok || target.Form() != route.Path || target.Method() != "GET" || target.Scheme() != "http" ||
				source != route.PseudoAuthority || authority != addr || target.RawPath() != path {
				t.Errorf("unexpected request fields %v", fields)
			}
			if !end {
				t.Error("GET request did not end")
			}
			if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}, {Name: "content-length", Value: "5"}}, false); err != nil {
				t.Error(err)
			}
			if _, err := s.SendData([]byte("hello"), true); err != nil {
				t.Error(err)
			}
		}})
	addr = listen(t, rt)
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{Protocols: protocols}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	type result struct {
		data    []byte
		err     error
		version int
	}
	done := make(chan result, 1)
	go func() {
		res, err := client.Get("http://" + addr + path)
		if err != nil {
			done <- result{err: err}
			return
		}
		body, err := io.ReadAll(res.Body)
		_ = res.Body.Close()
		done <- result{body, err, res.ProtoMajor}
	}()
	var got result
	poll(t, rt, func() bool {
		select {
		case got = <-done:
			return true
		default:
			return false
		}
	})
	if got.err != nil || string(got.data) != "hello" || got.version != 2 || requests != 1 {
		t.Fatalf("result=%+v requests=%d", got, requests)
	}
	if err := rt.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if closed != 1 {
		t.Fatalf("close notifications=%d", closed)
	}
}

func TestNativeClientIndependentHTTP2(t *testing.T) {
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	payload := bytes.Repeat([]byte("x"), 100000)
	server := &http.Server{Protocols: protocols, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("independent peer did not negotiate HTTP/2")
		}
		_, _ = w.Write(payload)
	})}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	go server.Serve(ln)
	var body []byte
	var ended bool
	rt, _ := native(t, zh2.Options{OnComplete: returnTicket(t), OnReady: func(c *zh2.Conn) {
		if c.Role() != zh2.ClientRole {
			t.Error("incorrect client role")
		}
		_, _, err := c.Request([]zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: ln.Addr().String()}, {Name: ":path", Value: "/native"}}, true)
		if err != nil {
			t.Error(err)
		}
	}, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, end bool) { body = append(body, d.Bytes()...); ended = end }})
	if _, err = rt.Connect("tcp4", ln.Addr().String()); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return ended })
	if !bytes.Equal(body, payload) {
		t.Fatalf("body length=%d", len(body))
	}
}

func TestNativeTunnelResetWhileSiblingReadsSnapshot(t *testing.T) {
	var client *zh2.Conn
	var loan zh2.DataLoan
	var ready, held, reset, ended bool
	var snapshot string
	var update, reply zh2.Ticket
	opts := zh2.Options{EnableConnect: true, Streams: 2}
	opts.OnReady = func(c *zh2.Conn) {
		if c.Role() == zh2.ClientRole {
			client = c
		}
	}
	opts.OnComplete = func(ticket zh2.Ticket) {
		if ticket != update && ticket != reply {
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		}
	}
	opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		if s.Connection().Role() == zh2.ClientRole {
			if s.ID() == 1 {
				ready = s.Tunnel()
			}
			return
		}
		if s.ID() == 1 {
			if _, err := s.SendConnectResponse("200", false); err != nil {
				t.Fatal(err)
			}
			return
		}
		if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
			t.Fatal(err)
		}
		var err error
		reply, err = s.SendData([]byte("snapshot"), true)
		if err != nil {
			t.Fatal(err)
		}
	}
	opts.OnData = func(s zh2.StreamRef, d zh2.DataChunk, end bool) {
		if s.Connection().Role() == zh2.ServerRole {
			var err error
			loan, err = d.Retain()
			if err != nil {
				t.Fatal(err)
			}
			held = true
			return
		}
		snapshot += string(d.Bytes())
		ended = end
	}
	opts.OnReset = func(s zh2.StreamRef, code uint32) {
		if s.Connection().Role() == zh2.ServerRole && s.ID() == 1 && code == zh2.ErrCodeCancel {
			reset = true
		}
	}
	rt, _ := nativeWith(t, h2urex.Options{Residents: 2, Quantum: 1, Core: opts}, nil)
	addr := listen(t, rt)
	if _, err := rt.Connect("tcp4", addr); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return client != nil })
	fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "room"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: addr}, {Name: ":path", Value: "/room"}}
	tunnel, _, err := client.Request(fields, false)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return ready })
	update, err = tunnel.SendData([]byte("update"), false)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return held })
	if err = tunnel.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	fields = []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: addr}, {Name: ":path", Value: "/snapshot"}}
	if _, _, err = client.Request(fields, true); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool {
		r, ok := reply.Observe()
		return reset && ended && ok && r.Done
	})
	if snapshot != "snapshot" || string(loan.Bytes()) != "update" || client.Err() != nil {
		t.Fatalf("snapshot=%q loan=%q connection=%v", snapshot, loan.Bytes(), client.Err())
	}
	for ticket, size := range map[zh2.Ticket]int{update: len("update"), reply: len("snapshot")} {
		r, ok := ticket.Observe()
		if !ok || !r.Done || r.Written != size || r.WireWritten != 9+size || !r.Released {
			t.Fatalf("ticket %+v", r)
		}
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestNativePeerControlsFirstCredit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target int
	}{{"trigger-within-window", 1}, {"trigger-beyond-window", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			var client *zh2.Conn
			var streams [4]zh2.StreamRef // primer, then the three candidates
			var marker zh2.StreamRef
			var prime, opened int
			var acknowledged bool
			var received []uint32
			var primerLoans, probes []zh2.DataLoan
			opts := zh2.Options{Streams: 5, Loans: 8, CommandBytes: 65535, OnComplete: returnTicket(t)}
			opts.OnReady = func(c *zh2.Conn) {
				if c.Role() == zh2.ClientRole {
					client = c
				}
			}
			opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, end bool) {
				if s.Connection().Role() == zh2.ServerRole {
					if s.ID() != marker.ID() {
						opened++
						return
					}
					if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, true); err != nil {
						t.Fatal(err)
					}
				} else if s.ID() == marker.ID() && end {
					acknowledged = true
				}
			}
			opts.OnData = func(s zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
				if s.ID() == streams[0].ID() {
					prime += len(chunk.Bytes())
				} else {
					received = append(received, s.ID())
					if s.ID() == streams[1+tc.target].ID() {
						return
					}
				}
				loan, err := chunk.Retain()
				if err != nil {
					t.Fatal(err)
				}
				if s.ID() == streams[0].ID() {
					primerLoans = append(primerLoans, loan)
				} else {
					probes = append(probes, loan)
				}
			}
			rt, _ := nativeWith(t, h2urex.Options{Residents: 2, Quantum: 1, Core: opts}, nil)
			t.Cleanup(func() {
				for _, group := range [][]zh2.DataLoan{primerLoans, probes} {
					for _, loan := range group {
						if err := loan.Return(); err != nil {
							t.Error(err)
						}
					}
				}
			})
			addr := listen(t, rt)
			if _, err := rt.Connect("tcp4", addr); err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return client != nil })
			fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: addr}, {Name: ":path", Value: "/"}}
			for i := range streams {
				s, _, err := client.Request(fields, false)
				if err != nil {
					t.Fatal(err)
				}
				streams[i] = s
			}
			poll(t, rt, func() bool { return opened == len(streams) })
			if _, err := streams[0].SendData(make([]byte, 65533), false); err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return prime == 65533 })
			for _, s := range streams[1:] {
				if _, err := s.SendData([]byte{'x'}, false); err != nil {
					t.Fatal(err)
				}
			}
			// This ordinary HTTP round trip witnesses service while DATA can be blocked.
			var err error
			marker, _, err = client.Request(fields, true)
			if err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return acknowledged })
			if tc.target == 2 {
				if len(received) != 2 || len(probes) != 2 {
					t.Fatalf("before release: received %v, held %d probe loans", received, len(probes))
				}
				if err := probes[0].Return(); err != nil {
					t.Fatal(err)
				}
				probes = probes[1:]
			}
			poll(t, rt, func() bool { return len(received) == 3 })
			for i, id := range received {
				if id != streams[i+1].ID() {
					t.Fatalf("probe order %v", received)
				}
			}
		})
	}
}

func TestNativePriorityErrors(t *testing.T) {
	var closed int
	rt, _ := native(t, zh2.Options{OnClose: func(_ *zh2.Conn, err error) {
		closed++
		if err != zh2.ErrInvalidPriorityLen {
			t.Errorf("close: %v", err)
		}
	}})
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	peerInput(t, peer, zh2.FramePriority, 0, 1, nil)
	f := peerOutput(t, rt, peer)
	if code, err := zh2.ParseRSTStream(f); f.Type != zh2.FrameRSTStream || f.StreamID != 1 || err != nil || code != zh2.ErrCodeFrameSizeError {
		t.Fatalf("expected stream error: %+v", f)
	}
	// A valid PRIORITY leaves stream 3 idle.
	peerInput(t, peer, zh2.FramePriority, 0, 3, make([]byte, 5))
	peerInput(t, peer, zh2.FramePriority, 0, 3, nil)
	f = peerOutput(t, rt, peer)
	if last, code, _, err := zh2.ParseGoAway(f); f.Type != zh2.FrameGoAway || last != 1 || err != nil || code != zh2.ErrCodeFrameSizeError {
		t.Fatalf("expected connection error: %+v", f)
	}
	poll(t, rt, func() bool { return closed != 0 })
	if closed != 1 {
		t.Fatalf("closed %d times", closed)
	}
}

func TestNativeResetService(t *testing.T) {
	// Make two resets, a response and both grants eligible in one callback.
	var requests []zh2.StreamRef
	opts := zh2.Options{Streams: 4, OnComplete: returnTicket(t)}
	opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, end bool) {
		if end {
			requests = append(requests, s)
		}
	}
	opts.OnData = func(s zh2.StreamRef, _ zh2.DataChunk, _ bool) {
		if s.ID() != 7 || len(requests) != 3 {
			t.Fatalf("DATA on %d after %d requests", s.ID(), len(requests))
		}
		for _, r := range requests[:2] {
			if err := r.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := requests[2].SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
			t.Fatal(err)
		}
	}
	rt, _ := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, Core: opts}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	e := zh2.NewHpackEncoder(4096)
	fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	for _, id := range []uint32{3, 5, 7} {
		flags := uint8(zh2.FlagEndHeaders)
		if id != 7 {
			flags |= zh2.FlagEndStream
		}
		peerInput(t, peer, zh2.FrameHeaders, flags, id, e.Encode(nil, fields))
	}
	peerInput(t, peer, zh2.FrameData, 0, 7, []byte("x"))
	for _, want := range []struct {
		kind uint8
		id   uint32
	}{
		{zh2.FrameWindowUpdate, 0}, {zh2.FrameRSTStream, 1}, {zh2.FrameWindowUpdate, 7},
		{zh2.FrameHeaders, 5}, {zh2.FrameRSTStream, 3},
	} {
		if f := peerOutput(t, rt, peer); f.Type != want.kind || f.StreamID != want.id {
			t.Fatalf("want type %d on %d, got %+v", want.kind, want.id, f)
		}
	}
}

func TestNativeSplitCreditReachesResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed int
	}{{"one-byte-seed", 1}, {"two-byte-seed", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			var client *zh2.Conn
			var primer, a, b, tail zh2.StreamRef
			var held []zh2.DataLoan
			received := make(map[uint32]int)
			replies := make(map[uint32]bool)
			lastB := -1
			release := func(i int) {
				if err := held[i].Return(); err != nil {
					t.Fatal(err)
				}
				held[i] = zh2.DataLoan{}
			}
			respond := func(s zh2.StreamRef) {
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
					t.Fatal(err)
				}
			}
			opts := zh2.Options{Streams: 5, Loans: 16, CommandBytes: 65535, OnComplete: returnTicket(t)}
			opts.OnReady = func(c *zh2.Conn) {
				if c.Role() == zh2.ClientRole {
					client = c
				}
			}
			opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, end bool) {
				if end && s.Connection().Role() == zh2.ServerRole {
					respond(s)
				} else if end {
					replies[s.ID()] = true
				}
			}
			opts.OnData = func(s zh2.StreamRef, d zh2.DataChunk, end bool) {
				loan, err := d.Retain()
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, loan)
				received[s.ID()] += len(d.Bytes())
				if s.ID() == b.ID() {
					lastB = len(held) - 1
					if received[b.ID()] == 2 {
						release(0)
					}
				}
				if s.ID() == tail.ID() {
					if !end || string(d.Bytes()) != "!" {
						t.Fatal("incorrect final body")
					}
					respond(s)
				}
			}
			rt, _ := nativeWith(t, h2urex.Options{Residents: 2, Quantum: 1, Core: opts}, nil)
			t.Cleanup(func() {
				for i, loan := range held {
					if loan.Bytes() != nil {
						release(i)
					}
				}
			})
			addr := listen(t, rt)
			if _, err := rt.Connect("tcp4", addr); err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return client != nil })
			fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
				{Name: ":authority", Value: addr}, {Name: ":path", Value: "/"}}
			open := func(end bool) zh2.StreamRef {
				s, _, err := client.Request(fields, end)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			send := func(s zh2.StreamRef, p []byte, end bool) {
				if _, err := s.SendData(p, end); err != nil {
					t.Fatal(err)
				}
			}
			primer, a, b, tail = open(false), open(false), open(false), open(false)
			base := 65535 - tc.seed - 2
			send(primer, make([]byte, base), false)
			poll(t, rt, func() bool { return received[primer.ID()] == base })
			unit := len(held)
			send(primer, []byte{1}, false)
			send(primer, []byte{2}, false)
			poll(t, rt, func() bool { return received[primer.ID()] == base+2 })
			release(unit)
			send(a, []byte("aa"), false)
			send(b, []byte("bb"), false)
			send(tail, []byte("!"), true)
			poll(t, rt, func() bool { return received[a.ID()] == 2 })
			release(unit + 1)
			if tc.seed == 1 {
				poll(t, rt, func() bool { return received[b.ID()] == 1 })
				marker := open(true)
				poll(t, rt, func() bool { return replies[marker.ID()] })
				if received[b.ID()] != 1 || replies[tail.ID()] || len(held[lastB].Bytes()) != 1 {
					t.Fatal("unexpected progress with one outstanding trigger byte")
				}
				// One additional application release completes the waiting suffix.
				release(lastB)
			}
			poll(t, rt, func() bool { return replies[tail.ID()] })
			if received[b.ID()] != 2 || received[tail.ID()] != 1 {
				t.Fatalf("incorrect completed bodies: %v", received)
			}
		})
	}
}
