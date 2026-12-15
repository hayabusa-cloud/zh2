# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

With `zh2`, a urex service can answer a health probe while another request is still using the same TCP connection. Each request arrives with a `StreamRef` that the handler uses to send its response. A urex client can use the same binding to open streams and receive replies.

On Linux, `code.hybscloud.com/zh2/urex` connects the runtime’s io_uring-backed `ByteStream` and `Driver` to a portable Go core. The core handles HTTP/2 framing, HPACK and flow control in bounded storage for each connection.

## Installation

Install the module with standard Go 1.27 or later. The native examples use cleartext HTTP/2 over TCP on Linux 6.18 or later. Each default urex ring registers 64 MiB of buffers. Allow 128 MiB of locked memory to run both examples under one account, plus room for any rings still closing. [Smaller test configuration](docs/native.md#registered-buffers)

```sh
go get code.hybscloud.com/zh2
```

Standalone builds use the published `urex` version selected in the module manifest. A Go workspace lets you develop both modules together. [Module dependencies](go.mod)

## Native middleware

The service exposes two health probes. For `/ping`, it sends `204 No Content` in a single header block. Passing `true` to `SendHeaders` ends the response with those headers.

```go
pingHeaders := []zh2.Header{{Name: ":status", Value: "204"}}
ping := func(s zh2.StreamRef) error {
	_, err := s.SendHeaders(pingHeaders, true)
	return err
}
```

### Return 200 OK

For `/healthz`, both GET and HEAD return `200` and the same content type. GET also sends `ok` followed by a newline. HEAD can finish as soon as the headers are sent.

```go
okHeaders := []zh2.Header{
	{Name: ":status", Value: "200"},
	{Name: "content-type", Value: "text/plain; charset=utf-8"},
}
body := []byte("ok\n")
health := func(s zh2.StreamRef, headOnly bool) error {
	if _, err := s.SendHeaders(okHeaders, headOnly); err != nil || headOnly {
		return err
	}
	_, err := s.SendData(body, true)
	return err
}
```

### Setup

Define `ping` and `health` in the same setup function. Import `strings` and [`code.hybscloud.com/zh2/route`](route) to select a handler in `OnHeaders`. The server calls it again for trailers, which `route.Opening` skips. Both `/healthz` and `/healthz?live` reach the same handler here. The target borrows its fields until the callback returns.

```go
notFound := []zh2.Header{{Name: ":status", Value: "404"}}
methodNotAllowed := []zh2.Header{
	{Name: ":status", Value: "405"},
	{Name: "allow", Value: "GET, HEAD"},
}
server := zh2.Options{
	OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, _ bool) {
		target, ok := route.Opening(fields)
		if !ok {
			return
		}
		method := target.Method()
		path, _, _ := strings.Cut(target.RawPath(), "?")
		var err error
		switch {
		case target.Form() != route.Path || (path != "/ping" && path != "/healthz"):
			_, err = s.SendHeaders(notFound, true)
		case method != "GET" && method != "HEAD":
			_, err = s.SendHeaders(methodNotAllowed, true)
		case path == "/ping":
			err = ping(s)
		default:
			err = health(s, method == "HEAD")
		}
		if err != nil {
			_ = s.Reset(zh2.ErrCodeInternalError)
		}
	},
	OnComplete: func(t zh2.Ticket) { _ = t.Return() },
}
```

Every accepted write has a ticket. `OnComplete` returns it after the local write finishes. A successful `GET /healthz` uses two tickets, one for the headers and one for the body. If a write cannot be queued, this service resets the affected stream.

To check the site before choosing a path, [wrap the request handler](docs/native.md#routing-a-server-request) with `route.Apply`. The wrapper runs once on the initial headers. DATA and trailers still go to the callbacks for that stream.

To run the handler, import `code.hybscloud.com/zh2` and `code.hybscloud.com/urex` by their package names and alias `code.hybscloud.com/zh2/urex` as `h2urex`.

```go
binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: server})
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
```

After `runtime.Start(ctx)` succeeds, call `runtime.Listen("tcp4", addr)` and keep calling `runtime.Poll()` on the same goroutine. With `addr` set to `127.0.0.1:8080`, try the health check from another terminal.

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:8080/healthz
```

You should see `HTTP/2 200` and a body of `ok` followed by a newline. Change `-i` to `-I` to send HEAD, or use `/ping` to see the empty 204 response. [Client and server examples](urex/example_test.go)

### Check a server from a urex client

A urex client can check the same server with `HEAD /healthz`. Set `addr` to the server’s address, for example `127.0.0.1:8080`, and import `context` and `strconv`. This probe opens one connection. `OnReady` sends the request when the server’s first SETTINGS frame arrives. `OnHeaders` skips `103 Early Hints` and saves the final status. The response can end there or later, even on an empty DATA frame.

```go
request := []zh2.Header{
	{Name: ":method", Value: "HEAD"},
	{Name: ":scheme", Value: "http"},
	{Name: ":authority", Value: addr},
	{Name: ":path", Value: "/healthz"},
}
var (
	status     int
	requestErr error
	complete   bool
	stopped    bool
)
client := zh2.Options{
	OnReady: func(c *zh2.Conn) {
		_, _, requestErr = c.Request(request, true)
	},
	OnHeaders: func(_ zh2.StreamRef, fields []zh2.Header, end bool) {
		complete = end
		for _, field := range fields {
			if field.Name != ":status" {
				continue
			}
			if code, _ := strconv.Atoi(field.Value); code >= 200 {
				status = code
			}
			return
		}
	},
	OnData:  func(_ zh2.StreamRef, _ zh2.DataChunk, end bool) { complete = end },
	OnReset: func(zh2.StreamRef, uint32) { stopped = true },
	OnClose: func(*zh2.Conn, error) { stopped = true },
	OnComplete: func(t zh2.Ticket) {
		result, _ := t.Observe()
		requestErr = result.Err
		_ = t.Return()
	},
}
```

Create the client binding with `h2urex.New(h2urex.Options{Residents: 1, Core: client})` and configure its runtime options as in the server example. A peer can refuse TCP after `Connect` returns, before `OnReady` runs. This probe has its own runtime, so it can record the cause in a urex error handler.

```go
var transportErr error
var events urex.ServeMux
events.OnError(func(_ context.Context, err error) {
	if transportErr == nil {
		transportErr = err
	}
})
handler := binding.Middleware()(&events)
```

Pass `handler` and the configured options to `urex.NewRuntime`. After `Start` succeeds, check the error from `runtime.Connect("tcp4", addr)` and poll on the same goroutine. Give the probe a deadline, back off when `Poll` returns `iox.ErrWouldBlock`, and surface any terminal polling error.

Check `complete` first. Once it’s true, read `status` even if the stream has since reset or the connection has closed. Expect `200` for `/healthz` and `204` for `/ping`. Before completion, a transport error (`transportErr`), a terminal request error (`requestErr`), or a reset or close (`stopped`) ends the probe without a complete response.

To retry a request refused with `iox.ErrWouldBlock` on a healthy connection, save `binding.Endpoint(c)` in `OnReady` and call `binding.Request` on that endpoint once capacity returns. If several requests share a connection, keep a result for each `StreamRef`. [Two requests sharing a connection](docs/native.md#waiting-for-a-response)

## Core API

The binding drives the core on one serialized owner. A successful `Request`, `SendHeaders` or `SendData` copies its input and returns a ticket. On `iox.ErrWouldBlock`, capacity may return and the caller can try again. Once a command is accepted, follow its ticket through completion. `Written` counts locally confirmed DATA bytes. The peer’s response is a separate observation.

| Task | API |
|---|---|
| Provision and start a client or server connection | `NewConn`, `Start` |
| Feed bytes and signal end of input | `Input`, `InputEnd` |
| Open a request, send a response or reset a stream | `Conn.Request`, `StreamRef.SendHeaders`, `SendData`, `Reset` |
| Read a local write result and free its slot | `Ticket.Observe`, `Ticket.Return` |
| Hand output to a transport and report progress | `NextOutput`, `Output.Ready`, `Accept`, `AcceptAfterInput`, `Advance`, `Discard` |
| Keep DATA after the callback and return it later | `DataChunk.Retain`, `DataLoan.Return` |
| Drain, abort or reuse a connection | `Drain`, `Tick`, `Abort`, `Retired`, `Reuse` |
| Check stream admission, delivery and output resumption | `Options.Check` |

The root package also exposes frame, payload, SETTINGS and HPACK helpers. In the native binding, `Configure` selects the wire provider and transport policy. Connection I/O continues even when an application handler filters ordinary notifications. [Native binding guide](docs/native.md)

## Input, output and retention

`Input(p, quantum)` returns the number of bytes consumed. If a callback can abort, check `Conn.Closed()` before deciding whether to continue. Stop parsing a closed connection. On `iox.ErrMore`, pass `p[n:]` on the next turn. On `iox.ErrWouldBlock`, wait for more input. If the supplied bytes end exactly at a HEADERS frame, `Input` can return `nil` while the field block still awaits CONTINUATION.

Header fields and DATA are borrowed for the duration of their callbacks. Copy any headers you need later. `DataChunk.Retain` copies DATA into separate storage, leaving transport input free for control frames. Return the loan exactly once, including after a reset or close.

When driving output directly, check `Output.Ready` just before submission. Once the transport accepts the bytes, call `Accept`. If you have queued peer input, use `AcceptAfterInput(pending)` with the unread byte count. Call `Advance(n, err)` when the transport releases the bytes. If new SETTINGS block a DATA frame before submission, `Discard` frees the output for control frames and keeps the DATA command queued. [Core execution contract](docs/core.md)

## CONNECT and shutdown

The native binding starts cleartext HTTP/2 with the connection preface (prior knowledge). HTTPS requires a separate TLS byte-stream binding that negotiates `h2` with ALPN. HTTP/1 Upgrade and server push fall outside the supported profile.

Ordinary CONNECT and RFC 8441 Extended CONNECT both open tunnels. Set `EnableConnect` on the server to advertise Extended CONNECT. The client can use it as soon as it receives that setting. The server enters the tunnel when it accepts the successful 2xx headers for output. The client enters when it receives and validates them. `StreamRef.Tunnel` reports this state. A higher-level protocol such as WebSocket checks its own handshake.

To shut down gracefully, call `Conn.Drain(deadline)` while the transport can still write, then keep polling as accepted streams finish. Draining closes admission to new requests and keeps the first nonzero deadline. If `Runtime.Shutdown` returns `urex.ErrDrainTimeout` with tickets or DATA loans outstanding, return them and retry `Shutdown` on the same runtime.

## Verification and performance

Run `go test -count=1 .` for the portable core. On Linux 6.18 or later with io_uring and loopback available, run `go test -race -count=1 ./...` to exercise the native binding as well. [Test commands](agents/verification.md)

The benchmark workflow measures a complete HTTP/2 exchange, frame encoding and the cost of waking and polling the native driver. Each run records timings, allocations and host details. The binding copies output into urex-owned buffers. Measure connection setup separately from work on an open connection. [Benchmarks and allocation checks](docs/performance.md)

[Moving a urex handler to HTTP/2](docs/migration.md) · [Contributor guide](AGENTS.md)
