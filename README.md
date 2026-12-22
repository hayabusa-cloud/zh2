# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

HTTP/2 clients and servers in Go.

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

## Overview

Package `zh2` implements HTTP/2 in Go with a portable protocol core and a native Linux binding.

Each request and its response share a stream. HTTP/2 carries many streams over one TCP connection, so a server can answer a health check while it sends a file. The client can use the health check result as soon as that stream ends, even if the file transfer is still in progress.

On Linux, [urex](https://code.hybscloud.com/urex) runs HTTP/2 on its existing `io_uring` event loop. The `zh2/urex` binding uses `ByteStream` for I/O and `Driver` to advance each connection’s protocol state.

| Package | Responsibility |
|---|---|
| [`code.hybscloud.com/zh2/urex`](urex) | Handles accepted connections as a server and outbound connections as a client. |
| [`code.hybscloud.com/zh2/route`](route) | Reads the request target from the initial headers and composes routing middleware. |
| [`code.hybscloud.com/zh2`](docs/core.md) | Handles framing, HPACK header compression, and flow control in bounded memory per connection. A transport supplies bytes and reports write progress. |

## Installation

The native urex binding requires Linux 6.18 or later with `io_uring` enabled. From your Go module, install the binding with the standard Go toolchain (Go 1.27 or later).

```sh
go get code.hybscloud.com/zh2/urex
```

The server example uses `zh2/route` and requires [zh2](go.mod) v0.1.0 or later.

## Run the health check

From the root of this repository, start the [example server](examples/health/main_linux.go).

```sh
go run ./examples/health
```

When you see `Listening on 127.0.0.1:8080`, open a second terminal in the same directory and run the [client](examples/health/probe_linux.go).

```sh
go run ./examples/health -probe
```

The client prints `HEAD /healthz 200` and exits. If your copy of curl supports HTTP/2, use it to compare GET and HEAD.

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/healthz
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

Both requests to `/healthz` return `HTTP/2 200`. GET includes the text `ok` in the body. HEAD returns the same headers without a body. The `/ping` endpoint returns `HTTP/2 204`. Press Ctrl+C in the first terminal to stop the server.

The example registers 256 KiB of fixed buffers per ring. The urex default is 64 MiB per ring, or 128 MiB for two rings. Allow extra locked memory for queues and rings still closing. See [registered buffers](docs/native.md#registered-buffers).

The examples start HTTP/2 directly over cleartext TCP (prior knowledge). HTTPS requires a separate TLS transport that negotiates `h2` via ALPN. HTTP/1.1 Upgrade and server push are unsupported.

## Server

The server accepts GET and HEAD on two health check endpoints. `/ping` returns `204 No Content`. `/healthz` returns `200 OK` with the body `ok\n` for GET and the same headers without a body for HEAD.

`serve` registers a callback that prints the address when the server starts listening. It passes the event handler to `serveHTTP2`.

```go
func serve(ctx context.Context, addr string, opts urex.RuntimeOptions) error {
	var events urex.ServeMux
	events.OnListen(func(context.Context, urex.Listener) {
		fmt.Println("Listening on", addr)
	})
	return serveHTTP2(ctx, addr, opts, &events)
}
```

The [`serveHTTP2` function](examples/health/main_linux.go) starts by defining a `route.Handler`. It reads the request target and sends the response on the same stream.

```go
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
```

The last send sets the end-of-stream flag. For `HEAD /healthz`, pass `true` to `SendHeaders`. For `GET /healthz`, pass it to `SendData` with the response body.

Each successful call queues a copy of its input and returns a ticket for the local write. The server returns each ticket in `OnComplete` to free the command slot.

The rest of `serveHTTP2` connects the handler to the runtime. `h2urex` is the import alias for `zh2/urex`. `Residents: 32` reserves space for 32 connections, each with its own streams. `main` supplies the context, address and runtime options.

```go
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
```

### Routing and backpressure

The handler matches the path without decoding it. Splitting `RawPath()` at the first `?` lets `/healthz?live` match `/healthz` while preserving escaped separators such as `%2F`.

`handle.Wrap(nil)` routes each request once, when its initial headers arrive. Trailers bypass the handler. Use `route.Apply` for [request middleware](docs/native.md#routing-a-server-request), such as an authority check, and `urex.Apply` for transport events.

The example resets the stream on a send error. To wait for capacity instead, keep the `StreamRef` and the input to the command that could not be queued. For example, if `SendHeaders` succeeds but `SendData` returns `iox.ErrWouldBlock`, retry only `SendData` when a slot opens.

## Client

The [`probe` function](examples/health/probe_linux.go) sends one `HEAD /healthz` request. The `:authority` field holds the server address. Put the escaped path and optional query string in `:path`. The callbacks save the numeric status in the function’s named result, `status`.

When the server’s first SETTINGS frame arrives, `OnReady` saves the endpoint and schedules the first attempt. If the TCP connection is refused, `events.OnError` can report the failure before HTTP/2 starts.

```go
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
```

Expect `status == 200`. The client skips informational responses such as `103 Early Hints` and records the final status. The response is complete only when `END_STREAM` arrives with the final headers, an empty DATA frame, or trailers.

The probe reserves one connection with `h2urex.New(h2urex.Options{Residents: 1, Core: client})`. After `Configure`, it passes `binding.Middleware()(&events)` and the configured options to `urex.NewRuntime`.

One goroutine calls `Start` and `Connect`, then polls until the probe finishes or its five-second deadline expires. After each `Poll`, the probe checks `complete` before `failure`. A connection close later in the same poll leaves the completed response intact.

The server can temporarily set its stream limit to zero. If `binding.Request` returns `iox.ErrWouldBlock`, the probe keeps the request pending. `Wake` signals the loop to try again. Once the request is accepted, later wakes cannot send it again.

```go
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
```

When `Poll` returns `iox.ErrWouldBlock`, the probe calls `Wait` on an [iox](https://code.hybscloud.com/iox) `Backoff` to avoid spinning. It calls `Reset` on progress. The same goroutine calls `Shutdown`.

### Sharing a connection

The local write can finish before or after the peer replies. When several requests share a connection, keep both handles returned by a successful `Request`.

| Handle | Use |
|---|---|
| `zh2.StreamRef` | Keep the full reference to match response headers, DATA, and resets to the request. |
| `zh2.Ticket` | Check the local write result with `Observe` in `OnComplete`, then call `Return` exactly once. This frees a command slot even while the response is pending. |

The runtime can reuse a `*zh2.Conn` for a new connection. To send another request later on the original connection, save the endpoint returned by `binding.Endpoint(c)` in `OnReady` and pass it to `binding.Request`.

In the [two-request example](docs/native.md#waiting-for-a-response), the peer allows one open stream. Returning the ticket for `HEAD /left` frees the client’s only command slot. Even after the client receives `200`, calling `Request` for `HEAD /right` still returns `iox.ErrWouldBlock`. The retry succeeds when an empty DATA frame ends the first stream.

Each caller uses [sess](https://code.hybscloud.com/sess) to describe its send and receive. [kont](https://code.hybscloud.com/kont) keeps the blocked send pending and [cove](https://code.hybscloud.com/cove) checks permission on each attempt. [tempo](https://code.hybscloud.com/tempo) records the result for each stream so [takt](https://code.hybscloud.com/takt) can resume the corresponding caller.

## Connection lifecycle

Keep connection calls on the goroutine that drives the runtime. Application callbacks can submit commands and reset streams. Wait for the callback to return before polling again.

Filtering transport events leaves the HTTP/2 driver active. To control which protocol operations are allowed, use `zh2.Options.Check`. The check must be free of side effects. Neither `Check` nor `Wake` may call back into the core.

- **Buffers.** Header fields, route targets, and DATA are borrowed during callbacks. Copy any header names and values you need later. To keep DATA, call `DataChunk.Retain` in `OnData`. A successful call copies the payload and holds its flow-control credit until you call `DataLoan.Return`. Return each loan exactly once, even after a reset or close.
- **[CONNECT tunnels](docs/core.md#input-and-guards).** Ordinary CONNECT requires a host and port. For Extended CONNECT, set `EnableConnect` on the server and wait for the client to receive the setting. Omit `Content-Length` in both cases. `StreamRef.Tunnel()` returns true on the server once it accepts the 2xx headers for output and on the client once it validates them.
- **[Graceful shutdown](docs/native.md#shutdown).** Call `Conn.Drain(deadline)` on each connection to stop admitting requests and send GOAWAY. Keep polling until the connections close, then call `Runtime.Shutdown`. On `urex.ErrDrainTimeout`, return outstanding tickets and loans and retry shutdown on the same runtime.

## Portable core

The urex binding drives the core automatically. If you provide your own transport, install the core with `go get code.hybscloud.com/zh2`. Initialize each connection with `NewConn` and `Start`, then follow the [core contract](docs/core.md#binding-algorithm).

| Operation | Caller responsibility |
|---|---|
| `Input(p, quantum)` | The core consumes `p[:n]` even on error. Stop parsing if `Conn.Closed()` is true. On `iox.ErrMore`, keep `p[n:]` for the next turn. On `iox.ErrWouldBlock`, wait for more bytes. A header block may still need CONTINUATION even when the call returns `nil`. Signal EOF with `InputEnd`. |
| `NextOutput` | Recheck `Output.Ready` immediately before submission. If new SETTINGS block a prepared DATA frame, `Discard` releases the output and keeps the command queued. |
| `Accept`, `AcceptAfterInput` | When the transport accepts output, call `Accept` if the input queue is empty. Otherwise pass the unread peer byte count to `AcceptAfterInput(pending)`. |
| `Advance(n, err)` | After the transport releases the buffer, report the exact wire byte count and error. `Result.Written` counts only the DATA payload bytes confirmed locally. |
| `Reuse` | Reuse a connection only after `Conn.Retired()` returns true. |

## Verification

Run the portable tests from the module root.

```sh
go test -count=1 -timeout=120s . ./route ./internal/slots
```

On Linux with `io_uring` and loopback available, run the full suite with the race detector.

```sh
go test -race -count=1 -timeout=120s ./...
```

The binding copies output into urex-owned buffers. Measure connection setup separately from exchanges on an open connection. [Test guide](agents/verification.md) · [Benchmarks and allocations](docs/performance.md)

[Client and server examples](urex/example_test.go) · [Migrating a urex handler](docs/migration.md) · [Caller guide](AGENTS.md)

## License

[MIT](LICENSE) · ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
