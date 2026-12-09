[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

# zh2

HTTP/2 for clients and servers owned by a urex runtime, with a bounded Go 1.27+ protocol core.

The root package owns frames, HPACK, streams, flow control and CONNECT. It performs no I/O and imports no runtime. The Linux `code.hybscloud.com/zh2/urex` binding realizes that core through one urex ByteStream and Driver. TCP, TLS/ALPN, WebSocket framing and application routing remain with their respective owners.

## Setup

Standalone builds of the native binding use the published `urex` release selected by [go.mod](go.mod). To develop both modules together, use a Go workspace.

The core and native binding build with the standard Go toolchain, version 1.27 or later. The native binding runs on Linux 6.18 or later and directly supports cleartext HTTP/2 prior knowledge. Secure use requires a separate qualified TLS/ALPN byte binding. HTTP/1 Upgrade and server push are outside this implementation.

## Native middleware

This server answers each request with HTTP status 204. It imports `code.hybscloud.com/urex` and `code.hybscloud.com/zh2` by their package names, and `code.hybscloud.com/zh2/urex` as `h2urex`.

```go
response := []zh2.Header{{Name: ":status", Value: "204"}}
binding, err := h2urex.New(h2urex.Options{
	Residents: 32,
	Core: zh2.Options{
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, _ bool) {
			for _, field := range fields {
				if field.Name == ":method" {
					if _, err := s.SendHeaders(response, true); err != nil {
						_ = s.Reset(zh2.ErrCodeInternalError)
					}
					return
				}
			}
		},
		OnComplete: func(ticket zh2.Ticket) { _ = ticket.Return() },
	},
})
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

Call `Start`, then `Listen` for incoming server connections or `Connect` for outgoing client connections. Drive `Poll` on the same owner.

Incoming connections use the server role; outgoing connections use the client role. In `OnReady` a client can call `Conn.Request` immediately, or save `binding.Endpoint(core)` and use `binding.Request` on the same owner later. [Client and server examples](urex/example_test.go) show cold assembly and request creation.

`Configure` selects the single wire provider and transport Policy. `Middleware` attaches a fixed service graph; its owner lifecycle remains active when ordinary Handler observers are filtered. Typed stream guards run at the actual protocol edges, independently of transport Policy. [Binding guide](docs/native.md).

The [two-request example](docs/native.md#waiting-for-a-response) shows how each caller receives its response after its stream retires.

## Core API

| Surface | Purpose |
|---|---|
| `NewConn(ServerRole/ClientRole, Options)` | Provision bounded connection storage |
| `Start`, `Input`, `InputEnd` | Explicit activation and counted input |
| `Request`, `StreamRef.SendHeaders/SendData/Reset` | Client requests and stream commands |
| `Ticket.Observe/Return` | Local completion and command capacity return |
| `NextOutput`, `Output.Ready/Accept/Advance/Discard` | Immutable output and exact host feedback |
| `DataChunk.Retain`, `DataLoan.Return` | Explicit DATA retention and credit return |
| `Drain`, `Tick`, `Abort`, `Retired`, `Reuse` | Protocol shutdown and resource retirement |
| `Options.Check` | Typed admission, delivery and resume guards |
| Frame, payload, SETTINGS and HPACK helpers | Standalone wire building blocks |

Serialize calls on one owner. Constructors allocate execution storage; accepted commands copy their complete input into it. An error from admission accepts nothing. Once accepted, a command owns its remaining output: observe its ticket instead of retrying the original command. `Written` counts local DATA progress; it never proves remote application receipt.

## Input, output and retention

`Input(p, quantum)` reports the consumed prefix `p[:n]`. On `ErrMore`, pass `p[n:]` to the next service turn. On `ErrWouldBlock`, wait for more input bytes. A complete HEADERS frame can consume the last supplied byte and return `nil` while its field block awaits CONTINUATION.

Header fields and DATA are callback-scoped borrows. `DataChunk.Retain` copies into separately provisioned storage; return the loan exactly once, including after reset or connection closure. Retention never pins the raw transport input needed for control frames.

A standalone binding checks `Output.Ready` immediately before host admission, calls `Accept` after successful admission, and calls `Advance(n, err)` only after the host releases those bytes. An unadmitted DATA reservation blocked by new SETTINGS can be discarded back to its command so control output proceeds. [Execution contract](docs/core.md).

## CONNECT and shutdown

The engine supports ordinary CONNECT and RFC 8441 Extended CONNECT. A server enables Extended CONNECT with `EnableConnect`. The client can send it as soon as it receives the enabling setting. On the server, the tunnel opens when the core accepts the successful 2xx response for output. On the client, it opens when the core receives and validates that response. `StreamRef.Tunnel` reports whether the tunnel is open. A higher-level protocol such as WebSocket checks its own handshake.

Call `Conn.Drain(deadline)` while the transport can still accept output. It rejects new requests and lets accepted work finish. The first nonzero deadline supplied to `Drain` stays in effect. If outstanding tickets or DATA loans cause `Runtime.Shutdown` to return `urex.ErrDrainTimeout`, return them and retry `Shutdown` on the same runtime.

## Verification and performance

Run `go test -count=1 .` for the portable core. The native tests exercise io_uring and loopback on Linux 6.18 or later. [Test commands](agents/verification.md).

The native binding copies HTTP/2 output into urex-owned buffers. Measure connection setup separately from exchanges on a provisioned connection. [Benchmarks and allocation checks](docs/performance.md).

[Moving a urex handler to HTTP/2](docs/migration.md) · [Contributor guide](AGENTS.md)
