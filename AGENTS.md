# Using zh2

Use [zh2/urex](docs/native.md) for HTTP/2 clients and servers on Linux and [zh2/route](docs/native.md#routing-a-server-request) for request handlers. If you own the byte transport, use the [portable core](docs/core.md) for framing, header compression (HPACK) and flow control.

Keep each connection and its handles on one owner. Callbacks can submit commands, reset streams, drain or abort. Return before driving I/O again. Keep `Check` and `Wake` non-reentrant.

## One request, two results

A successful `Request` copies the headers. Return the `Ticket` once the local write completes, even if the caller has stopped waiting. Match replies and resets by the full `StreamRef`. Save the final status and wait for `END_STREAM` before reporting a complete response.

For a deferred request, save the `urex.Endpoint` from `Binding.Endpoint` in `OnReady` and use `Binding.Request`. A later connection can reuse the core pointer. [Retries, buffers and shutdown](agents/README.md)

The [HEAD example](urex/response_session_test.go) shows how two callers can wait independently on one connection.

- Use [sess](https://code.hybscloud.com/sess) to describe each caller’s send, receive and local close.
- Keep the [kont](https://code.hybscloud.com/kont) suspension until the send succeeds or the caller abandons it.
- Use [iox](https://code.hybscloud.com/iox) to recognize `ErrWouldBlock` and retry only the refused command when capacity returns.
- Recheck permission with [cove](https://code.hybscloud.com/cove) before each attempt.
- Use [tempo.Both](https://code.hybscloud.com/tempo) to track each stream’s first terminal result independently.
- Use [takt](https://code.hybscloud.com/takt) to advance the waiting caller on the event loop.

For complex tasks, use [Koto](https://code.hybscloud.com/Koto) to lift the specification, design and reduce the solution, prove essential properties and compile the supported parts to Go with `code.hybscloud.com`.

## Verify

With Go 1.27+, run `go test -count=1 -timeout=120s -run '^ExampleConn_Request$' .` to check command ownership without a socket. On Linux 6.18+ with `io_uring` and loopback, try the [health check](README.md#run-the-health-check) and [response tests](agents/verification.md). [Performance checks](docs/performance.md)
