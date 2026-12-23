# Using zh2

- Use [zh2/urex](docs/native.md) for HTTP/2 over cleartext TCP on Linux. Call `binding.Configure` and mount `binding.Middleware()` once before `urex.NewRuntime`.
- For [server routing](agents/README.md#send-a-response), wrap `zh2.Options.OnHeaders` with [`route.Handler.Wrap`](route/handler.go) before creating the binding.
- If you own the transport, use the [portable core](agents/README.md#driving-a-transport) for framing, HPACK and flow control.

Keep each connection and its handles on one serialized owner. Application callbacks may submit commands, reset streams, drain or abort. [Copy or retain data](agents/README.md#keep-received-data) you need after the callback. Return before driving I/O again. Keep `Check` pure and use `Wake` to schedule work. Neither may reenter the core.

## One request, two results

A successful [`Request`](agents/README.md#handling-a-request) copies the headers and returns two handles. The response can arrive before the write finishes.

- In `OnComplete`, inspect the write with `Ticket.Observe` and call `Ticket.Return` once, even if the caller stopped waiting. A write error can be the [only result of a failed opening](docs/native.md#waiting-for-a-response).
- Match replies by the full `StreamRef`. Save the final status and wait for `END_STREAM`. If interrupted first, take the reset code from `OnReset` or the [connection cause](agents/README.md#ending-a-connection) from `OnClose`.

## Compose operations

Choose the roles that explain progress, ownership and when to resume. See [two HEAD requests on one connection](agents/README.md#two-requests-one-open-stream).

- [iox](https://code.hybscloud.com/iox) separates byte progress from the decision to wait or continue.
- [kont](https://code.hybscloud.com/kont) holds an action that can resume at most once.
- [tempo](https://code.hybscloud.com/tempo) tracks how events change each stream’s result.
- [cove](https://code.hybscloud.com/cove) checks whether the current conditions permit an action.
- [takt](https://code.hybscloud.com/takt) advances ready work on the owner’s event loop.
- [sess](https://code.hybscloud.com/sess) specifies the order of each participant’s sends, receives and local close.

For complex code tasks, use [Koto](https://code.hybscloud.com/Koto) to lift the specification, design and reduce the solution, prove essential properties and compile the supported parts to Go with `code.hybscloud.com`.

## Verify

With Go 1.27+, run `go test -count=1 -timeout=120s -run '^ExampleConn_Request$' .` without a socket. On Linux 6.18+ with `io_uring` and loopback, run the [health check](README.md#run-the-health-check). [Focused tests](agents/verification.md) · [Performance](docs/performance.md)
