# Working with zh2

Keep HTTP/2 framing, HPACK, streams and flow control in the portable core. The Linux `zh2/urex` binding drives client and server connections on the urex owner. Use standard Go 1.27+.

Serialize connection calls. Callbacks may submit commands, reset streams, drain or abort. Drive input and output after callbacks return. Reuse only retired connections (`Conn.Retired`). Keep `Options.Check` and `Wake` non-reentrant.

- `Conn.Input` consumes `p[:n]` even on error. Check `Conn.Closed()` after callbacks that can abort. Stop parsing on closure. On `iox.ErrMore`, keep `p[n:]` for the next turn. On `iox.ErrWouldBlock`, wait for bytes.
- Retry commands refused with `iox.ErrWouldBlock` when capacity returns. Return each accepted command’s ticket exactly once on completion. Match peer responses by `StreamRef`.
- Recheck `Output.Ready` just before submission. On admission, call `Accept` or, with queued input, `AcceptAfterInput(pending)`. After release, pass the written count and error to `Advance`.
- Copy header names and values kept past `OnHeaders`. For DATA needed later, call `DataChunk.Retain` in `OnData`. Return the loan once, even after reset.
- For deferred requests, save the `urex.Endpoint` from `Binding.Endpoint` in `OnReady`. Call `Binding.Request` on the same owner. A later connection can reuse the core pointer.

Prefer bounded buffers allocated at setup. Check allocations on first use and reuse. [Performance checks](docs/performance.md)

## Checks

Run `go test -count=1 . ./route ./internal/slots` for the portable packages, including fragmented exchanges. On Linux 6.18+ with io_uring and loopback, run `go test -race -count=1 ./...` for the full stack. [Test commands](agents/verification.md)

[Connection invariants](agents/README.md) · [Core API](docs/core.md) · [Native binding](docs/native.md)
