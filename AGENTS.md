# Working with zh2

The root package owns HTTP/2 framing, HPACK, stream state and flow control for both clients and servers. The Linux `zh2/urex` binding drives each connection on its urex owner. Use standard Go 1.27 or later.

Keep connection calls serialized. Application callbacks may submit commands, reset streams, drain or abort. Return from the callback before driving input, output or connection reuse. Keep `Options.Check` and `Wake` non-reentrant.

See the [connection invariants](agents/README.md) and [test commands](agents/verification.md). The [core API](docs/core.md) and [native binding guide](docs/native.md) describe each operation in detail.
