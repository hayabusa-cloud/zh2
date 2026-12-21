# Connection invariants

## Handling a request

- Route the initial server headers once. Handle the request or delegate once during the callback. Match subsequent events by the full `StreamRef`. [Request middleware](../docs/native.md#routing-a-server-request)
- `Request`, `SendHeaders` and `SendData` copy the entire command on success. On `iox.ErrWouldBlock`, keep the refused input. If only DATA was refused, retry only `SendData`. For a blocked request, recheck capacity on the next wake.
- Observe each completed ticket and return it once. This frees a command slot. The peer’s stream limit can still prevent another request. [Two callers sharing a connection](../docs/native.md#waiting-for-a-response)
- Copy header names and values you keep past `OnHeaders`. A successful `DataChunk.Retain` during `OnData` copies the bytes and holds flow-control credit. Return each loan once, even after reset or connection closure.
- A CONNECT tunnel opens on the server when the core accepts its successful response headers for output and on the client when it validates them.

## Driving a transport

[zh2/urex](../docs/native.md) handles these steps. For a custom transport, follow the [binding algorithm](../docs/core.md#binding-algorithm).

- Consume `p[:n]` from `Conn.Input` even on error. Stop parsing if a callback closed the connection. While open, keep `p[n:]` for another turn on `iox.ErrMore` and wait for more bytes on `iox.ErrWouldBlock`.
- Recheck `Output.Ready` before each submission. On acceptance, call `Accept` or pass the total unread peer byte count to `AcceptAfterInput`. DATA charges both windows once for its entire payload, including padding.
- After transport release, call `Advance(n, err)` with the exact wire byte count and error. If it returns `iox.ErrWouldBlock`, reacquire `Output.Bytes()` for the remaining suffix.

The core uses the first byte of each frame to check size limits, SETTINGS acknowledgments, stream openings and receive credit. It preserves the Extended CONNECT decision through the last CONTINUATION. Keep HEADERS and CONTINUATION contiguous through END_HEADERS. Each direction shares one HPACK table across streams, so the core decodes field blocks even when policy suppresses delivery.

## Ending a connection

Call `Conn.Drain` before [graceful runtime shutdown](../docs/native.md#shutdown). Keep processing completions and returning tickets and loans. Reuse a core only when `Conn.Retired()` confirms that output, callback borrows, tickets, loans and close notifications have settled.

[Core contract](../docs/core.md) · [Native binding](../docs/native.md) · [Tests](verification.md)
