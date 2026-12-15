# Connection invariants

- **Admission.** `Request`, `SendHeaders` and `SendData` accept a whole command or none of it. On `iox.ErrWouldBlock`, retry when capacity returns. On success the core has copied the arguments. Observe the ticket and return it once complete.
- **Input.** Consume the byte count from `Conn.Input` even on error. Check `Conn.Closed()` after callbacks that can abort. Stop parsing on closure. On `iox.ErrMore`, keep the unread suffix for the next turn. On `iox.ErrWouldBlock`, wait for more bytes.
- **Receive order.** Use the first byte of each frame to check its size limit, SETTINGS acknowledgments, stream openings and receive credit. Keep the Extended CONNECT decision from the opening HEADERS through the last CONTINUATION.
- **Field blocks.** Keep HEADERS and CONTINUATION contiguous on one stream through END_HEADERS. Each direction has a connection-wide HPACK table. Decode a complete block even when stream policy suppresses delivery. Later streams can reference its entries.
- **Output and credit.** Check `Output.Ready` before transport submission. On admission, call `Accept` or use `AcceptAfterInput` with the total unread byte count. DATA charges both flow-control windows once for its full payload, including padding. After transport release, call `Advance` with the exact written prefix and error. Retry only the unwritten suffix after a partial write with `iox.ErrWouldBlock`.
- **Routing.** Select once on the server opening. Delegate once or handle the request. Match later events by `StreamRef` and retry only the refused command. [Request middleware](../docs/native.md#routing-a-server-request)
- **Borrows.** Copy any header names and values that must outlive `OnHeaders`. For DATA needed after `OnData`, call `DataChunk.Retain` during the callback. Return the loan once, even after reset or connection closure.
- **CONNECT.** The server opens the tunnel when the core accepts its successful response headers for output. The client opens it when the core receives and validates those headers.
- **Native identity and shutdown.** For deferred requests, save the endpoint from `Binding.Endpoint` in `OnReady` and use `Binding.Request`. A later connection can reuse the core address. Drive `Conn.Drain` before graceful runtime shutdown. Reuse the core only when `Conn.Retired` reports that outstanding output, callback borrows, tickets, loans and any close notification have settled.

[Core contract](../docs/core.md) · [Native binding](../docs/native.md) · [Tests](verification.md)
