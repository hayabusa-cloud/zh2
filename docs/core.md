# Core execution contract

`NewConn` fixes the role and capacities. `Start` follows transport establishment and queues the appropriate preface/settings without invoking application callbacks. `OnReady` observes the peer's valid initial SETTINGS. It does not mean that a request or remote application action completed.

All calls use one serialized owner. Application callbacks may submit commands, reset streams, drain or abort. They must not reenter Start, Reuse, input or output service. Guards and Wake callbacks must not issue commands or reenter the core. Cold construction and reuse are explicit.

## Capacity and admission

Zero options select bounded defaults. Each queued command reserves room for copied fields and data. Each connection reserves one `HeaderBlockBytes` buffer per direction, so a large incoming field section can arrive while an outgoing one awaits a CONTINUATION. `HeaderBytes` limits an uncompressed field section, including the 32-byte per-field accounting overhead.

Outgoing command admission also honors the peer's advertised `SETTINGS_MAX_HEADER_LIST_SIZE`. The initial peer setting permits any size within local capacity. An explicit zero permits only an empty field section, such as empty trailers. To encode that zero with `ConnSettings`, set `MaxHeaderListSizeSet` to true. [RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)

The input buffer accepts the configured `MaxFrameSize`. Each DATA loan reserves `min(MaxFrameSize, 65535)` payload bytes. The connection starts with 65,535 bytes of receive credit and replenishes that credit as data is consumed or returned. Size the stream, command and loan counts for the application's concurrency and memory budget.

`Request`, `SendHeaders` and `SendData` validate the command and reserve all the space it needs before changing stream state. Errors leave the command unaccepted. Capacity that may return yields `iox.ErrWouldBlock`; a command exceeding fixed limits yields `ErrCapacity`. Accepted sources have been copied and may be reused immediately. Keep and return every ticket, or install OnComplete to return tickets after observing their results.

Logical stream state includes accepted commands. This prevents output after an accepted END_STREAM even when that command is waiting for peer credit. Ticket completion follows all mapped bytes, including the final CONTINUATION. Written counts DATA bytes; WireWritten includes framing and partial progress on failure. Neither is peer receipt.

`Request` reserves concurrency at admission. An opened stream holds its slot until both directions close and final output settles, or a reset releases it. A completed ticket or retained DATA loan can outlive that slot. [HTTP/2 stream concurrency](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1.2)

A lower `SETTINGS_MAX_CONCURRENT_STREAMS` can park a request even after the core prepares its first HEADERS. The same ticket follows the request. If the transport already accepted the first HEADERS, the field block finishes before the SETTINGS acknowledgment. Input, output completion or a later settings change can let a parked request proceed. When a final response frees a slot, the core calls `Wake` so the binding can send the next request, even while the application holds the final DATA.

## Binding algorithm

1. Consume the byte count returned by `Input`. On `iox.ErrMore`, schedule the remaining input for another turn. On `iox.ErrWouldBlock`, wait for more input.
2. Call `NextOutput`. It returns the same `Output` while that output is outstanding.
3. Check `Ready` immediately before each submission of `Output.Bytes()`. If it returns `(false, nil)`, call `Discard` so other eligible output can proceed. If it returns an error, discard unadmitted output or settle admitted output after host release.
4. If the host refuses a submission with `iox.ErrWouldBlock`, keep the output and recheck `Ready` when capacity returns. On a terminal refusal, call `Conn.Abort(err)`. Discard an output the host never admitted. If the host previously admitted this output and all earlier receipts have been accounted for, call `Advance(0, err)` for the refused submission.
5. On host admission, call `Accept`. It charges DATA send credit once and exposes advertised receive credit. The peer may reply before the local write completes.
6. When the host releases the bytes, call `Advance(n, err)` once with the wire byte count from that submission. On a live connection, if `err` is nil or matches `iox.ErrWouldBlock`, `Advance` returns nil when the whole output is confirmed. If bytes remain, it returns `iox.ErrWouldBlock` and `Output.Bytes()` exposes just that suffix. A terminal write error records the confirmed prefix before closing the connection.

For example, if urex confirms the first 8,192 bytes of a DATA frame, nine of them are its frame header. For a command starting at that frame, the ticket reports `WireWritten == 8192` and `Written == 8183`. A terminal refusal of the next submission preserves both counts.

Peer RST_STREAM withdraws a response or trailer block whose first HEADERS still awaits transport admission. Ready and Accept return ErrStreamReset. The borrow remains readable until Discard, which settles the ticket with zero wire bytes. Once the transport accepts the first HEADERS, the sender finishes the contiguous CONTINUATION sequence on a live connection and accounts for the bytes written. Peer reset also withdraws private stream credit and pending reset output. Connection credit remains eligible. [RFC 9113 §4.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-4.3) · [§6.4](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.4)

A local `StreamRef.Reset` also withdraws private stream output. If the transport has yet to accept a client's opening HEADERS, the peer sees neither the request nor a reset. Once the transport accepts the opening, even before the first write receipt, the sender finishes the field block and sends RST_STREAM while the connection remains live. A reset on an established stream can still withdraw a later response or trailer block awaiting admission. Repeating the local reset preserves the first reset code.

Peer GOAWAY can likewise withdraw a request opening. After withdrawing any encoded field block, the sender resynchronizes the HPACK tables in the next transmitted field block.

Once the transport accepts a DATA frame, it must finish writing that frame or abort the connection. Withdrawing unadmitted DATA preserves send credit. Insufficient credit keeps the command pending. A terminal error completes it. The connection reserves separate control storage and terminates if that storage is exhausted.

Preparing DATA leaves both send windows unchanged. If the peer reduces credit below the prepared payload, `Ready` returns `false, nil` before calling the resume guard. Call `Discard` to let the core prepare a smaller frame or wait for credit. Once the host admits the frame, `Accept` charges the payload once, even across partial writes. Incoming WINDOW_UPDATE and SETTINGS enforce the 31-bit window limit directly. A stream update overflow resets that stream. A connection update or SETTINGS overflow fails the connection.

Several loan returns can produce one connection WINDOW_UPDATE, or separate increments if output is serviced between returns. Each received increment authorizes that many additional DATA bytes. Applications that depend on knowing when a particular group of returns has finished need an ordered application observation, such as a response issued after the group. [RFC 9113 §6.9](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9)

The stream send window remains live while a queued final DATA frame awaits credit. It retires when the ordered host accepts the frame carrying END_STREAM or the stream is reset. A closed stream slot becomes available once its commands, exposed output, reset and callbacks settle. Completed tickets and retained DATA remain valid independently. In the standalone StreamMap, peer initial-window changes adjust open send directions and set the starting send credit for idle and future streams. The constructor sets local receive credit.

## Input and guards

The core owns partial frames and compressed field blocks. Decoded headers live through OnHeaders only. DATA bytes live through OnData. Retain copies them into a distinct loan. A retained loan owns its complete flow charge, including padding. Returning it restores connection credit while the parent is live. Only the original stream can recover stream credit, and only while its receive direction is open. A closed StreamRef can expire while its DATA loan is still readable.

If the binding receives END_STREAM before the transport accepts a stream WINDOW_UPDATE, `Output.Ready` reports `ErrStreamClosed`. Discard the update. A frame the transport already accepted can finish writing, even if its first write receipt is still pending. Connection credit remains available to other streams. [RFC 9113 §5.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1)

If an application holds a loan until another stream delivers a record, that stream needs enough shared credit to deliver the required prefix. A completed request on a third stream can demonstrate that the connection still services HEADERS while positive DATA waits for credit.

Supply a known authority in `:authority` when calling Request. A Host-only direct request returns ErrHeaders before consuming a stream ID. The receiver accepts a regular HTTP request carrying Host when the pseudo-header is absent. Every supplied Host field must agree with the target host and port, including for negotiated Extended CONNECT. Comparison accepts differences in host case, equivalent IPv6 spellings and percent-encoding of unreserved name characters. Rejected peer requests still advance the compression context. [RFC 9113 §8.3.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.3.1)

An empty or omitted port selects the default for HTTP, HTTPS, WS, WSS, CoAP and CoAPS. For other schemes, use consistent explicit or omitted ports in both fields, or supply only `:authority`. An authority-free target can omit both fields. [URI normalization](https://www.rfc-editor.org/rfc/rfc3986.html#section-6.2.3) · [WebSocket URIs](https://www.rfc-editor.org/rfc/rfc6455.html#section-3) · [CoAP URIs](https://www.rfc-editor.org/rfc/rfc7252.html#section-6)

Ordinary CONNECT requires a host and an explicit decimal TCP destination port from 1 through 65535. Enclose an IPv6 literal in brackets. Each supplied Host field must name the same host and port as `:authority`. A conflicting field is refused at client admission. On receipt, the server resets the affected stream with PROTOCOL_ERROR. [RFC 9113 §§8.3.1 and 8.5](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.3.1) · [RFC 9110 §9.3.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.3.6)

An ordinary request can be admitted immediately after `Start`. Extended CONNECT requires the server to advertise support in SETTINGS, which `Options.EnableConnect` does in the server role. Once the client receives that setting, it can open tunnels for the rest of the connection. Both the core and `ConnSettings.ApplySettings` reject a reversal. For WebSockets, `ValidateConnectRequest` checks the HTTP or HTTPS scheme, authority, and absolute path with optional query. It uses the same host and port comparison as other HTTP requests. [RFC 8441 §§3–5](https://www.rfc-editor.org/rfc/rfc8441.html#section-3)

Request headers may carry a TE field whose value is the case-insensitive token `trailers`. Responses and trailer sections reject TE. The separate Trailer field can announce an eligible trailing field. [RFC 9113 §8.2.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.2.2)

Ordinary 204 and 304 responses forbid trailing field sections. Local trailer admission returns ErrHeaders. An incoming forbidden trailer resets the affected stream before delivery. A 200 response with an empty body can carry trailers, and request trailers follow the request direction's state. [RFC 9110 §15.3.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.3.5) · [§15.4.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.4.5)

A successful CONNECT response establishes the tunnel even when the response also carries END_STREAM. The requester may continue sending tunnel DATA until it closes its own direction. A server omits Content-Length on successful CONNECT, 1xx and 204 responses. A client ignores Content-Length on a successful CONNECT. Further HEADERS on an established tunnel cause a stream error. The receiver still decodes the field block so that a sibling can reference entries it added to the shared HPACK table. [RFC 9113 §8.5](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.5) · [RFC 9110 §8.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.6)

`Options.Check(Event)` runs at request, header and DATA admission, decoded header and DATA delivery, and output resume. Event fields are borrowed for the check. At request admission, `Event.Stream` is zero and `Event.Connection` identifies the core.

When the receive guard rejects HEADERS or DATA, the core suppresses that delivery and resets the stream with `ErrCodeCancel`. It queues RST_STREAM while output is open. After `OutputEnd` the cancellation is local and the core continues reading sibling streams. If the output resume check fails, the core aborts the connection because skipping the remaining output could leave a partial frame or desynchronize the HPACK tables. The native transport applies its own policy.

## Retirement

Receiving peer GOAWAY refuses every local request whose first HEADERS the transport has yet to accept, even at the maximum last-stream ID. Previously opened streams within the peer's cutoff may continue. A local Drain allows requests already in the queue to finish opening until the peer sends GOAWAY. [RFC 9113 §6.8](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)

A refusal callback may abort the connection. Its close cause takes precedence, and any output the binding already holds still needs settlement. Otherwise a nonzero peer GOAWAY code is available from `Conn.Input`, `Conn.Err` and `OnClose` as an immutable `GoAwayError`. For example, `errors.Is(err, zh2.GoAwayError(zh2.ErrCodeHTTP11Required))` identifies a peer requesting HTTP/1.1. A peer PROTOCOL_ERROR also matches `zh2.ErrProtocolError` through `errors.Is`. [HTTP/2 error codes](https://www.rfc-editor.org/rfc/rfc9113.html#section-7)

If a connection error arrives while a graceful GOAWAY is borrowed, finish the original frame. On a writable transport, the next GOAWAY carries the error code. The parent closes when that frame is fully written. A terminal transport failure, explicit abort or expired drain deadline can close it earlier. [Successive GOAWAY frames](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)

If the connection fails before the transport accepts a DATA frame or the first HEADERS of a field block, `Output.Ready` reports the error before calling the resume guard. Call `Discard` to release the frame. A withdrawn first HEADERS has zero wire bytes. A DATA ticket keeps the payload and wire counts from earlier confirmed frames in the same command. On a writable transport, finish an already accepted frame and any required CONTINUATIONs before sending the terminal GOAWAY. [RFC 9113 §4.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-4.3)

`Drain` wakes the binding when graceful shutdown starts and once more if a later call installs the first nonzero deadline. Subsequent calls keep that deadline. `Tick` checks the owner's time without waiting. `Drained` means GOAWAY, pending resets and accepted stream work are locally complete, allowing the binding to end transport output. `Abort` cancels remaining commands and reports unsent work as failed.

The server's GOAWAY names the highest peer stream it admitted, or zero if it admitted none. An opening refused during drain or while all stream slots are occupied still advances HTTP/2 stream numbering. Its refusal leaves the cutoff unchanged, even if the first GOAWAY is still queued. A later admission before drain can advance the cutoff past an earlier refusal. [RFC 9113 §6.8](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)

At EOF, an incomplete frame or field block produces ErrProtocolError. At a frame boundary, an unfinished stream or outstanding final stream command produces ErrClosed. This includes an accepted write or a partially emitted field block after peer reset. A completed ticket may still be held across a clean EOF. A terminal write receipt accounts its reported prefix and revokes the parent before OnComplete runs. The ticket retains the write result. Conn.Err and OnClose preserve the first recorded connection failure.

Call `Conn.OutputEnd` when the transport permanently closes its write direction. New writes on a live stream return `ErrClosed`, and queued commands settle. Discard any unaccepted output. For accepted output, wait for host release and call `Advance` with the final confirmed byte count. A fully written final frame can still complete its ticket successfully. An unsendable suffix ends the ticket with its confirmed counts. Peer input and retained DATA remain available. If a required reply such as a PING acknowledgement can no longer be sent, the core closes the connection.

After `OutputEnd`, `StreamRef.Reset` cancels the stream locally. The peer can still send DATA for it. The core discards those bytes, accounts for them against the connection window and continues delivering sibling streams while the canceled stream's write awaits release. [RFC 9113 §6.9](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9)

When output ends with `ErrStreamReset` already recorded on a pending write, the ticket keeps that error. A split header block settles immediately between frames. If the owner has borrowed the next CONTINUATION and the transport has yet to accept it, the ticket settles on discard with the same confirmed byte count. A terminal error reported by the transport supplies its own write result. In either case the ticket records the confirmed bytes, and `Conn.Err` keeps the connection's close cause.

`Revoke` invalidates the connection without invoking callbacks. The binding then services `Abort`, releases the outstanding output and calls `NotifyClosed` on its owner. Each started connection with an `OnClose` observer owes that observer one call with the original close cause.

A stream callback can abort its connection and finish using the headers or DATA it borrowed. A DATA callback can still retain its bytes until it returns. During that interval `Closed()` is true and `Retired()` is false. Before the binding can `Reuse` the connection, the stream callbacks must return, the close notification must be delivered, and all output, tickets and DATA loans must be released. A loan retained across the callback remains returnable after closure.

A provisioned connection can be reused before its first `Start`. A completion callback can call `Abort` to settle the other eligible commands before it returns. Once that work has settled, the owner can repeat `Abort` and query `Retired` in constant time, including while it waits for a DATA loan. Output feedback and ticket or loan returns wake the owner for remaining retirement work.
