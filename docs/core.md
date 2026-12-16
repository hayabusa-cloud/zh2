# Core execution contract

`NewConn` fixes the role and capacities. Call `Start` once the transport is established. It queues the local connection preface and calls `Wake` if configured. `OnReady` runs when the core accepts the peer's initial SETTINGS. Requests can proceed without waiting for the peer to acknowledge our settings.

The first byte of a frame determines which local SETTINGS it can use. If that byte arrived before the transport accepted our SETTINGS, the initial 16,384-byte payload limit still applies, even when the binding queued the byte for later parsing. A larger advertised limit applies to subsequent frames while the write receipt is pending. [RFC 9113 §4.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-4.2)

An ACK that starts before transport admission causes a connection `PROTOCOL_ERROR`. The first valid ACK applies any reduction in the initial receive window to existing streams. A second ACK has no outstanding SETTINGS to confirm.

The peer can change the initial send window several times in one SETTINGS frame. The largest increase must fit every active send window, even if the peer immediately lowers the limit again. The core checks the settings in order and acknowledges the frame once. [RFC 9113 §6.9.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9.2)

An empty DATA frame normally needs no credit. If a reduction takes a stream's window below zero, new DATA on that stream must wait until its window becomes positive. Returning to zero is insufficient. An empty frame carrying END_STREAM can still close the stream. The core rechecks prepared frames before transport admission and lets accepted frames finish. Other streams can continue sending. [RFC 9113 §6.9.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9.1)

When the peer changes the HPACK table size several times between field blocks, the smallest capacity determines which entries survive. The encoder signals that minimum and the final capacity at the start of the next block. If both sizes match, one update suffices. [RFC 7541 §4.2](https://www.rfc-editor.org/rfc/rfc7541.html#section-4.2)

All calls use one serialized owner. Application callbacks may submit commands, reset streams, drain or abort. They must not reenter Start, Reuse, input or output service. Guards and Wake callbacks must not issue commands or reenter the core. Cold construction and reuse are explicit.

## Capacity and admission

Each `StreamRef` identifies a stream on one connection. Stream IDs increase within a connection, so a later request can reuse a slot without reviving its old handle. After `Conn.Reuse`, numbering can start at 1 again. The handle also records which connection it came from.

When the connection closes or the slot is released, `Valid` returns false and stream commands return `ErrStale`. On a live ordinary request, `SendConnectResponse` returns `ErrInvalidTransition` because only CONNECT requests can open a tunnel.

The core routes incoming frames by stream ID. A lookup visits at most 16 stream slots, even when a peer skips IDs. Closing a stream can change the lookup path for other streams. Their slots stay fixed, so outstanding writes, DATA loans and callbacks keep their original references.

Resets and stream credit rotate through slots. When the core selects a command, the oldest eligible one goes first. If an upload runs out of stream credit, other streams can keep sending. A stream WINDOW_UPDATE or a change to the initial window can make the upload eligible again. It keeps its original place in the admission order for the next selection. An [already prepared frame](native.md#output-and-ownership) keeps its turn while it remains eligible.

Suppose two responses each have one byte left and the connection has one byte of credit. The older response is waiting for stream credit. If its grant arrives before selection, it goes first. If the core has already prepared the other response, that response goes first. Track each ticket separately. A grant to one stream can leave its response waiting for the next connection WINDOW_UPDATE.

Zero options select bounded defaults. A command slot holds either DATA or copied fields. Each field counts its name and value plus 32 bytes against `HeaderBytes`. For outgoing sections this charge also covers the raw HPACK encoding and a reusable frame header.

`HeaderBlockBytes` limits the compressed input and must be at least `HeaderBytes`. The two directions use separate storage, so a large incoming field section can arrive while an outgoing one awaits a CONTINUATION.

Outgoing command admission also honors the peer's advertised `SETTINGS_MAX_HEADER_LIST_SIZE`. The initial peer setting permits any size within local capacity. An explicit zero permits only an empty field section, such as empty trailers. To encode that zero with `ConnSettings`, set `MaxHeaderListSizeSet` to true. [RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)

The input buffer accepts the configured `MaxFrameSize`. Each DATA loan reserves `min(MaxFrameSize, 65535)` payload bytes. The connection starts with 65,535 bytes of receive credit and replenishes that credit as data is consumed or returned. Size the stream, command and loan counts for the application's concurrency and memory budget.

`Request`, `SendHeaders` and `SendData` validate the command and reserve all the space it needs before changing stream state. Errors leave the command unaccepted. Capacity that may return yields `iox.ErrWouldBlock`; a command exceeding fixed limits yields `ErrCapacity`. Accepted sources have been copied and may be reused immediately. Keep and return every ticket, or install OnComplete to return tickets after observing their results.

Accepting a command with END_STREAM closes the local direction to new commands, even while DATA waits for credit. In a split field block, HEADERS carries END_STREAM and the last CONTINUATION carries END_HEADERS. The ticket stays pending until the last write settles. `Written` counts DATA bytes. `WireWritten` includes framing and partial progress on failure. Both describe local writes.

`Request` reserves capacity as soon as it succeeds. Suppose the peer allows one stream. Returning the opening ticket frees a command slot, but another request still waits until both directions close and the last write settles. The callback that observes the last of these events can already submit another request if a stream slot and a command slot are available. [HTTP/2 stream concurrency](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1.2)

Queued requests count when admitting new work. Only opened streams and pending local resets count when sending the next opening. A local reset of an opened stream holds capacity until its RST_STREAM is written or withdrawn. Withdrawal frees the opening and calls `Wake` even if the owner still holds the output bytes. `OnReset` runs only once.

A final response can also release capacity while the transport still holds a stream WINDOW_UPDATE. Retry after `Wake` even if that write is outstanding. Keep the borrowed frame, any completed tickets and retained DATA loans until their separate release points.

On a client, the stream opens to replies when the transport accepts the first request HEADERS. A response can arrive before the write completes. The core checks which streams were open when the binding received the first byte of each frame. Accepting a request between fragments or before a later CONTINUATION cannot authorize an earlier response.

A lower `SETTINGS_MAX_CONCURRENT_STREAMS` can park a request even after the core prepares its first HEADERS. The same ticket follows the request. If the transport already accepted the first HEADERS, the field block finishes before the SETTINGS acknowledgment. Input, output completion or a later settings change can let a parked request proceed. When a final response frees a slot, the core calls `Wake` so the binding can send the next request, even while the application holds the final DATA.

When a message has a declared content length, the core counts outgoing bytes on command admission and incoming bytes on DATA delivery. A refused command consumes no bytes. Padding uses flow credit only. Trailers can end the message once the declared bytes have arrived.

## Binding algorithm

1. Account for the consumed prefix `p[:n]`. If a callback can abort, check `Conn.Closed()` before deciding whether to wait or continue. On a closed connection, stop parsing and [settle the connection](#retirement). An abort can return its cause through `Input`, even when that cause is `iox.ErrWouldBlock` or `iox.ErrMore`. While the connection remains open, schedule `p[n:]` on `iox.ErrMore` and wait for more input on `iox.ErrWouldBlock`.
2. Call `NextOutput`. It returns the same `Output` while that output is outstanding. If it returns `iox.ErrWouldBlock`, wait for work on this connection. A wake can mean a command slot became available while output is still blocked. The core can reuse an empty search until a new command, usable credit or another change can enable output.
3. Check `Ready` immediately before each submission of `Output.Bytes()`. If it returns `(false, nil)`, call `Discard` so other eligible output can proceed. If it returns an error, discard unadmitted output or settle admitted output after host release.
4. If the host refuses a submission with `iox.ErrWouldBlock`, keep the output. Recheck `Ready` on the next owner turn after `Wake` or when capacity returns. Retry submission only when the host has room. On a terminal refusal, call `Conn.Abort(err)`. Discard an output the host never admitted. If the host previously admitted this output and all earlier receipts have been accounted for, call `Advance(0, err)` for the refused submission.
5. On host admission, call `Accept` if the input queue is empty. Otherwise call `AcceptAfterInput(pending)` with the number of peer bytes the binding has received and `Input` has yet to consume. Both calls charge outgoing DATA once and make newly advertised credit available to later frames.
6. When the host releases the bytes, call `Advance(n, err)` once with the wire byte count from that submission. On a live connection, if `err` is nil or matches `iox.ErrWouldBlock`, `Advance` returns nil when the whole output is confirmed. If bytes remain, it returns `iox.ErrWouldBlock` and `Output.Bytes()` exposes just that suffix. A terminal write error records the confirmed prefix before closing the connection.

The core builds each frame in place. It can reuse the last nine bytes of a finished frame for the next frame header. Treat `Output.Bytes()` as read-only. Release the transport's entire borrow before calling `Advance`, then reacquire `Bytes()` for any remaining suffix.

If the only input left after `Input(p, quantum)` is `p[n:]`, pass `len(p)-n` to `AcceptAfterInput`. Feed that suffix first on the next turn. Bytes already copied into a partial frame count toward `n`. A client opening can leave one such prefix outstanding. The next opening waits until the core consumes it and calls `Wake`. New arrivals do not extend the wait. Control frames and established streams remain eligible.

For example, suppose a stream has used its last byte of receive credit. The binding receives the first byte of the next DATA frame, then accepts a WINDOW_UPDATE for that stream. Even if the rest of the frame arrives later, the core checks it against the earlier window. Only a frame that starts after admission can use the increment. This rule applies independently to the stream and connection windows.

The core reserves `Streams + 1` shared slots to track updates accepted with earlier input outstanding. If all slots are occupied, the core accumulates returned credit and continues to serve commands and control frames. As input processing frees slots, `Wake` signals when queued updates can proceed.

Suppose the host has queued the first five bytes of a 17-byte frame. If it accepts a client opening and two WINDOW_UPDATE frames before calling `Input`, pass `5` to `AcceptAfterInput` each time. Consuming those five bytes lets the next request open. The two updates still occupy their slots until the frame finishes. Service output on `Wake` even if `Input` returned `iox.ErrWouldBlock` while waiting for the remaining twelve bytes.

If urex confirms the first 8,192 bytes of a DATA frame, nine of them are its frame header. For a command starting at that frame, the ticket reports `WireWritten == 8192` and `Written == 8183`. A terminal refusal of the next submission preserves both counts.

Peer RST_STREAM withdraws a response or trailer block whose first HEADERS still awaits transport admission. Ready and Accept return ErrStreamReset. The borrow remains readable until Discard, which settles the ticket with zero wire bytes. Once the transport accepts the first HEADERS, the sender finishes the contiguous CONTINUATION sequence on a live connection and accounts for the bytes written. Peer reset also withdraws private stream credit and pending reset output. Connection credit remains eligible. [RFC 9113 §4.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-4.3) · [§6.4](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.4)

A local `StreamRef.Reset` withdraws private stream output. If the transport has yet to accept the client's opening HEADERS, the peer sees neither the request nor a reset. Otherwise the sender finishes any admitted field block before sending RST_STREAM. Repeating the local reset preserves the first reset code.

Once the transport accepts a local END_STREAM and the peer ends its direction, cancellation stays local. A queued END_STREAM can still be withdrawn, so canceling it can require a reset. If peer end overtakes a pending local cancellation, `Ready` and `Accept` on its prepared reset return `ErrStreamReset`. Release the borrow with `Discard`. An admitted reset must finish, and a required protocol error response remains eligible. [RFC 9113 §5.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1)

During a reset the core visits the stream’s unfinished commands in slot order. Slot reuse can make this order differ from submission order. Match each `OnComplete` callback to its ticket. A write still held by the transport can finish after `OnReset`.

Peer GOAWAY can likewise withdraw a request opening. After withdrawing any encoded field block, the sender resynchronizes the HPACK tables in the next transmitted field block.

Once the transport accepts a DATA frame, it must finish writing that frame or abort the connection. Withdrawing unadmitted DATA preserves send credit. Insufficient credit keeps the command pending. A terminal error completes it. The connection reserves separate control storage and terminates if that storage is exhausted.

When a peer keeps sending DATA, the core shares output among connection WINDOW_UPDATE, pending resets on stream slots, stream WINDOW_UPDATE and the oldest eligible command, in that order. It skips empty turns. Resets and stream updates each rotate through the slots independently, so reusing a low slot cannot repeatedly delay a waiting sibling.

Each continuously eligible kind of work gets a turn within four such admissions, or three when no resets compete. Only the first acceptance of a frame advances the rotation. Finishing a field block, sending queued control frames or waiting for transport capacity can still delay service.

When the peer ends its request body, the server can keep sending the response. The core drops any stream credit still waiting to be prepared and keeps the connection credit. If no resets or stream updates are pending when the host accepts the connection update, a ready response goes before stream credit that arrives later. [HTTP/2 stream states](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1)

PING replies normally go first. If a peer immediately replaces each answered PING, the core gives other ready work a turn after 64 replies. It can do this when the control queue has space and holds only PING replies. A full queue or a queued SETTINGS acknowledgment or reset keeps priority. The core also sends queued replies before a terminal GOAWAY. Each reply echoes the original payload in arrival order. [PING](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.7)

Preparing DATA leaves both send windows unchanged. If the peer reduces credit below the prepared payload, `Ready` returns `false, nil` before calling the resume guard. Call `Discard` to let the core prepare a smaller frame or wait for credit. Once the host admits the frame, `Accept` charges the payload once, even across partial writes. Incoming WINDOW_UPDATE and SETTINGS enforce the 31-bit window limit directly. A stream update overflow resets that stream. A connection update or SETTINGS overflow fails the connection.

Several loan returns can produce one connection WINDOW_UPDATE, or separate increments if output is serviced between returns. Each received increment authorizes that many additional DATA bytes. Applications that depend on knowing when a particular group of returns has finished need an ordered application observation, such as a response issued after the group. [RFC 9113 §6.9](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9)

The stream send window remains live while a queued final DATA frame awaits credit. It retires when the ordered host accepts the frame carrying END_STREAM or the stream is reset. A closed stream slot becomes available once its commands, exposed output, reset and callbacks settle. Completed tickets and retained DATA remain valid independently. In the standalone StreamMap, peer initial-window changes adjust open send directions and set the starting send credit for idle and future streams. The constructor sets local receive credit.

## Input and guards

Keep the input bytes stable until `Conn.Input` returns. You can then reuse the consumed prefix, even if it ends in the middle of a frame. While the connection accepts input, preserve the remaining bytes for the next call.

The core reads complete frames directly from the input and saves partial frames in connection storage. The HPACK decoder reads a complete field block in place. For a field block split across frames, the core assembles the fragments through END_HEADERS. Both paths enforce `HeaderBlockBytes` before decoding.

`OnHeaders` borrows just the current field section. The slice has equal length and capacity. To keep a field after the callback, copy its name and value into your own storage.

For DATA, the guard and `OnData` borrow only the content bytes from connection storage. A complete frame needs no payload copy when both are absent. `Retain` copies the content into a distinct loan. A retained loan owns its complete flow charge, including padding. Returning it restores connection credit while the parent is live. Only the original stream can recover stream credit, and only while its receive direction is open. A closed StreamRef can expire while its DATA loan is still readable.

If the peer ends its side of a stream while its WINDOW_UPDATE awaits transport admission, the core calls `Wake`. For trailers, this happens once the field block is complete. After `Input` returns, `Output.Ready` reports `ErrStreamClosed`. Discard the update without waiting for transport capacity or the return of a final DATA loan. An accepted update still needs its write receipt. Connection credit remains available to other streams. [RFC 9113 §5.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1)

If an application holds a loan until another stream delivers a record, that stream needs enough shared credit to deliver the required prefix. A completed request on a third stream can demonstrate that the connection still services HEADERS while positive DATA waits for credit.

Supply a known authority in `:authority` when calling Request. A Host-only direct request returns ErrHeaders before consuming a stream ID. The receiver accepts a regular HTTP request carrying Host when the pseudo-header is absent. Every supplied Host field must agree with the target host and port, including for negotiated Extended CONNECT. Comparison accepts differences in host case, equivalent IPv6 spellings and percent-encoding of unreserved name characters. Rejected peer requests still advance the compression context. [RFC 9113 §8.3.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.3.1)

For HTTP and HTTPS, put the escaped path and optional query in `:path`. Use `/sale/50%25` for a literal percent sign and `/items?key%5B%5D=1` for brackets in a query. The server preserves the original spelling, including encoded slashes. Client validation returns `ErrHeaders` for a malformed target. A server receiving one resets the stream with `PROTOCOL_ERROR` and skips the request handler. [URI syntax](https://www.rfc-editor.org/rfc/rfc3986.html#section-3.3)

An empty or omitted port selects the default for HTTP, HTTPS, WS, WSS, CoAP and CoAPS. For other schemes, use consistent explicit or omitted ports in both fields, or supply only `:authority`. An authority-free target can omit both fields. [URI normalization](https://www.rfc-editor.org/rfc/rfc3986.html#section-6.2.3) · [WebSocket URIs](https://www.rfc-editor.org/rfc/rfc6455.html#section-3) · [CoAP URIs](https://www.rfc-editor.org/rfc/rfc7252.html#section-6)

Ordinary CONNECT requires a host and an explicit decimal TCP destination port from 1 through 65535. Enclose an IPv6 literal in brackets. Each supplied Host field must name the same host and port as `:authority`. A conflicting field is refused at client admission. On receipt, the server resets the affected stream with PROTOCOL_ERROR. [RFC 9113 §§8.3.1 and 8.5](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.3.1) · [RFC 9110 §9.3.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.3.6)

An ordinary request can be admitted immediately after `Start`. Set `Options.EnableConnect` on the server to advertise Extended CONNECT. Once the client receives that setting, it can request tunnels for the rest of the connection. Both the core and `ConnSettings.ApplySettings` reject a reversal.

The server checks when the opening HEADERS began. If it began before the transport accepted the advertisement, the server decodes the field block to keep HPACK synchronized and resets that stream with `PROTOCOL_ERROR`. A later CONTINUATION can use a larger frame size, but it cannot change when the request began. For WebSockets, `ValidateConnectRequest` checks the HTTP or HTTPS scheme, authority and absolute path with optional query. It uses the same host and port comparison as other HTTP requests. [RFC 8441 §§3–5](https://www.rfc-editor.org/rfc/rfc8441.html#section-3)

Request headers may carry a TE field whose value is the case-insensitive token `trailers`. Responses and trailer sections reject TE. The separate Trailer field can announce an eligible trailing field. [RFC 9113 §8.2.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.2.2)

Ordinary 204 and 304 responses forbid trailing field sections. Local trailer admission returns ErrHeaders. An incoming forbidden trailer resets the affected stream before delivery. A 200 response with an empty body can carry trailers, and request trailers follow the request direction's state. [RFC 9110 §15.3.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.3.5) · [§15.4.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.4.5)

Omit Content-Length on ordinary and Extended CONNECT requests. [CONNECT has no request body](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.3.6). At the peer’s stream limit, `Request` returns `iox.ErrWouldBlock` before validating the fields. If the peer has yet to enable Extended CONNECT, that form returns `ErrConnectNotEnabled`. Once these checks pass, the length check rejects a positive value with `ErrHeaders`. A zero length still allows tunnel DATA after a successful response.

On a CONNECT request, `SendHeaders` returns `ErrInvalidTransition` while the final response is pending, including after an informational response. A non-2xx final response permits ordinary request trailers. To end the request without trailers, use `SendData(nil, true)`.

A successful CONNECT response establishes the tunnel even when the response also carries END_STREAM. The requester may continue sending tunnel DATA until it closes its own direction. A server omits Content-Length on successful CONNECT, 1xx and 204 responses. A client ignores Content-Length on a successful CONNECT. Further HEADERS on an established tunnel cause a stream error. The receiver still decodes the field block so that a sibling can reference entries it added to the shared HPACK table. [RFC 9113 §8.5](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.5) · [RFC 9110 §8.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.6)

`Options.Check(Event)` runs at request, header and DATA admission, decoded header and DATA delivery, and output resume. The guard borrows `Event.Headers` and `Event.Data` for read-only inspection during the call. Each slice has capacity equal to its length. At request admission, `Event.Stream` is zero and `Event.Connection` identifies the core.

When the receive guard rejects HEADERS or DATA, the core suppresses that delivery and resets the stream with `ErrCodeCancel`. After `OutputEnd` or once both directions have ended, the cancellation is local. The core continues reading sibling streams. If the output resume check fails, the core aborts the connection because skipping the remaining output could leave a partial frame or desynchronize the HPACK tables. The native transport applies its own policy.

## Retirement

Receiving peer GOAWAY refuses every local request whose first HEADERS the transport has yet to accept, even at the maximum last-stream ID. Previously opened streams within the peer's cutoff may continue. A local Drain allows requests already in the queue to finish opening until the peer sends GOAWAY. [RFC 9113 §6.8](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)

A refusal callback may abort the connection. Its close cause takes precedence, and any output the binding already holds still needs settlement. Otherwise a nonzero peer GOAWAY code is available from `Conn.Input`, `Conn.Err` and `OnClose` as an immutable `GoAwayError`. For example, `errors.Is(err, zh2.GoAwayError(zh2.ErrCodeHTTP11Required))` identifies a peer requesting HTTP/1.1. A peer PROTOCOL_ERROR also matches `zh2.ErrProtocolError` through `errors.Is`. [HTTP/2 error codes](https://www.rfc-editor.org/rfc/rfc9113.html#section-7)

If a connection error arrives while a graceful GOAWAY is borrowed, finish the original frame. On a writable transport, the next GOAWAY carries the error code. The parent closes when that frame is fully written. A terminal transport failure, explicit abort or expired drain deadline can close it earlier. [Successive GOAWAY frames](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)

During a graceful drain, you can still reset individual streams. A connection failure closes them all, even if a write receipt is pending. At that point, calling `Reset` on a valid reference has no effect. For example, cleanup in `OnComplete` preserves the connection error on a sibling’s ticket and leaves `OnReset` silent.

If the connection fails before the transport accepts a DATA frame or the first HEADERS of a field block, `Output.Ready` reports the error before calling the resume guard. Call `Discard` to release the frame. A withdrawn first HEADERS has zero wire bytes. A DATA ticket keeps the payload and wire counts from earlier confirmed frames in the same command. On a writable transport, finish an already accepted frame and any required CONTINUATIONs before sending the terminal GOAWAY. [RFC 9113 §4.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-4.3)

`Drain` wakes the binding when graceful shutdown starts and once more if a later call installs the first nonzero deadline. Subsequent calls keep that deadline. `Tick` checks the owner's time without waiting. `Drained` means GOAWAY, pending resets and accepted stream work are locally complete, allowing the binding to end transport output. `Abort` cancels remaining commands and reports unsent work as failed.

For example, a server that queues a final response still needs to write it even if both stream directions have closed. Once the write completes, holding its ticket no longer delays drain. Return the ticket before reusing the connection.

The server's GOAWAY names the highest peer stream it admitted, or zero if it admitted none. An opening refused during drain or while all stream slots are occupied still advances HTTP/2 stream numbering. Its refusal leaves the cutoff unchanged, even if the first GOAWAY is still queued. A later admission before drain can advance the cutoff past an earlier refusal. [RFC 9113 §6.8](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)

At EOF, an incomplete frame or field block produces ErrProtocolError. At a frame boundary, an unfinished stream or outstanding final stream command produces ErrClosed. This includes an accepted write or a partially emitted field block after peer reset. A completed ticket may still be held across a clean EOF. A terminal write receipt accounts its reported prefix and revokes the parent before OnComplete runs. The ticket retains the write result. Conn.Err and OnClose preserve the first recorded connection failure.

Call `Conn.OutputEnd` when the transport permanently closes its write direction. New writes on a live stream return `ErrClosed`, and queued commands settle. Discard any unaccepted output. For accepted output, wait for host release and call `Advance` with the final confirmed byte count. A fully written final frame can still complete its ticket successfully. An unsendable suffix ends the ticket with its confirmed counts. Peer input and retained DATA remain available. If a required reply such as a PING acknowledgement can no longer be sent, the core closes the connection.

After `OutputEnd`, `StreamRef.Reset` cancels the stream locally. The peer can still send DATA for it. The core discards those bytes, accounts for them against the connection window and continues delivering sibling streams while the canceled stream's write awaits release. [RFC 9113 §6.9](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9)

When output ends with `ErrStreamReset` already recorded on a pending write, the ticket keeps that error. A split header block settles immediately between frames. If the owner has borrowed the next CONTINUATION and the transport has yet to accept it, the ticket settles on discard with the same confirmed byte count. A terminal error reported by the transport supplies its own write result. In either case the ticket records the confirmed bytes, and `Conn.Err` keeps the connection's close cause.

`Revoke` invalidates the connection without invoking callbacks. The binding then services `Abort`, releases the outstanding output and calls `NotifyClosed` on its owner. Each started connection with an `OnClose` observer owes that observer one call with the original close cause.

A client can be waiting to submit its first request when the peer sets its stream limit to zero. If capacity or `Options.Check` refuses a request, the next `Wake` covers all such refusals. The caller interprets each guard error and decides which requests to retry. If the connection closes first, `Abort` delivers the outstanding wake before reuse, even when the client has no stream or ticket. A guard that becomes ready independently must arrange its own wake.

A stream callback can abort its connection and finish using the headers or DATA it borrowed. A DATA callback can still retain its bytes until it returns. During that interval `Closed()` is true and `Retired()` is false. Before the binding can `Reuse` the connection, the stream callbacks must return, the close notification must be delivered, and all output, tickets and DATA loans must be released. A loan retained across the callback remains returnable after closure.

If `OnComplete` calls `Abort` during shutdown, the nested call settles the remaining eligible commands in slot order before returning. All calls share one pass over the command slots. With just one unfinished command, the core can inspect it directly. An exposed output waits for the binding to report its final byte count or discard it.

After that pass, the owner can repeat `Abort` and query `Retired` in constant time, even while it waits for a DATA loan. Output feedback and ticket or loan returns wake the owner for remaining retirement work. A provisioned connection can also be reused before its first `Start`.
