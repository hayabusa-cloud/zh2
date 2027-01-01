# Native urex binding

Start with the [health server](../examples/health/main_linux.go) and [HEAD client](../examples/health/probe_linux.go). The server uses `ListenAndServe` to run the event loop. The client calls `Poll` itself so it can stop as soon as it has a complete response or an error.

Import `code.hybscloud.com/zh2/urex` with an alias such as `h2urex`. Create a binding, call `Configure` and install its `Middleware` before `urex.NewRuntime`. The binding owns one `ByteStream`. `Configure` rejects a second stream or framed provider.

Pass any child protocol owners to `binding.Middleware(children...)`. The call copies the list of owners, so you can reuse the slice immediately. Keep the owners themselves stable. The runtime follows those references during setup to register drivers and connection finalizers.

Pass child providers, runtime binders and connection finalizers as non-nil pointers, whether they appear in `children` or as the downstream handler. For example, if `RuntimeChildren` has a pointer receiver, use `binding.Middleware()(&events)`. Passing `events` by value makes `urex.NewRuntime` return `urex.ErrInvalidHandlerGraph`. An event-only handler such as `urex.NoopHandler{}` can still be a value.

The binding assigns a server core to each accepted inbound connection and a client core when an outbound TCP connection succeeds. The `ByteStream` open hook associates the native endpoint with its HTTP/2 core. The driver checks `urex.ResumeFrontier` before starting the core, even when middleware filters the accept or connect notification.

`Runtime.Connect` can return a handle while TCP is still connecting. If the peer then refuses the connection, urex reports the cause through `Handler.HandleError`. HTTP/2 never starts, so neither `OnReady` nor `OnClose` runs. A single-connection probe can finish on that error. On a shared runtime, the error callback receives only the context and cause. `ServeMux.OnDisconnect` identifies the closing connection by its `urex.Conn`.

If the opening bytes differ from `ClientPreface`, the server aborts its HTTP/2 core immediately. If those bytes match but a PING arrives in place of the initial SETTINGS, the core queues a GOAWAY with PROTOCOL_ERROR. The driver can send it while the transport remains writable.

ByteStream OnData, OnReceipt and OnEnd belong to the native owner. Bytes received before `Start` wait in the backlog. Once the core is running, the binding parses borrowed input directly when the backlog is empty. It copies the unread suffix before returning if the core still accepts input. Each driver turn feeds the core one contiguous span from the backlog, up to the configured frame quantum. A wrap keeps the driver ready for the next span. EOF reaches the core after all queued bytes. Header and DATA observations use the core callbacks, so ordinary Handler DATA filters are not protocol guards. Use Core.Check for stream policy.

## Registered buffers

Connections on the same runtime share one ring. By default, urex registers 512 buffers of 128 KiB each when `NewRuntime` creates the ring. On Linux, other rings under the same account can count against the locked memory limit. The kernel can still be releasing buffers after `Shutdown` returns. Leave room for that overlap when restarting a service.

For a dedicated loopback test, import `code.hybscloud.com/uring` and add this option before creating the runtime. The [health check](../examples/health/main_linux.go) sets it on the options passed to `Configure` in each process. It registers two fixed buffers (256 KiB total) and leaves the submission queue size unchanged.

```go
options.Options = append(options.Options, func(o *uring.Options) {
	o.LockedBufferMem = 256 << 10
	o.ReadBufferNum = 2
})
```

`ReadBufferNum` sizes a separate pool of buffers the kernel can select for reads. The default pool holds 4,096 buffers of 8 KiB each. Two buffers take 16 KiB. `ByteStream` supplies its own read slices, so this setting leaves HTTP/2 input capacity unchanged. If other operations on the ring use buffer selection, size the pool for them.

If ring setup fails before the runtime claims the handler and its providers, keep the assembled handler and fix the cause before retrying `NewRuntime`. Call `binding.Middleware` only once. A runtime that successfully claims a handler keeps that claim after shutdown. If `NewRuntime` returns `urex.ErrHandlerBound`, check the downstream handler and child owners too.

## Policy and scheduling

A default Policy is provisioned with matching resident and resource capacity. Transport acquisition, input and sends use the urex policy. The driver checks `ResumeFrontier` when it resumes. If you supply Policy and Check, the binding also calls Check before parsing a borrowed input span. A refusal stops that parser quantum before it can deliver headers or DATA. If returning custom capacity can unblock the binding, arrange for it to call Wake.

When `TrySend` accepts output, the binding reports the entire unread byte count to the core, including both spans if the queue wraps. The core also accounts for any partially parsed frame. A frame that started arriving earlier cannot acknowledge the new SETTINGS, answer a newly opened request or spend credit from a new WINDOW_UPDATE. The binding preserves this order across driver turns without waiting for a write receipt.

If you call `Abort` while a write is outstanding, the binding still waits for the host to release it and reports the final byte count. Settling that write on a closed connection requires no further `ResumeFrontier` check.

Advancing a settled write can invoke `OnComplete` while peer input is buffered. The driver then returns the native receipt. If the callback closed the HTTP/2 connection, input delivery ends there. If the connection stays open, the driver checks `ResumeFrontier` again before parsing the buffered bytes.

If a custom policy lets several connections share one output record, a busy sender can queue its next write in `OnComplete`. To give waiting connections a turn, the driver settles released receipts before retrying a refused borrow. It starts with the first connection that had to wait and wraps around the table. Each turn covers one record, so a large write can take several turns. Applications should rely only on ordering within a connection.

A peer window update wakes a send waiting for credit. A receipt wakes a pending native write, returning a protocol resource frees capacity, and a driver deadline wakes a draining connection. Queued DATA alone never keeps the driver runnable while its window is zero. Polling applications should use adaptive iox.Backoff on ErrWouldBlock and reset it after progress.

Configure Residents, input capacity and core capacities together. InputBytes bounds quantum backlog; exceeding it closes the parent. Retained protocol DATA uses separate storage, leaving raw input available for SETTINGS, PING and WINDOW_UPDATE.

At capacity, a replacement connection needs both a native slot and an HTTP/2 core. If you supply the policy, `Policy.Stats().Residents` counts occupied native slots. After `Conn.Retired()` becomes true, urex may still be completing transport work.

A retained DATA loan can also keep a core occupied after its transport retires. Returning the last loan wakes the driver. Give the owner a turn to reclaim the slot before relying on its availability. If the policy admits a connection while all cores are occupied, the driver closes it without calling `OnReady`. See [the resident tests](../urex/resident_test.go) for both cases.

## Output and ownership

The core copies admitted commands and prepares output. The binding requests up to 16 KiB of that output for each ByteStream record. If a two-block draft would block, it tries an 8 KiB prefix. If one block is also unavailable, it keeps the prepared output and waits for a wake. The binding rechecks `Ready` on the next attempt, so a lower peer stream limit can park a request while control frames proceed.

Suppose the binding has prepared two DATA bytes on stream 5 while an older response on stream 3 waits for credit. A grant to stream 3 leaves stream 5 first in line. If a SETTINGS change leaves only one byte on stream 5 when the binding rechecks `Ready`, even spare credit on another stream cannot cover the second byte. The binding discards the unaccepted frame and selects again. Stream 3 can then go first, even if stream 5 recovers before the next send. In [both cases](../urex/credit_test.go), the core keeps the commands. Continue using their original tickets.

Each successful `TrySend` transfers one sealed record to urex and returns a native receipt. Once the receipt reports both `Done` and `Released`, the binding advances the core by the confirmed byte count and returns the receipt. One application command keeps the same `zh2.Ticket` across all its receipts. The connection preface and control frames use the same receipt path without consuming an application command slot.

A `SendFrontier` policy decides whether to admit the next record. A check on `Ticket.Observe` sees bytes confirmed by earlier receipts. For example, a rule that allows a send below 32 KiB can admit a record that crosses 32 KiB. The policy view has no record length, so this rule alone cannot enforce a strict byte limit. [Policy and partial completion](../urex/credit_test.go)

A 16 KiB DATA payload and its nine-byte header span at least two records. Accepting the first record charges the full payload to both windows. A receipt for the first 16 KiB advances `WireWritten` by 16,384 and `Written` by 16,375.

If you [reset the stream at that point](../urex/tunnel_test.go) and the connection stays writable, the binding finishes the last nine payload bytes before sending the reset. It drops any later frames from that command. Wait for `Done` before reading the final counts and returning the ticket. The reset can appear in `Err` while the counts are still changing.

Return each DATA loan as soon as you finish reading it, even after a stream reset. A loan from an earlier stream can still hold connection credit needed by another request. An empty payload can carry a charge for padding. An empty, unpadded loan still occupies a slot until you return it.

Size `Loans` for the DATA frames you plan to keep. In [this example](../urex/retention_test.go), the client has one byte of connection credit and two bytes of stream credit. It queues `abc` in one `SendData` call and sends `a`. The server returns an older two-byte loan, freeing one slot. If the client processes both WINDOW_UPDATE frames before sending again, it sends `bc` in one frame. If it sends between updates, `b` and `c` arrive in separate frames. Keeping all three fragments now takes one extra slot.

If `Retain` returns `iox.ErrWouldBlock`, you can finish reading an earlier loan, return it and retry `Retain` on the current chunk before `OnData` returns. You can also consume or copy the chunk during the callback.

If both peers wait for their own writes to finish before returning loans, both can stall. In the [two-way flow-control test](../urex/duplex_test.go), the server can reply before the upload finishes. It returns credit after its first response byte. The client waits for both upload bytes. Freeing one byte for the response lets both sides finish. Freeing one byte for the upload leaves both waiting, even while a separate HEAD request succeeds.

Choose `SendData` boundaries with those returns in mind. Suppose each peer has one byte of credit, queues two bytes and can return a loan from `OnComplete`. With one command per peer, both tickets can show `Written == 1` while `Done` is false. Neither callback runs.

In the [two-way exchange](../urex/duplex_test.go), the client can return credit after its first upload byte, but the server needs to finish its reply first. Split the upload into two one-byte commands. The first callback releases enough credit for the reply to finish, which lets the server fund the rest of the upload. Splitting the reply alone leaves both peers waiting.

If either peer could be the one that returns credit early, splitting both bodies works in either case. If both peers require full completion, even that split needs an extra byte of credit. A HEAD exchange on another stream can still finish while DATA waits.

For larger bodies, you can often keep most commands at their usual size. In the [four-byte example](../urex/duplex_test.go), each sender allows up to two bytes per command and starts with one byte of credit. The server returns three bytes of credit after its first completed reply byte. The client does the same after two completed upload bytes.

Send the upload as `ab`, `cd` and the reply as `O`, `KA`, `Y`. Completing `O` lets the client finish `ab`, which funds the rest of the reply. This takes five tickets. Four would force both senders to start with two bytes. Splitting the upload first would still leave the client one completed byte short of its return threshold.

After a retryable `TrySend` refusal, the binding keeps the sealed record while its output remains eligible. Withdrawing unadmitted output returns its record. A terminal send rejection returns the record and aborts the core.

If the resume policy stops an accepted record, the command ticket reports the connection's cause once the host releases the record. Its final counts include bytes confirmed after the stop. An ordinary endpoint abort reports `urex.ErrClosed` on the stopped record.

For a deferred client request, save the `urex.Endpoint` returned by `binding.Endpoint(core)` in `OnReady`. Later, on the same owner, call `binding.Request(endpoint, headers, end)`. A missing or retired attachment returns `zh2.ErrStale` with an empty stream and ticket. A live client with no command capacity returns `iox.ErrWouldBlock`. After admission, keep the returned stream and ticket. The owner can reuse the underlying core address for the next connection.

## Routing a server request

The [server example](../urex/example_test.go) checks the site on every request. One connection can carry requests for different sites. A request for another site gets a 421 response. A request for this site reaches the handler that selects `/ping`.

Build the two chains when you set up the service. Given a `zh2.Options` value named `core`, a request handler `serve` and a site check `site`, install the request callback before creating the binding.

```go
requests := route.Apply(serve, site)
core.OnHeaders = requests.Wrap(core.OnHeaders)
binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: core})
if err != nil {
	return err
}
handler := urex.Apply(events, binding.Middleware())
```

Pass `handler` and the configured options to `urex.NewRuntime`. Here `events` is your `urex.Handler`. Use `urex.Middleware` for transport events and `route.Middleware` for HTTP requests. In both calls to `Apply`, the first middleware runs first.

`Wrap` sends only initial server headers to `requests`. It passes trailers and client responses, including informational responses, to the previous `OnHeaders` callback if present. Handle a route miss in `serve`. A middleware either calls `next(s, target, end)` once during the callback or takes responsibility for that request. A later DATA frame, reset or ticket return goes to its own callback. Keep the selected operation with the full `StreamRef`. Copy any values from `target.Fields()` that you need after the callback.

For a direct switch, call [`route.Opening`](../route) in `OnHeaders`. It returns false for trailers. On a mixed binding, check `s.Connection().Role() == zh2.ServerRole` first.

Use `target.Form()` to distinguish a path, `OPTIONS *`, CONNECT to an authority, and Extended CONNECT with a protocol. `target.Authority()` reports the destination and whether it came from `:authority`, from `host`, or from neither. Choose the site for each opening. Have your service authenticate the caller and check permission before invoking the selected operation. `strings.Cut(target.RawPath(), "?")` splits off the query and preserves escaped separators, repeated slashes and an empty query.

In the [one-slot server test](../urex/route_test.go), HEAD takes the only command slot. Returning its ticket lets the application driver send the GET response headers. If `SendData` blocks, keep the body and the full `StreamRef`. When the headers ticket returns, recheck permission and retry only DATA.

The binding wakes its HTTP/2 driver when a slot opens. Wake your application driver too if it owns a pending reply. A ticket from any stream on that connection can free the slot.

If the action needs the complete request, keep the `StreamRef` until `END_STREAM`. It can arrive on the opening headers, a DATA frame (even an empty one), or trailers. Recheck permission before running the action.

If permission ends while the request is pending, call the application driver's `Wake` on the runtime owner. The driver can discard pending work and call `StreamRef.Reset` without waiting for more input or a free slot.

If the peer resets the stream, use `OnReset` to discard any pending receive or unsent reply for the matching `StreamRef`. Do this even if permission still holds.

Once `SendData` succeeds, the core owns the write. With zero stream credit, a peer reset can complete the ticket with `zh2.ErrStreamReset` before any DATA reaches the wire. In `OnComplete`, observe the result and return the ticket once, even if `OnReset` has already run.

### Two replies and one command slot

In the [two-player test](../urex/answer_test.go), each player sends a `POST /match/fill` on a separate stream. The server admits the first player's response headers, then runs out of command slots. The lobby bridge can hold the decision until the application is ready to send DATA. Returning false from `Origin.StepReady`'s callback parks the decision. When a ticket returns, call `Origin.Recheck` and wake the application driver.

With two exchanges the bridge can hold both answers. With one exchange the second publication has to wait. The application wakes the first offer, copies its decision into a free slot and remembers that only DATA remains. Once the callback returns true, the exchange is free. The test uses `takt.AdvanceSuspension` to retry the second player's `sess.Send` with the same prepared request. Only an accepted send advances to `sess.Close`.

If an identical request is already pending on that session, `Origin.Publish` returns `(false, nil)`. The bridge still owes just one answer. The application must decide how to handle the second HTTP request.

Keep each decision paired with its stream. A reset can discard an unsent reply while the other player continues. On shutdown, drop any private answer, stop the origin and service retirement until `Origin.Settled`. Return each admitted HTTP ticket even if the transport closes before writing it.

### Replaying a request on another stream

In the [replay test](../urex/replay_test.go), one player sends the same request on streams 1 and 3. The application takes the first decision and returns from `Origin.StepReady` before publishing the second request. The lobby can now return its previous decision through a fresh exchange. The roster changes once.

Stream 1 has already sent its response headers. Stream 3 still needs headers and DATA. Both can read the same immutable body, but each needs its own `StreamRef` and record of which commands the core has accepted. A reset releases only that stream’s claim on the body. Reuse the bytes once every reader has either handed them to `SendData` successfully or dropped the reply. Each accepted command still has a ticket to return.

On the receiving connection, match the HTTP stream before passing a decision to `match.Pending.Step`. Both calls have the same session and sequence. Passing one decision directly to both histories would complete the second call before its reply arrived.

## Waiting for a response

In the [HEAD client](../examples/health/probe_linux.go), a single goroutine owns the runtime and one request. `OnReady` runs once, even if the peer initially allows zero streams. The client saves the endpoint and tries `binding.Request` in the polling loop. On `iox.ErrWouldBlock`, it keeps the request pending until `Wake` signals another attempt. Once the core accepts the request, the client clears the pending flag so later wakes cannot submit it again.

If the server sends `200` without `END_STREAM`, save the status and keep polling. If a reset arrives next, the response failed. If an empty DATA frame ends the stream, the response succeeded. A later connection close leaves that result intact.

With two requests, keep a separate result for each caller. Suppose the client has one command slot and the peer allows one open stream. The first request takes the slot, so the second returns `iox.ErrWouldBlock`. Returning the first ticket frees the slot. The second request still has to wait for the first response to end. [Run this case](../agents/verification.md) to see which event allows the retry.

Two callers can finish writing their requests before either response arrives. Resume the suspended send only when `Binding.Request` succeeds. Keep the ticket to identify the write and the full `StreamRef` to match the response. In `OnComplete`, inspect the result before returning the ticket to restore command capacity.

If capacity runs out, retry the same send when capacity returns. A request guard can return any error, including `iox.ErrMore`. That still leaves the send unaccepted. Keep the original error for the caller to decide whether to retry or abandon the send. Passing it to `takt` as a dispatch result could resume a send that never acquired a stream.

If a separate driver owns waiting sends, use `Core.Wake` to schedule it. On its next turn, recheck each waiting send against its original `urex.Endpoint`. A [peer reset](../urex/response_session_test.go) can free an opening while an unrelated write is still blocked. A wake can also mean the transport closed before the first request acquired a stream.

A guard can return `zh2.ErrStale` on an open connection. If `err == zh2.ErrStale`, check `binding.Connection(endpoint)` immediately. If the original endpoint is still attached, handle the guard’s refusal. Otherwise retire the wait. An intervening abort can change the answer even before `OnClose` reports the cause.

In the [runnable HEAD example](../urex/response_session_test.go), the server sends `103 Early Hints` on each stream. Both callers keep waiting. When a final status arrives, the client copies its number before the header fields expire. The caller waits for `END_STREAM`, which can arrive with the status, on a later empty DATA frame, or with trailers. [HTTP/2 message completion](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.1)

| What the owner observes | What the caller receives |
|---|---|
| `200` followed by an empty DATA frame with `END_STREAM` | A completed `200` |
| `200` followed by a reset before `END_STREAM` | The reset code, even when it is zero |
| Output ends before the request reaches the wire and the parent stays open | The request's write error |
| Parent closure while the response is incomplete | The close result, even when its cause is nil |
| Parent closure after the response completes | The saved status |

The write error can be the only indication that a request never opened. Two cases have a more precise result. For `zh2.ErrStreamReset`, take the code from `OnReset`, which can run before or after `OnComplete`. If the parent has closed, use the cause from `OnClose`. A ticket can report `zh2.ErrClosed` even when the close cause is nil.

The owner uses `tempo.Both` to save the first terminal result for each stream and shares one close result across unfinished calls. A completed stream can retire before its caller runs. A reset can leave a stream valid while output is pending. In both cases, consult the saved result before checking `StreamRef.Valid()`.

Each `sess` role sends a request, receives one result and closes locally. When the `cove` guard permits a receive, `takt.AdvanceSuspension` preserves the `kont` suspension on `iox.ErrWouldBlock`. For a terminal result, including a failed request, the dispatcher returns a pointer to the call's result and a nil dispatch error. Keep that result stable until the caller finishes reading it.

A caller can stop waiting even after a reply arrives. On the same owner, remove the wait and discard its suspension once. A late reply then has no receiver. The owner still returns the command ticket on completion. Reset the stream separately if the application also wants to stop the exchange.

Run the example on Linux with the standard Go toolchain.

```sh
go test -count=1 -timeout=120s -run '^TestNativeResponseSessions$' ./urex
```

## Shutdown

For graceful shutdown, call `Conn.Drain` with a deadline on each live HTTP/2 connection. Keep calling `Runtime.Poll` so the binding can send GOAWAY and finish accepted streams. `OnClose` reports how each connection ended. Call `Runtime.Shutdown` after the connections have closed. Once runtime shutdown is requested, `ByteStream.Borrow` returns `urex.ErrClosed` for new output drafts.

Peer-initiated drain without a deadline receives the configured DrainTimeout. The binding requests output shutdown after it processes queued input and the core drains. If both transport directions end before the next driver turn, the final end hook processes the remaining buffered bytes before reporting EOF. The binding checks policy before each parser quantum. If a completion or input callback closes the core, parser checks stop. Outstanding write receipts and DATA loans still need settlement. A complete exchange closes cleanly. An unfinished frame at EOF reports ErrProtocolError.

If urex independently ends output, the binding closes command admission and returns any unsent record. Queued sends receive `zh2.ErrClosed`. For an accepted record the receipt determines the final byte count, including a partial frame. Peer DATA and resets can still arrive. If the peer then sends a graceful GOAWAY, the binding finishes processing queued input and active streams before reporting a clean close. An input frame that requires a reply on the closed transport ends the connection.

Mandatory parent finalization immediately revokes the core and preserves output receipts and retained DATA. A resume check, output reservation or send can trigger finalization before returning its error. During that call, a newly revoked core reports Closed and Conn.Err reports ErrClosed. Once the call returns, Conn.Err and OnClose report its cause. A DATA command stopped by that refusal reports the same cause and keeps the exact byte counts from earlier receipts. An earlier terminal result takes precedence.

The driver delivers the close callback during normal owner service. A closed parent waiting only for retained tickets or loans parks until a return wakes it. Outstanding tickets or loans can cause Runtime.Shutdown to return ErrDrainTimeout. Return them and retry shutdown on the same Runtime.

This binding directly implements cleartext prior knowledge. TCP acquisition belongs to urex; TLS and ALPN require a qualified external byte binding. HTTP/2 stream reset or END_STREAM never half-closes the shared TCP connection.
