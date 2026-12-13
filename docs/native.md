# Native urex binding

Import `code.hybscloud.com/zh2/urex` with an alias such as `h2urex`. Construct the binding, call Configure, and install Middleware before NewRuntime. The graph is fixed after assembly. One binding owns one ByteStream; competing framed or raw providers are rejected. Optional typed protocol children belong in Middleware's cold child list.

The binding assigns a server core to each accepted inbound connection and a client core when an outbound TCP connection succeeds. The `ByteStream` open hook associates the native endpoint with its HTTP/2 core. The driver checks `urex.ResumeFrontier` before starting the core, even when middleware filters the accept or connect notification.

`Runtime.Connect` can return a handle while TCP is still connecting. If the peer then refuses the connection, urex reports the cause through `Handler.HandleError`. HTTP/2 never starts, so neither `OnReady` nor `OnClose` runs. A single-connection probe can finish on that error. On a shared runtime, the error callback receives only the context and cause. `ServeMux.OnDisconnect` identifies the closing connection by its `urex.Conn`.

If the opening bytes differ from `ClientPreface`, the server aborts its HTTP/2 core immediately. If those bytes match but a PING arrives in place of the initial SETTINGS, the core queues a GOAWAY with PROTOCOL_ERROR. The driver can send it while the transport remains writable.

ByteStream OnData, OnReceipt and OnEnd belong to the native owner. On a started connection with an empty backlog, the binding parses borrowed input directly. It copies any unread bytes before the callback returns. Each driver turn feeds the core one contiguous span from the backlog, up to the configured frame quantum. A wrap keeps the driver ready for the next span. EOF reaches the core after all queued bytes. Header and DATA observations use the core callbacks, so ordinary Handler DATA filters are not protocol guards. Use Core.Check for stream policy.

## Registered buffers

Connections on the same runtime share one ring. By default, urex registers 512 buffers of 128 KiB each when `NewRuntime` creates the ring. On Linux, other rings under the same account can count against the locked memory limit. The kernel can still be releasing buffers after `Shutdown` returns. Leave room for that overlap when restarting a service.

For a small loopback test, import `code.hybscloud.com/uring` and add this option after `Configure` and before `NewRuntime`. It registers two buffers (256 KiB total) and leaves the ring entry count unchanged.

```go
options.Options = append(options.Options, func(o *uring.Options) {
	o.LockedBufferMem = 256 << 10
})
```

## Policy and scheduling

A default Policy is provisioned with matching resident and resource capacity. Transport acquisition, input and sends use the urex policy. The driver checks `ResumeFrontier` when it resumes. If you supply Policy and Check, the binding also calls Check before parsing a borrowed input span. A refusal stops that parser quantum before it can deliver headers or DATA. If returning custom capacity can unblock the binding, arrange for it to call Wake.

Advancing a settled write can invoke `OnComplete` while peer input is buffered. The driver then returns the native receipt. If the callback closed the HTTP/2 connection, input delivery ends there. If the connection stays open, the driver checks `ResumeFrontier` again before parsing the buffered bytes.

A peer window update wakes a send waiting for credit. A receipt wakes a pending native write, returning a protocol resource frees capacity, and a driver deadline wakes a draining connection. Queued DATA alone never keeps the driver runnable while its window is zero. Polling applications should use adaptive iox.Backoff on ErrWouldBlock and reset it after progress.

Configure Residents, input capacity and core capacities together. InputBytes bounds quantum backlog; exceeding it closes the parent. Retained protocol DATA uses separate storage, leaving raw input available for SETTINGS, PING and WINDOW_UPDATE.

## Output and ownership

The core copies admitted commands and prepares output. The binding requests up to 16 KiB of that output for each ByteStream record. If a two-block draft would block, it tries an 8 KiB prefix. If one block is also unavailable, it keeps the prepared output and waits for a wake. The binding rechecks `Ready` on the next attempt, so a lower peer stream limit can park a request while control frames proceed.

Each successful `TrySend` transfers one sealed record to urex and returns a native receipt. Once the receipt reports both `Done` and `Released`, the binding advances the core by the confirmed byte count and returns the receipt. One application command can span several such receipts and keeps one `zh2.Ticket` throughout. The connection preface and control frames use the same receipt path without consuming an application command slot. A retryable `TrySend` refusal keeps the sealed record while its output remains eligible. Withdrawing unadmitted output returns its record. A terminal send rejection returns the record and aborts the core.

If the resume policy stops an accepted record, the command ticket reports the connection's cause once the host releases the record. Its final counts include bytes confirmed after the stop. An ordinary endpoint abort reports `urex.ErrClosed` on the stopped record.

For a deferred client request, save the `urex.Endpoint` returned by `binding.Endpoint(core)` in `OnReady`. Later, on the same owner, call `binding.Request(endpoint, headers, end)`. A missing or retired attachment returns `zh2.ErrStale` with an empty stream and ticket. A live client with no command capacity returns `iox.ErrWouldBlock`. After admission, keep the returned stream and ticket. The owner can reuse the underlying core address for the next connection.

## Routing a server request

Call [`route.Opening`](../route) on the server's initial headers. It returns false for trailers. A binding can serve both roles, so check `s.Connection().Role() == zh2.ServerRole` first if it also opens outbound connections. The target and its strings borrow the callback's storage. Keep the operation you selected and copy only the arguments you need later.

Use `target.Form()` to distinguish a path, `OPTIONS *`, CONNECT to an authority, and Extended CONNECT with a protocol. `target.Authority()` reports the destination and whether it came from `:authority`, from `host`, or from neither. Choose the site for each opening. Have your service authenticate the caller and check permission before invoking the selected operation. `strings.Cut(target.RawPath(), "?")` splits off the query and preserves escaped separators, repeated slashes and an empty query.

The [one-slot server test](../urex/route_test.go) runs the same GET directly and through a guarded session. A HEAD on another stream has taken the only command slot. After its ticket returns, the application driver can send the GET headers. If DATA still has to wait, keep the body and the full `StreamRef`. Retry DATA alone. On reset or loss of permission, discard any commands you have yet to submit. Continue returning tickets for accepted commands.

The binding wakes its HTTP/2 driver when command capacity returns. If a separate application driver owns a parked response, wake that driver as well. A ticket from a different stream on the same connection can supply the capacity it needs.

## Waiting for a response

On one urex connection, two callers can both finish writing their requests before either peer response arrives. Return each completed request ticket in `OnComplete` to restore command capacity. If `Binding.Request` refuses admission with `iox.ErrWouldBlock`, retry the same suspended send. Once admitted, keep its `StreamRef` to match the response.

The [runnable HEAD example](../urex/response_session_test.go) uses a server that ends each response with its final HEADERS. During `OnHeaders`, the client copies the numeric status into application-owned state indexed by the full `StreamRef`. A `103 Early Hints` leaves the receive pending. A final reply to the other stream settles only that stream's wait. A caller can read its saved status after its HTTP/2 stream retires. The callback's header fields expire on return.

Size the application's result storage for admitted calls whose replies have yet to be consumed. A single HTTP/2 stream slot can serve several requests successively while all their callers remain suspended.

Each `sess` role sends, receives one status, and closes locally. The urex owner feeds each status event to both observations paired by `tempo.Both`. Each observation records a final status only for its own stream. A `cove` guard checks permission at the receive, and `takt.AdvanceSuspension` advances the corresponding `kont` suspension. The other caller can keep using the connection. Applications that receive bodies or trailers choose when their own result is complete.

Run the example on Linux with the standard Go toolchain.

```sh
go test -run '^TestNativeResponseSessions$' ./urex
```

If a response can end before its final headers, save the reset code in `OnReset`, including code zero. `StreamRef.Valid()` can still be true while the reset awaits output. In `OnClose`, record closure even when its cause is nil and stop updating stream results for that connection incarnation. A caller reads its saved reply or reset if present. All remaining callers can use the same close record.

When the reply type of `sess.Recv` includes these alternatives, the dispatcher returns the selected value with a nil error to resume the caller. If the dispatcher returns `zh2.ErrStreamClosed` as its error, `takt.AdvanceSuspension` leaves the same suspension with the owner. Discard it if the application abandons that wait.

## Shutdown

For graceful shutdown, call `Conn.Drain` with a deadline on each live HTTP/2 connection. Keep calling `Runtime.Poll` so the binding can send GOAWAY and finish accepted streams. `OnClose` reports how each connection ended. Call `Runtime.Shutdown` after the connections have closed. Once runtime shutdown is requested, `ByteStream.Borrow` returns `urex.ErrClosed` for new output drafts.

Peer-initiated drain without a deadline receives the configured DrainTimeout. The binding requests output shutdown after it processes queued input and the core drains. If both transport directions end before the next driver turn, the final end hook processes the remaining buffered bytes before reporting EOF. Each parser quantum gets its usual resume check. A complete exchange closes cleanly. An unfinished frame at EOF reports ErrProtocolError.

If urex independently ends output, the binding closes command admission and returns any unsent record. Queued sends receive `zh2.ErrClosed`. For an accepted record the receipt determines the final byte count, including a partial frame. Peer DATA and resets can still arrive. If the peer then sends a graceful GOAWAY, the binding finishes processing queued input and active streams before reporting a clean close. An input frame that requires a reply on the closed transport ends the connection.

Mandatory parent finalization immediately revokes the core and preserves output receipts and retained DATA. A resume check, output reservation or send can trigger finalization before returning its error. During that call, a newly revoked core reports Closed and Conn.Err reports ErrClosed. Once the call returns, Conn.Err and OnClose report its cause. A DATA command stopped by that refusal reports the same cause and keeps the exact byte counts from earlier receipts. An earlier terminal result takes precedence.

The driver delivers the close callback during normal owner service. A closed parent waiting only for retained tickets or loans parks until a return wakes it. Outstanding tickets or loans can cause Runtime.Shutdown to return ErrDrainTimeout. Return them and retry shutdown on the same Runtime.

This binding directly implements cleartext prior knowledge. TCP acquisition belongs to urex; TLS and ALPN require a qualified external byte binding. HTTP/2 stream reset or END_STREAM never half-closes the shared TCP connection.
