# Connection invariants

## Handling a request

The [HEAD client](../examples/health/probe_linux.go) saves the `urex.Endpoint` from `binding.Endpoint(c)` in `OnReady`. A later connection can reuse the core pointer. Call `binding.Request(endpoint, fields, true)` on the same owner to end the request with its headers.

| Command result | Next action |
|---|---|
| `Request`, `SendHeaders` or `SendData` succeeds | Reuse your input and stop retrying. Return the ticket once `Done` is true, even if `Err` appeared earlier. |
| `iox.ErrWouldBlock` at capacity | Keep the refused command. `OnReady` runs once. Have `Wake` schedule a recheck of all waiting requests. A wake can also signal closure. |
| `zh2.ErrCapacity` from a size check | Check `CommandBytes` for DATA or the [local and peer header limits](../docs/core.md#capacity-and-admission). A free slot cannot raise these limits. |
| `zh2.Options.Check` refuses admission | Preserve the error. Even `iox.ErrMore` leaves the command unaccepted. Arrange a wake if permission can change independently. |

On `err == zh2.ErrStale` from `binding.Request`, check `binding.Connection(endpoint)` immediately. If still attached, the guard refused the request. Otherwise stop retrying.

## Two requests, one open stream

In the [HEAD example](../urex/response_session_test.go), `/left` takes the only command slot. `Request` for `/right` returns `iox.ErrWouldBlock`. Keep its `kont` suspension.

1. Returning the ticket for `/left` in `OnComplete` frees the command slot. The peer allows only one open stream, so `/right` still blocks.
2. Save the `200` status for `/left`. When empty DATA carries `END_STREAM`, retry `/right`. Recheck permission with `cove` before each attempt. Advance the `sess` send only when `Request` succeeds.
3. Use `tempo.Both` to save each stream’s first terminal result. A stream can retire before its caller runs. With permission, use `takt.AdvanceSuspension` for the receive and `takt.Advance` for local close. The second caller can receive `204` first.

[Check both waits](verification.md#native-requests) · [Handle resets, write failures and closure](../docs/native.md#waiting-for-a-response)

## Send a response

[Route initial server headers](../docs/native.md#routing-a-server-request) once. Handle the request or call `next` once during the callback. Match later events by the full `StreamRef`.

If `SendHeaders` succeeds and `SendData` blocks, keep the `StreamRef` and body. [Wake the application driver](../urex/route_test.go) when a ticket returns, even on another stream. Recheck permission and retry only `SendData`.

If permission ends while a request waits for input or capacity, wake the application driver on the runtime owner. Discard pending work before resetting the stream.

In `OnReset`, discard any pending receive or unsent reply for that `StreamRef`. In `OnComplete`, return each accepted command’s ticket once, even if the result is `zh2.ErrStreamReset`.

For CONNECT, use `end=false` to keep your send direction open. The server can queue tunnel DATA after admitting its 2xx headers. The client waits for validated 2xx headers.

## Keep received data

Copy header names and values you need past `OnHeaders`. `DataChunk.Bytes()` expires when `OnData` returns. To keep the bytes, copy them or call `Retain` during the callback.

If `Retain` returns `iox.ErrWouldBlock`, consume or copy the bytes now, or return a loan you have finished reading and retry before leaving `OnData`. Each [loan](../docs/native.md#output-and-ownership) holds credit including padding. Return it once, even after reset or closure.

## Driving a transport

The native binding handles I/O. For a [custom transport](../docs/core.md#binding-algorithm), call `Conn.Start` once connected.

1. Call `Conn.Input(p, quantum)` with a positive frame budget. Consume `p[:n]` even on error. Check `Closed()` before interpreting the result. While open, schedule `p[n:]` on `iox.ErrMore` and wait for input on `iox.ErrWouldBlock`. On a connection error, stop parsing and keep driving writable output through [the final GOAWAY](verification.md#portable-core).
2. If `NextOutput` returns `iox.ErrWouldBlock`, wait for work. Check `Output.Ready` before each submission. On `(false, nil)`, call `Discard` and select again. If the transport would block, keep the output and recheck readiness when capacity returns.
3. On transport acceptance, call `Accept` if no peer input is queued. Otherwise pass the total unread byte count to `AcceptAfterInput` and feed those bytes first. DATA charges both windows once for the full payload.
4. After transport release, call `Advance(n, err)` with the confirmed wire count, even on error. If it returns `iox.ErrWouldBlock` while open, reacquire `Bytes()` for the [remaining suffix](verification.md#portable-core).

If the transport closes its write direction, call `Conn.OutputEnd`. If it rejects a submission with a terminal error, call `Conn.Abort(err)`. In either case, or on a `Ready` error, call `Discard` only for output the transport never accepted. For accepted output, wait for release and report final progress with `Advance`.

The core checks receive credit at the frame’s first byte. Keep HEADERS and CONTINUATION contiguous through END_HEADERS. Streams share [HPACK state](../docs/core.md#input-and-guards) in each direction.

## Ending a connection

- For [native shutdown](../docs/native.md#shutdown), call `Conn.Drain` with a deadline on each live connection. Poll through `OnClose`, then call `Runtime.Shutdown`. On `urex.ErrDrainTimeout`, release outstanding tickets and loans and retry shutdown on the same runtime and goroutine.
- For a [custom transport](../docs/core.md#retirement), call `InputEnd` after feeding the last bytes at EOF. On closure, settle outstanding output and call `NotifyClosed` to deliver `OnClose`. Return tickets and loans. Reuse the core only when `Retired()` is true.
