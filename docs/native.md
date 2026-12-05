# Native urex binding

Import `code.hybscloud.com/zh2/urex` with an alias such as `h2urex`. Construct the binding, call Configure, and install Middleware before NewRuntime. The graph is fixed after assembly. One binding owns one ByteStream; competing framed or raw providers are rejected. Optional typed protocol children belong in Middleware's cold child list.

The binding creates server cores for inbound admissions and client cores for outbound admissions. The `ByteStream` open hook associates the native endpoint with its HTTP/2 core. The driver checks `urex.ResumeFrontier` before starting that core. Filtered Accept or Connect observers do not suppress activation. Failed connects do not activate a core.

ByteStream OnData, OnReceipt and OnEnd belong to the native owner. On a started connection with an empty backlog, the binding parses borrowed input directly. It copies any unread bytes before the callback returns. Each driver turn feeds the core one contiguous span from the backlog, up to the configured frame quantum. A wrap keeps the driver ready for the next span. EOF reaches the core after all queued bytes. Header and DATA observations use the core callbacks, so ordinary Handler DATA filters are not protocol guards. Use Core.Check for stream policy.

## Policy and scheduling

A default Policy is provisioned with matching resident and resource capacity. Supply both Policy and its matching Check function to use a custom policy. Transport acquisition, input and sends use urex's Policy; the driver also checks ResumeFrontier. If custom capacity return can unblock this binding, arrange for it to call Wake.

A peer window update wakes a send waiting for credit. A receipt wakes a pending native write, returning a protocol resource frees capacity, and a driver deadline wakes a draining connection. Queued DATA alone never keeps the driver runnable while its window is zero. Polling applications should use adaptive iox.Backoff on ErrWouldBlock and reset it after progress.

Configure Residents, input capacity and core capacities together. InputBytes bounds quantum backlog; exceeding it closes the parent. Retained protocol DATA uses separate storage, leaving raw input available for SETTINGS, PING and WINDOW_UPDATE.

## Output and ownership

The core copies admitted commands and prepares protocol frames. The binding copies each native fragment into a ByteStream draft. If Borrow returns ErrWouldBlock, the core keeps its prepared output. The binding rechecks Ready on its next attempt, so a lower peer stream limit can park a request while control frames proceed.

A successful TrySend transfers the sealed record to urex. The binding advances the protocol cursor and returns the receipt once both Done and Released hold. A retryable TrySend refusal keeps the sealed record while the frame remains eligible. Withdrawing an unadmitted frame returns its record. A terminal send rejection returns the record and aborts the core.

Each core maps to an exact native Endpoint. Endpoint(core) and Connection(endpoint) inspect that live mapping; stream and ticket capabilities additionally carry protocol generations. Never infer an incarnation from an FD alone.

## Shutdown

Use Conn.Drain with an explicit deadline before Runtime.Shutdown when graceful protocol completion is required. Peer-initiated drain without a deadline receives the configured DrainTimeout. The binding ends ByteStream output only when the core drains. The stopping Driver performs cleanup without initiating new wire output.

Mandatory parent finalization immediately revokes the core, emits no application callback and preserves output receipts and retained DATA. If finalization happens inside a resume check, a newly revoked core already reports Closed. Conn.Err reports ErrClosed until the check returns its specific cause. Normal owner service then delivers that cause to OnClose and completes retirement. An earlier terminal result takes precedence. A closed parent waiting only for retained tickets or loans parks until a return wakes it. Outstanding tickets or loans can cause Runtime.Shutdown to return ErrDrainTimeout. Return them and retry shutdown on the same Runtime.

This binding directly implements cleartext prior knowledge. TCP acquisition belongs to urex; TLS and ALPN require a qualified external byte binding. HTTP/2 stream reset or END_STREAM never half-closes the shared TCP connection.
