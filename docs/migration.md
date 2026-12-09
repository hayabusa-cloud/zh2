# Moving a urex handler to HTTP/2

If your urex handler reads and writes TCP bytes directly, give the HTTP/2 binding ownership of the byte stream. Put request handling in `zh2.Options` callbacks. Multiple requests can share one TCP connection.

| Task | HTTP/2 API |
|---|---|
| Configure the runtime | Create the binding with `h2urex.New`, call `Binding.Configure`, and install `Binding.Middleware` before creating the runtime. |
| Identify a request | Use the `StreamRef` passed to `OnHeaders`, `OnData` and `OnReset`. Each stream has its own lifetime. |
| Send a response | Call `StreamRef.SendHeaders` or `StreamRef.SendData`. The binding drives transport output. |
| Apply stream policy | Set `zh2.Options.Check` for protocol operations. The urex runtime policy governs transport admission and resources. |
| Shut down gracefully | Call `Conn.Drain` on each connection and keep polling until those connections close. Then call `Runtime.Shutdown`. |

If a send returns an admission error, the core has accepted none of the command. Once it returns a ticket, the core owns the remaining work. Read the result with `Ticket.Observe`. Even on failure, `Written` counts confirmed DATA bytes and `WireWritten` includes framing. Return the completed ticket to reclaim its slot.

`OnHeaders` lends both the header slice and the strings in each field. To keep a field after the callback, copy the name and value into application-owned storage, or extract the value you need during the callback. For DATA that must outlive `OnData`, call `DataChunk.Retain` during the callback and return the loan after use.

For Extended CONNECT, inspect the request in `OnHeaders` and answer it with `StreamRef.SendConnectResponse`. Once the tunnel opens, `OnData` delivers its bytes. When using the standalone `Stream.SendConnectResponse` helper, validate the CONNECT request first. The connection-owned `StreamRef.SendConnectResponse` checks the opening state itself.

The [native binding guide](native.md) covers client requests, send receipts and connection shutdown.
