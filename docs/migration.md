# Middleware migration

The former root H2Middleware, H2Option, StreamHandler and StreamResponder APIs have been replaced by the role-explicit core and the `code.hybscloud.com/zh2/urex` binding. The root import closure remains independent of the runtime. Wire codecs and standalone stream/HPACK helpers remain available.

| Former surface | Current surface |
|---|---|
| H2Middleware(runtime, handler, options...) | h2urex.New, Configure and Binding.Middleware |
| H2Option / WithMaxFrameSize / WithEnableConnectProtocol | zh2.Options fields in h2urex.Options.Core |
| StreamHandler callbacks with FD and stream ID | OnHeaders, OnData and OnReset with StreamRef |
| StreamResponder error-only sends | StreamRef commands returning Ticket and error |
| Borrowed raw DATA slice | DataChunk.Bytes or explicit DataChunk.Retain |
| Runtime.Send for protocol output | Binding-owned ByteStream record and receipt |
| Server-only request ingress | Server callbacks and client Conn.Request |
| Connection close as protocol shutdown | Conn.Drain before Runtime.Shutdown |

A send error now means nothing was admitted. Once a ticket is returned, do not retry the original payload: the core owns its remaining work. Observe completion and Return the ticket. Commands copy input; retain neither borrowed headers nor callback DATA without the documented ownership operation.

Core guards are required for stream policy because native owner callbacks bypass ordinary Handler DATA middleware. Native Policy remains responsible for transport admission and resources.

Standalone builds resolve the tagged `urex` dependency through Go modules. For joint development, include both modules in a Go workspace. [Module manifest](../go.mod)

The zws binding uses typed core callbacks for Extended CONNECT and keeps
WebSocket framing above the HTTP/2 stream. Bridges using the former root
middleware can follow the same migration.

The standalone Stream.SendConnectResponse helper requires its caller to have validated CONNECT. It no longer relies on an inaccessible marker from the removed middleware. The bounded core uses StreamRef and performs its own opening checks.
