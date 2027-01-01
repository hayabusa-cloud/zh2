# Verification

Run from the module root with Go 1.27 or later.

## Portable core

In the [request example](../engine_example_test.go), `Released` is true while `Done` is false. After `Abort`, the ticket reports `Done` with `zh2.ErrClosed`. The [fragmentation test](../engine_regression_test.go) reuses and clears the caller’s header slices before transmission. Both peers must receive the original values.

```sh
go test -count=1 -timeout=120s -v -run '^(ExampleConn_Request|TestCoreOverlappingFieldSections)$' .
```

Check the [transport loop](README.md#driving-a-transport) and [loan lifetime](README.md#keep-received-data).

```sh
go test -count=1 -timeout=120s -v -run '^Test(InputAbortCause|PeerErrorGoAwayAtResponseAdmission|OutputWrappedWouldBlock|CorePaddedCreditAndLoanPressure)$' .
```

- On `iox.ErrMore`, [check `Conn.Closed()`](../engine_retirement_test.go) to distinguish a pending retry from an abort.
- After a [peer GOAWAY with an error](../engine_goaway_test.go), discard response HEADERS the transport never accepted. If it accepted the first HEADERS, finish the field block before sending GOAWAY.
- In the partial DATA write of `hello`, ten confirmed wire bytes cover the nine-byte frame header and `h`. The next `Bytes()` exposes `ello`.
- In the [padding test](../engine_http_test.go), retaining `x` holds five bytes of credit, including the pad length and three padding bytes.

Check [output settlement](../engine_output_end_test.go) and [connection reuse](../engine_retirement_test.go). After `OutputEnd`, an unaccepted opening needs `Discard` and accepted DATA needs a final `Advance`. With `OnClose` installed, even an aborted core waits for `NotifyClosed` as well as the last ticket and loan returns.

```sh
go test -count=1 -timeout=120s -v -run '^Test(OutputEndWithdrawsUnopenedRequests|OutputEndAccountsAcceptedData|RetirementPreservesCloseObservation|RetirementAfterMixedReturns)$' .
```

## Native requests

Use Linux 6.18+ with `io_uring` and loopback. The [health check](../README.md#run-the-health-check) prints `HEAD /healthz 200`.

```sh
go test -count=1 -timeout=120s -v ./examples/health
go test -count=1 -timeout=120s -v -run '^TestNative(ResponseSessions|RequestGuardKeepsSend|RouteRetry)$' ./urex
go test -count=1 -timeout=120s -v -run '^TestNative(ClientFilteredConnectAndGracefulDrain|SuppressedObserversRetainDataThroughShutdown)$' ./urex
```

- The [health probe](../examples/health/probe_linux_test.go) sends one request when the peer raises the stream limit from zero to two. A reset after `200` fails the probe. A peer header limit below the request size yields `zh2.ErrCapacity` without sending HEADERS. The [server test](../examples/health/main_linux_test.go) checks both routes with Go’s HTTP/2 client.
- With [two HEAD requests](../urex/response_session_test.go), returning the first ticket and receiving `200` still leave the second request blocked until `END_STREAM`. A guard refusal preserves the pending send without assigning a stream or ticket.
- If output ends before the second request opens, its write fails with `zh2.ErrClosed` while the first can still receive `204`. A later connection close preserves a completed response or a reset, even with reset code zero.
- The [one-slot server](../urex/route_test.go) waits for GET to end on trailers or an empty DATA frame. Both direct and session handlers ignore nonfinal DATA and answer once. Revocation before activation prevents the reply. Revocation after the response headers complete replaces DATA with `RST_STREAM(CANCEL)`.
- If the peer resets GET after DATA admission with zero stream credit, the server returns all three tickets. The DATA result reports `zh2.ErrStreamReset` and zero bytes written.
- The [shutdown tests](../urex/binding_test.go) reject an old endpoint after core reuse. A retained loan survives `urex.ErrDrainTimeout`. Returning it lets the next `Shutdown` finish.

## Contributor checks

```sh
go test -count=1 -timeout=120s . ./route ./internal/slots
```

On the Linux host, run the full suite.

```sh
go vet ./...
go test -count=1 -timeout=120s ./...
go test -race -count=1 -timeout=120s ./...
```

For parser changes, run `go test -timeout=120s -run '^$' -fuzz '^FuzzCoreInput$' -fuzztime=10s .`.

[CI and cross-builds](../.github/workflows/ci.yml) · [Published module checks](../.github/workflows/consumer.yml) · [Performance](../docs/performance.md)
