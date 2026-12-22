# Verification

From the module root with Go 1.27 or later, run the [request example](../engine_example_test.go) without a socket. It checks that the caller can reuse the headers immediately, the write is still pending and aborting the connection leaves a ticket to return.

```sh
go test -count=1 -timeout=120s -run '^ExampleConn_Request$' -v .
```

For the portable core, routing and slot index tests, run the following command.

```sh
go test -count=1 -timeout=120s . ./route ./internal/slots
```

On Linux 6.18 or later with `io_uring` and loopback, [run the health check](../README.md#run-the-health-check). The [server test](../examples/health/main_linux_test.go) runs the native HEAD probe and checks both routes with Go’s HTTP/2 client.

The [probe tests](../examples/health/probe_linux_test.go) hold the peer’s stream limit at zero, then open two slots and check that only one request arrives. If the peer opens a slot but sets the header list limit too low, the probe returns `zh2.ErrCapacity` without sending HEADERS. The tests also cover a refused TCP connection, cancellation while waiting and a reset after `200`.

The [two-request test](../urex/response_session_test.go) checks that returning a ticket can free a command slot while the peer still limits the connection to one open stream.

```sh
go test -count=1 -timeout=120s -v ./examples/health
go test -count=1 -timeout=120s -run '^TestNativeResponseSessions$/^peer_limit_after_ticket_return$' -v ./urex
```

Run the full suite on the same host.

```sh
go vet ./...
go test -count=1 -timeout=120s ./...
go test -race -count=1 -timeout=120s ./...
```

For parser changes, run the input fuzzer with `go test -timeout=120s -run '^$' -fuzz '^FuzzCoreInput$' -fuzztime=10s .`.

CI runs normal and race binaries on Linux/amd64 and Linux/arm64 with Go 1.27.x and the current stable Go release. The amd64 job on Go 1.27.x also collects coverage from each test package. The portable job cross-builds the Linux targets and the portable packages for Windows/amd64 and Darwin/arm64. [CI workflow](../.github/workflows/ci.yml) · [Performance checks](../docs/performance.md)

The module consumer workflow installs the published release tag in two fresh Go module caches. The portable consumer sends a GET to a server core and checks the client preface, request target and ticket completion. A separate Linux runner verifies the native executable, starts the installed binding on a urex runtime, polls its driver after a wake and checks shutdown. You can also select an exact published version manually. [Module consumer workflow](../.github/workflows/consumer.yml)
