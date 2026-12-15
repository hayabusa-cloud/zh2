# Verification

From the module directory, run the portable core, routing and slot index tests with standard Go 1.27 or later.

```sh
go test -count=1 . ./route ./internal/slots
```

On Linux 6.18 or later with io_uring and loopback available, run the core, request routing and native binding together.

```sh
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

For parser changes, run the input fuzzer with `go test -run '^$' -fuzz '^FuzzCoreInput$' -fuzztime=10s .`.

CI runs normal and race binaries on Linux/amd64 and Linux/arm64 with Go 1.27.x and the current stable Go release. The amd64 job on Go 1.27.x also collects coverage from each test package. The portable job cross-builds the Linux targets and the portable packages for Windows/amd64 and Darwin/arm64. [CI workflow](../.github/workflows/ci.yml) · [Performance checks](../docs/performance.md)

The module consumer workflow installs the published release tag in two fresh Go module caches. The portable consumer sends a GET to a server core and checks the client preface, request target and ticket completion. A separate Linux runner verifies the native executable, starts the installed binding on a urex runtime, polls its driver after a wake and checks shutdown. You can also select an exact published version manually. [Module consumer workflow](../.github/workflows/consumer.yml)
