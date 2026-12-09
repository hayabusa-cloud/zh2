# Verification

From the module directory, run the portable core tests with standard Go 1.27 or later.

```sh
go test -count=1 .
```

On Linux 6.18 or later with io_uring and loopback available, run the core and native binding together.

```sh
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

For parser changes, run the input fuzzer with `go test -run '^$' -fuzz '^FuzzCoreInput$' -fuzztime=10s .`. See [CI](../.github/workflows/ci.yml) for cross-builds and the [performance guide](../docs/performance.md) for allocation checks and benchmarks.
