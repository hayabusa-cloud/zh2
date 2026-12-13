# Measuring performance

Measure on the compiler, kernel, CPU and workload you intend to deploy. Separate cold provisioning, provisioned protocol execution, native I/O, and allocating convenience codecs. Record Go version, kernel, architecture, CPU, relevant settings and the selected module graph.

The hosted benchmarks run the core exchange, both frame encoders, request selection and five native resident wake cases on Linux/amd64 and Linux/arm64. Each runner uses one Go scheduler processor and collects ten samples per case with a 200 ms benchmark duration. Open a run for the mean time and allocations per operation. Its artifact contains every sample, the Go version, the module graph and the host details. Compare runs on the same architecture when evaluating a change. [Benchmark runs](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)

## Request selection

Compare a direct field scan with `route.Opening` for the same health endpoint. Both selectors check the site, method and path. The cases cover a query, a miss with an escaped separator and an authority supplied by `host`. The benchmark excludes frame parsing and response processing. Check a complete exchange separately.

```sh
go test -run '^TestOpeningAllocations$' ./route
go test -run '^$' -bench '^BenchmarkOpening$' -cpu=1 -benchmem -benchtime=200ms -count=10 ./route
```

## Core and direct codec measurements

```bash
go test -timeout 120s -run '^TestCore(Provisioned|Connect)Allocations$' .
go test -timeout 120s -run '^$' -bench 'Benchmark(CoreExchange|FrameEncodeDirect)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreRequestAdmission(AfterBurst)?$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCorePeerReset$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCore(HeldTickets|FullCommandPool)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreHeldLoans$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreBlockedOutput(WithHeldTickets)?$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreRetirement$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkHpackFieldReuse$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench . -benchmem -benchtime=200ms -count=10 .
```

The CoreProvisioned and CoreConnect allocation tests measure the first exchange and then the total across 100 reused exchanges on one scheduler processor. A single allocation in either interval fails the check.

CorePeerReset feeds a request and its peer reset in one parser call. It varies the connection's command capacity and the number of response writes awaiting output.

CoreRetirement measures a retirement query after the last loan return and a repeated abort plus query while a closed connection still holds a loan. It varies the provisioned command and loan pool sizes. The initial abort is outside the timed loop.

CoreExchange includes startup, repeated requests, literal HPACK fields, copied response DATA, retention/return and connection reuse. FrameEncodeDirect compares the standalone encoder with a direct implementation of the same frame and copy. It establishes no cost equivalence for the connection engine or a distributed application.

CoreRequestAdmission measures request admission, local reset before the first HEADERS and ticket return on a provisioned client. It compares sparse pools of 32 and 4,096 slots with the default peer limit, and a 4,096-slot pool with an advertised limit of 100. A separate case times refusal while one queued request occupies a peer limit of one.

CoreRequestAdmissionAfterBurst measures the same refusal after a client has filled 512 slots and retired all but the last. The pool reserves its full capacity at construction. Stream scans visit only slots initialized during the current connection incarnation, so the last live request in this workload still requires a full scan.

CoreHeldTickets measures a complete request and a final response on one persistent connection. Each endpoint has one available command slot after 0, 63 or 511 completed tickets. The measured exchange includes admission, frame processing and returning both new tickets.

CoreFullCommandPool measures a refused DATA admission while the caller holds every completed ticket. It varies the pool from 16 to 4,097 slots on one open stream. An empty root word reports a full pool. When slots are available, admission selects the lowest one in at most three word reads.

CoreHeldLoans measures receiving one empty DATA frame, attempting to retain it and returning any newly acquired loan. The cases cover an empty pool, one available slot and a full pool. Empty DATA isolates descriptor selection from payload copying and flow-control output. CoreExchange exercises retention with a nonempty payload.

CoreBlockedOutput measures one service attempt with 1, 16, 128 or 512 open streams. Each stream has DATA waiting for credit. CoreBlockedOutputWithHeldTickets keeps one blocked stream and varies the number of completed tickets still held by the caller. Output selection visits initialized stream slots, checks the first unfinished command on each active stream and serves the oldest eligible command after pending controls. Include CoreExchange when measuring ordinary request and response traffic.

HpackFieldReuse separates exact static matches, repeated common names, repeated custom names and changing values that exceed table capacity. It reports encoded wire bytes alongside CPU time and allocations after cold setup. Compare both hits and misses: dynamic lookup can avoid retransmitting values, while misses still pay for that search. These convenience-codec measurements do not replace the provisioned core checks.

Change payload sizes, capacities, concurrency and fragmentation to match your workload. Use repeated runs and a comparison tool such as benchstat when already installed. Inspect CPU and allocation profiles for a representative case:

```bash
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreExchange$' -benchtime=1s -cpuprofile=cpu.out -memprofile=mem.out .
go tool pprof cpu.out
go tool pprof -alloc_space mem.out
```

## Native measurements

Build locally with standard Go 1.27 or later, then run the executable on Linux 6.18 or later. Remote hosts need only the executable.

```bash
go test -c -o /tmp/zh2-native.test ./urex
# On the target Linux host:
./zh2-native.test -test.timeout=120s -test.run '^TestNativeProvisionedSendAllocations$' -test.v
./zh2-native.test -test.timeout=120s -test.run '^$' -test.bench '^BenchmarkNativeResidentWake$' -test.benchtime=200ms -test.benchmem -test.count=10
```

This allocation check includes first-use and reused command admission, native draft/record transfer, receipt handling and command completion after provisioning. It is not a throughput or tail-latency benchmark. Measure full applications against equivalent direct implementations on the same runtime, including identical ownership, copied bytes, flow control, scheduling and failure behavior.

NativeResidentWake measures one binding wake and one runtime poll. It covers an empty binding, a full binding and a 256-slot binding with one connection left after a burst of 16. The binding scans through its highest occupied slot. A closed connection with a retained DATA loan, command ticket or native receipt still occupies its slot, and service visits any holes below it. The surrounding urex poll also contributes to the measured time.

## Compiler and cost boundaries

```bash
go test -c -gcflags='code.hybscloud.com/zh2/...=-m=2' -o /tmp/zh2-native.test ./urex 2> escapes.txt
go test -c -gcflags='code.hybscloud.com/zh2/...=-S' -o /tmp/zh2-native.test ./urex 2> assembly.txt
```

A full Go tool distribution also provides `go tool objdump` for inspecting the
linked executable; compiler assembly output works with trimmed distributions.

Inspect cold allocations separately from hot paths. Accepted command copies, frame preparation, protocol-to-provider copies, bounded slot scans, generation checks and policy calls remain real work. The convenience HPACK codecs, StreamMap and FieldBlockAssembler can allocate; constructor costs are not part of provisioned-path claims. Zero allocation alone does not prove zero abstraction overhead.
