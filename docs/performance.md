# Measuring performance

Measure on the compiler, kernel, CPU and workload you intend to deploy. Separate cold provisioning, provisioned protocol execution, native I/O, and allocating convenience codecs. Record Go version, kernel, architecture, CPU, relevant settings and the selected module graph.

The hosted benchmarks run the core exchange, both frame encoders, request selection, native wake and endpoint lookup on Linux/amd64 and Linux/arm64. Each runner uses one Go scheduler processor and collects ten samples per case with a 200 ms benchmark duration. Open a run for the mean time and allocations per operation. Its artifact contains every sample, the Go version, the module graph and the host details. Compare runs on the same architecture when evaluating a change. [Benchmark runs](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)

## Request selection

Compare a direct field scan with `route.Opening` for the same health endpoint. Both selectors check the site, method and path. The cases cover a query, a miss with an escaped separator and an authority supplied by `host`. The benchmark excludes frame parsing and response processing. Check a complete exchange separately.

`OpeningHandlers` measures delivery on an open stream. Both callbacks project the same fields and check the authority before dispatching the GET. The direct callback does this inline. The wrapped callback uses `route.Apply` with one middleware. Construction and connection setup happen before timing starts.

```sh
go test -run '^Test(Opening|Handler)Allocations$' ./route
go test -run '^$' -bench '^BenchmarkOpening(Handlers)?$' -cpu=1 -benchmem -benchtime=200ms -count=10 ./route
```

## Core and direct codec measurements

```bash
go test -timeout 120s -run '^Test(CoreProvisioned|CoreConnect|CoreDataInput|CoreFieldBlock|CoreAbort|ReceiveGrant|CoreGrantBurst|ResetCommand)Allocations$' .
go test -timeout 120s -run '^$' -bench '^BenchmarkCore(DataInput|ReceiveGrant|GrantBurst|GrantWithParkedRequests)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreSettingsWindow$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench 'Benchmark(CoreExchange|FrameEncodeDirect)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreRequestAdmission(AfterBurst)?$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreStream(Admission|Lookup|Service)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreReadyOutput$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCorePeerReset$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 180s -run '^$' -bench '^BenchmarkCoreResetWithHeldTickets$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCore(HeldTickets|FullCommandPool)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreHeldLoans$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCoreBlockedOutput(AfterData|AfterLoan|AfterUpdate|WithHeldTickets)?$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCore(Abort|Drained|PeerGoAway|GoAwayCycle|Retirement|Reuse)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkHpackFieldReuse$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench '^BenchmarkCore(HeaderTable|FieldBlock)$' -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -run '^$' -bench . -benchmem -benchtime=200ms -count=10 .
```

The allocation tests above measure the first operation and then the total across 100 repetitions on one scheduler processor. A single allocation in either interval fails the check. The counters cover the process. If an unexpected count appears, check the allocating goroutine before attributing it to the protocol.

CoreDataInput measures a 16 KiB DATA frame and both window updates. Compare a complete frame with and without `OnData`, then split the same delivery in the header or halfway through the payload. The callback counts bytes without retaining them.

CoreReceiveGrant processes a one-byte DATA frame and sends both window updates on an open stream. Direct starts with no queued input. Queued reports the next frame as already received when the transport accepts each update.

CoreGrantBurst delivers one byte on each of 1, 32, 128 or 512 open streams. A burst drains one connection update and one update per stream. The mixed cases also send an empty response DATA frame on each stream. The blocked cases queue one byte per response after exhausting the connection send window. The owner must still return receive credit on every stream.

CoreGrantWithParkedRequests returns credit for one byte on an open response while the peer's concurrency limit holds back new requests. Vary the number of waiting requests to measure their effect on the cost of serving that response.

CoreSettingsWindow processes a peer SETTINGS frame and writes its ACK. Vary the number of open streams and the number of initial window changes per frame. Cases labeled `peak-512` open 512 streams and retire the oldest before timing starts. Compare them with the same number of open streams on a fresh connection to measure the cost of an earlier burst.

CorePeerReset feeds a request and its peer reset in one parser call. It varies the connection's command capacity and the number of response writes awaiting output.

CoreResetWithHeldTickets measures a local reset before transmission. Each iteration queues a request and DATA, resets the stream and returns its tickets. Setup fills the other slots with completed tickets. Compare two adjacent commands near the end of the pool, 65 commands with a gap before the last one and a stream using the entire pool.

CorePeerGoAway measures a repeated limit after a burst. Every surviving request has reached the transport and falls within the peer's limit.

CoreGoAwayCycle opens 512 requests and drains the connection as the peer refuses one, two or all 512 requests per GOAWAY. Each iteration includes the opening frames, refusal callbacks, local GOAWAY and connection reuse. With no queued openings, the core looks up a single crossed client ID directly. For a narrow range it looks up IDs and visits the affected groups in slot order. It scans all initialized slots when openings are queued or the range is wide.

CoreDrained measures the owner's shutdown check after sending GOAWAY. Compare a busy connection with one that has finished all but its last request, then with one that has finished every request. The burst and stream resets happen before timing starts.

CoreAbort starts a provisioned connection, fills the command slots on one stream, aborts and reuses the connection. Both cases return each ticket in `OnComplete`. The `nested` case also calls `Abort` from every completion.

CoreRevocation measures a client that loses its transport with one opening HEADERS write in flight. Each cycle includes startup, request admission, revocation, a one-byte receipt, ticket return and reuse. Vary the command capacity to check that the sole outstanding write takes the same number of slot inspections.

Closing the parent invalidates all stream references at once. After a separate `Revoke`, an `Abort` that completes no tickets still checks whether an open stream requires a wake. An empty lookup tree or an open root gives an immediate answer. With a closed root, the core may have to inspect the initialized stream slots.

CoreReuse measures `Reuse`, `Start` and `Abort` with either no requests or one queued request. It varies the provisioned stream and header limits while keeping the work fixed. Construction is outside the timed loop. On reuse the core resets both stream indexes at their roots and clears header references up to the largest section decoded on that connection, including partial sections.

CoreRetirement measures a retirement query after the last loan return and a repeated abort plus query while a closed connection still holds a loan. It varies the provisioned command and loan pool sizes. The initial abort is outside the timed loop.

CoreExchange includes startup, repeated requests, literal HPACK fields, copied response DATA, retention/return and connection reuse. FrameEncodeDirect compares the standalone encoder with a direct implementation of the same frame and copy. It establishes no cost equivalence for the connection engine or a distributed application.

CoreFieldBlock delivers repeated 103 Early Hints responses on one open stream. Compare a short Link field with a large one sent in a single HEADERS frame or split across HEADERS and CONTINUATION. Each iteration includes frame processing, HPACK decoding, field validation and callback delivery. Encoding happens before timing starts.

CoreHeaderTable keeps a client and server connected. The server echoes an `x-version` field on each response. Compare a repeated value with rotating 24-byte and 1,024-byte values to measure the cost of lookup, insertion and eviction in both directions. Setup and warmup are outside the timed loop.

CoreRequestAdmission measures request admission, local reset before the first HEADERS and ticket return on a provisioned client. It compares sparse pools of 32 and 4,096 slots with the default peer limit, and a 4,096-slot pool with an advertised limit of 100. A separate case times refusal while one queued request occupies a peer limit of one.

CoreRequestAdmissionAfterBurst measures the same refusal after a client has filled 512 slots and retired all but the last. Checking the peer limit uses connection counters, so the position of the remaining request does not affect the check.

CoreStreamAdmission keeps all but the last stream slot occupied. Each iteration opens a request and withdraws it before the transport accepts it. The core finds the lowest recycled slot in at most three word reads. When no recycled slot is available, it takes the next unused slot if capacity remains. Pools above 64 slots allocate the additional bitmap words at construction and initialize each word as the first slot it covers comes into use.

CoreStreamLookup delivers one empty DATA frame per iteration. The rotating cases visit consecutive client streams in turn. The shared-bits case opens IDs 1, 7, 31 and so on through 2³¹−1, then delivers to the last one. This exercises the longest lookup path. All client IDs are odd, so the core can use two of the remaining 30 bits at each branch and reach any stream in at most 16 slot visits.

CoreStreamService feeds a WINDOW_UPDATE for the last stream and checks for eligible output. Vary the peak and live counts to compare many quiet streams with a connection that has just retired most of them.

CoreReadyOutput keeps a fixed number of streams ready. Each iteration sends an empty DATA frame and queues another on the same stream. This keeps flow-control windows fixed. Compare one ready stream with a fully busy connection. The `parked` and `connection` cases hold an older upload behind an exhausted stream or connection window, respectively. The `opening` cases hold an older request behind a reduced peer stream limit. Compare each with the same number of live streams to see how a blocked command affects its ready neighbors.

In the `peer-end` cases, the server finishes a response before the client sends its window updates. The client keeps uploading on that stream. Compare these cases with the same number of ready streams to measure the cost of scheduling after one receive direction closes.

CoreCreditStep models a peer that returns one byte of connection credit at a time. Each iteration checks that output is blocked, grants credit and sends one byte on the oldest eligible stream. Compare one-byte commands, which return and reuse a ticket every turn, with 256-byte commands, which usually keep the same ticket. Stream windows stay positive throughout.

The scheduler rotates among connection credit, stream resets, stream credit and application commands. Resets and stream credit each have their own bitmap and cursor. Preparing a stream update removes its accumulated credit. A new grant can arrive while the update is still borrowed. A reset stays pending until withdrawal or write completion. Only transport admission advances the rotation.

Each index fits in one word for up to 64 streams. Larger pools reserve one bit per slot plus summary bits for nonempty words at construction. Finding the next slot can read a partial word at each level, wrap at the root and descend to the first occupied slot. This takes at most five bitmap word reads once the set is known to be nonempty.

When a command can win the turn, the scheduler considers the first pending command on each stream. Some can run immediately, some need connection credit and others need permission to open a stream. The scheduler remembers the earliest possible position in each group. When credit changes, it checks the oldest enabled position directly. If that command is blocked or behind another command on its stream, one scan of the marked streams refreshes all three positions.

CoreHeldTickets measures a complete request and a final response on one persistent connection. Each endpoint has one available command slot after 0, 63 or 511 completed tickets. The measured exchange includes admission, frame processing and returning both new tickets.

CoreFullCommandPool measures a refused DATA admission while the caller holds every completed ticket. It varies the pool from 16 to 4,097 slots on one open stream. An empty root word reports a full pool. When slots are available, admission selects the lowest one in at most three word reads.

CoreHeldLoans measures receiving one empty DATA frame, attempting to retain it and returning any newly acquired loan. The cases cover an empty pool, one available slot and a full pool. Empty DATA isolates descriptor selection from payload copying and flow-control output. CoreExchange exercises retention with a nonempty payload.

CoreBlockedOutput repeatedly polls a connection with 1, 16, 128 or 512 streams waiting for DATA credit. After the first empty search, further polls skip the stream scan.

CoreBlockedOutputAfterData and CoreBlockedOutputAfterLoan keep one response open while the peer’s stream limit blocks 1, 16, 128 or 512 queued requests. Both receive an empty, unpadded DATA frame and poll for output. AfterData consumes it immediately. AfterLoan retains and returns it before polling. Neither path adds credit or frees an opening, so the core can reuse the previous empty search.

CoreBlockedOutputAfterUpdate adds credit to an already positive connection window before each poll. The numbered cases wait for stream credit. In the `openings` cases, the peer has lowered its stream limit to zero after the client queued its requests. The owner still receives a wake in both cases when configured. The core can reuse the empty search until a change can enable output.

CoreBlockedOutputWithHeldTickets keeps one blocked stream and varies the number of completed tickets still held by the caller. Include CoreExchange when measuring ordinary request and response traffic.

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
./zh2-native.test -test.timeout=120s -test.run '^$' -test.cpu=1 -test.bench '^BenchmarkNative(ResidentWake|Endpoint|Lookup)$' -test.benchtime=200ms -test.benchmem -test.count=10
```

The allocation check provisions the wait loop's timer before counting the first HEADERS and DATA sends. It then counts allocations across 100 more DATA sends. Both checks include command admission, native record transfer, receipt handling and command completion on one scheduler processor.

`NativeResidentWake` measures one binding wake and one runtime poll. `NativeEndpoint` looks up the last live core with `Binding.Endpoint`. `NativeLookup` goes the other way, resolving an endpoint with `Binding.Connection`. Its `rotate` cases visit each live endpoint in turn. Setup and retirement finish before timing starts.

Compare `peak=96/live=96` with `live=1/last` and `live=2/ends`. The latter keeps only the first and last connections after the burst. The 512-peer case uses a larger ring, so compare it across builds with the same settings. The driver skips contiguous runs of vacant slots while preserving service order. A closed connection still occupies its slot while it holds a DATA loan, command ticket or native receipt.

The binding assigns each new connection to the lowest vacant slot whose core accepts reuse. It skips occupied slots using a bitmap. Up to 64 residents fit in one word. Larger bindings allocate the extra words during construction. A full pool can refuse admission by checking the root word alone.

`Binding.Connection` checks the first occupied slot for the full endpoint. `Binding.Endpoint` checks both ends for the borrowed core. Both methods scan short spans directly and use an index when the span exceeds 64 slots.

Bindings configured for more than 64 residents allocate one table at setup, with eight bytes per bucket and the bucket count rounded up to a power of two. The core stays with its slot. Finalization removes the live descriptor from the table immediately. The full endpoint stays indexed for completion handling until the slot retires. Public lookups stop resolving it at revocation.

Each lookup compares the complete identity within the selected bucket. Several identities can share a bucket. Measure connection churn, throughput and tail latency separately under representative application load.

## Compiler and cost boundaries

```bash
go test -c -gcflags='code.hybscloud.com/zh2/...=-m=2' -o /tmp/zh2-native.test ./urex 2> escapes.txt
go test -c -gcflags='code.hybscloud.com/zh2/...=-S' -o /tmp/zh2-native.test ./urex 2> assembly.txt
```

A full Go tool distribution also provides `go tool objdump` for inspecting the
linked executable; compiler assembly output works with trimmed distributions.

The writer reserves nine bytes before each DATA body and the outgoing HPACK block. It writes frame headers directly into this space and then into bytes released by previous frames. A partial receipt keeps the same frame in place. [Short DATA grants](../engine_regression_test.go) and [field list capacity](../engine_hpack_test.go) exercise those limits.

Inspect cold allocations separately from hot paths. Accepted command copies, frame preparation, protocol-to-provider copies, bounded slot scans, generation checks and policy calls remain real work. The convenience HPACK codecs, StreamMap and FieldBlockAssembler can allocate; constructor costs are not part of provisioned-path claims. Zero allocation alone does not prove zero abstraction overhead.
