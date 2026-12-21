# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

用 Go 构建 HTTP/2 客户端和服务端。

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

## 概览

`zh2` 是一个用 Go 实现 HTTP/2 的软件包，包含可移植的协议核心和 Linux 原生绑定。

每个请求和对应的响应共用一个流。一条 TCP 连接可以承载多个 HTTP/2 流，因此服务端可以一边发送文件，一边响应健康检查。健康检查所在的流一结束，客户端就能使用检查结果，无需等待文件传输完成。

在 Linux 上，[urex](https://code.hybscloud.com/urex) 通过现有的 `io_uring` 事件循环处理 HTTP/2。`zh2/urex` 使用 `ByteStream` 收发数据，由 `Driver` 推进每条连接的协议状态。

| 包 | 职责 |
|---|---|
| [`code.hybscloud.com/zh2/urex`](urex) | 对接受的连接充当服务端，对主动发起的连接充当客户端。 |
| [`code.hybscloud.com/zh2/route`](route) | 从初始首部中读取请求目标，组合路由中间件。 |
| [`code.hybscloud.com/zh2`](docs/core.md) | 在每条连接预留的内存中处理帧、HPACK 首部压缩和流量控制。传输层提供输入字节并报告写入进度。 |

## 安装

urex 原生绑定需要 Linux 6.18 或更高版本，并启用 `io_uring`。在项目的 Go 模块中，使用 Go 1.27 或更高版本的标准工具链安装绑定。

```sh
go get code.hybscloud.com/zh2/urex
```

服务端示例使用 `zh2/route`，需要 [zh2 模块](go.mod) v0.1.0 或更高版本。

## 运行健康检查

在本仓库的根目录下启动[示例服务端](examples/health/main_linux.go)。

```sh
go run ./examples/health
```

看到 `Listening on 127.0.0.1:8080` 后，打开另一个终端，在同一目录下运行[客户端](examples/health/probe_linux.go)。

```sh
go run ./examples/health -probe
```

客户端输出 `HEAD /healthz 200` 后退出。如果本机的 curl 支持 HTTP/2，还可以用它比较 GET 和 HEAD 的响应。

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/healthz
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

两次请求 `/healthz` 都会返回 `HTTP/2 200`。GET 返回正文 `ok`，HEAD 只返回相同的响应首部。`/ping` 则返回 `HTTP/2 204`。在第一个终端按 Ctrl+C 停止服务端。

示例为每个环注册 256 KiB 的固定缓冲区。urex 的默认值是每个环 64 MiB，两个环共 128 MiB。请为队列和尚未关闭完毕的环预留额外的锁定内存。详见[注册缓冲区](docs/native.md#registered-buffers)。

示例通过明文 TCP 直接使用双方预先约定的 HTTP/2。HTTPS 需要独立的 TLS 传输层，通过 ALPN 协商 `h2`。不支持 HTTP/1.1 Upgrade 和服务端推送。

## 服务端

服务端提供两个健康检查接口，都支持 GET 和 HEAD。`/ping` 返回 `204 No Content`。`/healthz` 返回 `200 OK`，GET 的响应正文为 `ok\n`，HEAD 只返回相同的响应首部。

`serve` 注册一个回调，在服务端开始监听时打印地址，并将事件处理器传给 `serveHTTP2`。

```go
func serve(ctx context.Context, addr string, opts urex.RuntimeOptions) error {
	var events urex.ServeMux
	events.OnListen(func(context.Context, urex.Listener) {
		fmt.Println("Listening on", addr)
	})
	return serveHTTP2(ctx, addr, opts, &events)
}
```

[`serveHTTP2` 函数](examples/health/main_linux.go)首先定义一个 `route.Handler`。它读取请求目标，并在同一个流上发送响应。

```go
ping := []zh2.Header{{Name: ":status", Value: "204"}}
ok := []zh2.Header{
	{Name: ":status", Value: "200"},
	{Name: "content-type", Value: "text/plain; charset=utf-8"},
}
body := []byte("ok\n")
missing := []zh2.Header{{Name: ":status", Value: "404"}}
methodNotAllowed := []zh2.Header{
	{Name: ":status", Value: "405"},
	{Name: "allow", Value: "GET, HEAD"},
}

var handle route.Handler = func(s zh2.StreamRef, req route.Target, _ bool) {
	path, _, _ := strings.Cut(req.RawPath(), "?")
	method := req.Method()
	var err error
	switch {
	case req.Form() != route.Path || (path != "/ping" && path != "/healthz"):
		_, err = s.SendHeaders(missing, true)
	case method != "GET" && method != "HEAD":
		_, err = s.SendHeaders(methodNotAllowed, true)
	case path == "/ping":
		_, err = s.SendHeaders(ping, true)
	default:
		// HEAD ends with the headers. GET ends with the body.
		head := method == "HEAD"
		_, err = s.SendHeaders(ok, head)
		if err == nil && !head {
			_, err = s.SendData(body, true)
		}
	}
	if err != nil {
		_ = s.Reset(zh2.ErrCodeInternalError)
	}
}
```

最后一次发送要设置流结束标志。对于 `HEAD /healthz`，将 `true` 传给 `SendHeaders`。对于 `GET /healthz`，则在发送响应正文时将这个参数传给 `SendData`。

每次调用成功后，输入的副本就已入队，返回的票据用于跟踪本地写入。服务端在 `OnComplete` 中归还每张票据，释放对应的命令槽位。

接下来，`serveHTTP2` 将处理函数接入运行时。`h2urex` 是导入 `zh2/urex` 时使用的别名。`Residents: 32` 为 32 条连接预留空间，每条连接可以承载多个流。`main` 提供上下文、地址和运行时选项。

```go
core := zh2.Options{
	OnHeaders: handle.Wrap(nil),
	OnComplete: func(t zh2.Ticket) {
		// Each queued command occupies a slot until its ticket is returned.
		if err := t.Return(); err != nil {
			log.Print(err)
		}
	},
}
binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: core})
if err != nil {
	return err
}
opts, err = binding.Configure(opts)
if err != nil {
	return err
}
handler := binding.Middleware()(events)
return urex.ListenAndServe(ctx, "tcp4", addr, handler, opts)
```

### 路由与背压

处理函数直接匹配未经解码的路径。它在第一个 `?` 处拆分 `RawPath()`，这样 `/healthz?live` 就能匹配 `/healthz`，而 `%2F` 等转义后的分隔符仍保持原样。

`handle.Wrap(nil)` 仅在收到请求的初始首部时调用一次处理函数。尾部字段不会再次触发路由。用 `route.Apply` 组合[请求中间件](docs/native.md#routing-a-server-request)，例如对每个请求检查目标主机和端口。用 `urex.Apply` 组合处理传输层事件的中间件。

示例在发送出错时重置流。如果要等待空位，请保留 `StreamRef` 和未能入队的命令所需的输入。例如，若 `SendHeaders` 已成功而 `SendData` 返回 `iox.ErrWouldBlock`，等空出槽位后只需重试 `SendData`。

## 客户端

[`probe` 函数](examples/health/probe_linux.go)发送一个 `HEAD /healthz` 请求。`:authority` 是服务端地址，`:path` 包含转义后的路径和可选的查询字符串。回调把状态码保存到函数的具名返回值 `status` 中。

收到服务端的首个 SETTINGS 帧后，`OnReady` 保存端点，通知事件循环尝试提交请求。如果 TCP 连接遭到拒绝，`events.OnError` 可能在 HTTP/2 启动前就收到错误。

```go
request := []zh2.Header{
	{Name: ":method", Value: "HEAD"},
	{Name: ":scheme", Value: "http"},
	{Name: ":authority", Value: addr},
	{Name: ":path", Value: "/healthz"},
}
var complete bool
var failure error
fail := func(cause error) {
	if !complete && failure == nil {
		failure = cause
	}
}
var binding *h2urex.Binding
var endpoint urex.Endpoint
var pending, wake bool
client := zh2.Options{
	OnReady: func(c *zh2.Conn) {
		// Request checks the saved endpoint on every attempt.
		endpoint, _ = binding.Endpoint(c)
		pending, wake = true, true
	},
	Wake: func() { wake = true },
	OnHeaders: func(_ zh2.StreamRef, fields []zh2.Header, end bool) {
		// The core validates :status. Copy its number before the fields expire.
		for _, f := range fields {
			if f.Name == ":status" {
				if code, _ := strconv.Atoi(f.Value); code >= 200 {
					status = code
				}
				break
			}
		}
		complete = end
	},
	OnData: func(_ zh2.StreamRef, _ zh2.DataChunk, end bool) { complete = end },
	OnReset: func(_ zh2.StreamRef, code uint32) {
		fail(fmt.Errorf("stream reset with code %d", code))
	},
	OnClose: func(_ *zh2.Conn, cause error) {
		if cause == nil {
			cause = io.ErrUnexpectedEOF
		}
		fail(cause)
	},
	OnComplete: func(t zh2.Ticket) {
		// The request write can finish while the response is pending.
		result, _ := t.Observe()
		if result.Err != nil {
			fail(result.Err)
		}
		if err := t.Return(); err != nil {
			fail(err)
		}
	},
}
var events urex.ServeMux
events.OnError(func(_ context.Context, err error) { fail(err) })
```

预期结果为 `status == 200`。客户端跳过 `103 Early Hints` 等临时响应，记录最终状态码。只有收到 `END_STREAM`，响应才算完整。最终响应首部、空 DATA 帧或尾部字段都可以携带这个标志。

客户端通过 `h2urex.New(h2urex.Options{Residents: 1, Core: client})` 为一条连接预留空间。调用 `Configure` 后，将 `binding.Middleware()(&events)` 和配置好的选项传给 `urex.NewRuntime`。

同一个 goroutine 依次调用 `Start` 和 `Connect`，然后反复调用 `Poll`，直到检查结束或超过五秒的时限。每轮先检查 `complete`，再检查 `failure`。即使连接在同一轮中随后关闭，也能保留完整的响应。

服务端可以暂时将并发流上限设为零。如果 `binding.Request` 返回 `iox.ErrWouldBlock`，客户端会保留待提交的请求，等 `Wake` 通知事件循环重试。请求一旦被接受，后续唤醒就不会重复提交。

```go
if pending && wake {
	// A wake permits one attempt. Only admission consumes the request.
	wake = false
	_, _, err := binding.Request(endpoint, request, true)
	if err == nil {
		pending = false
	} else if !iox.IsWouldBlock(err) {
		return 0, err
	}
}
```

当 `Poll` 返回 `iox.ErrWouldBlock` 时，客户端调用 [iox](https://code.hybscloud.com/iox) 的 `Backoff.Wait`，避免空转。有进展时调用 `Reset`。最后由同一个 goroutine 调用 `Shutdown`。

### 共享连接

本地写入可能在收到对端响应之前或之后完成。多个请求共用一条连接时，请为每个请求保留 `Request` 成功返回的两个句柄。

| 句柄 | 用途 |
|---|---|
| `zh2.StreamRef` | 保留完整引用，将响应首部、DATA 和流重置事件关联到对应的请求。 |
| `zh2.Ticket` | 在 `OnComplete` 中调用 `Observe` 检查本地写入结果。每张票据都要调用一次 `Return` 释放命令槽位，无需等待对端响应。 |

运行时可能会把同一个 `*zh2.Conn` 用于新连接。如果稍后还要在原连接上发起请求，请在 `OnReady` 中保存 `binding.Endpoint(c)` 返回的端点，再将它传给 `binding.Request`。

在[双请求示例](docs/native.md#waiting-for-a-response)中，对端只允许同时打开一个流。归还 `HEAD /left` 的票据后，客户端唯一的命令槽位就空出来了。即使已经收到 `200`，调用 `Request` 提交 `HEAD /right` 仍会返回 `iox.ErrWouldBlock`。等到一个空 DATA 帧结束第一个流，重试才会成功。

每个调用方用 [sess](https://code.hybscloud.com/sess) 描述发送和接收操作。[kont](https://code.hybscloud.com/kont) 保留挂起的发送操作，[cove](https://code.hybscloud.com/cove) 在每次尝试时检查权限。[tempo](https://code.hybscloud.com/tempo) 分别记录每个流的结果，供 [takt](https://code.hybscloud.com/takt) 恢复对应的调用方。

## 连接生命周期

请在驱动运行时的 goroutine 上串行调用连接 API。应用回调可以提交命令或重置流，等回调返回后再继续轮询。

过滤传输层事件不会停用 HTTP/2 驱动。要控制允许哪些协议操作，请使用 `zh2.Options.Check`。检查过程不能产生副作用。`Check` 和 `Wake` 都不能再次调用协议核心。

- **缓冲区。** 首部字段、路由目标和 DATA 仅在回调期间有效。请复制需要保留的首部名和值。若要保留 DATA，请在 `OnData` 中调用 `DataChunk.Retain`。调用成功后，载荷会被复制到独立的存储区，并继续占用流量控制额度，直到调用 `DataLoan.Return`。即使流已重置或连接已关闭，每次借用也必须归还一次。
- **[CONNECT 隧道](docs/core.md#input-and-guards)。** 普通 CONNECT 要求指定主机和端口。使用扩展 CONNECT 时，在服务端设置 `EnableConnect`，等客户端收到该设置后再发起请求。两种请求都应省略 `Content-Length`。服务端接受要发送的 2xx 响应首部后，`StreamRef.Tunnel()` 返回真。客户端则在验证这些首部后进入隧道状态。
- **[平稳关闭](docs/native.md#shutdown)。** 对每条连接调用 `Conn.Drain(deadline)`，停止接受新请求并发送 GOAWAY。继续轮询，等连接关闭后调用 `Runtime.Shutdown`。若返回 `urex.ErrDrainTimeout`，先归还剩余票据和借用的缓冲区，再对同一运行时重试关闭操作。

## 可移植的协议核心

urex 原生绑定会自动驱动协议核心。如果自行实现传输层，可用 `go get code.hybscloud.com/zh2` 安装协议核心。用 `NewConn` 和 `Start` 初始化每条连接，然后遵循[核心接口约定](docs/core.md#binding-algorithm)。

| 操作 | 调用方职责 |
|---|---|
| `Input(p, quantum)` | 即使返回错误，`p[:n]` 也已被消费。若 `Conn.Closed()` 为真，停止解析。遇到 `iox.ErrMore` 时，保留 `p[n:]` 供下一轮处理。遇到 `iox.ErrWouldBlock` 时，等待更多字节。返回 `nil` 时，首部块仍可能需要后续的 CONTINUATION 帧。输入结束时调用 `InputEnd`。 |
| `NextOutput` | 提交前再次检查 `Output.Ready`。若新的 SETTINGS 阻止发送已准备好的 DATA 帧，`Discard` 会释放当前输出并保留队列中的命令。 |
| `Accept`, `AcceptAfterInput` | 传输层接受输出时，输入队列为空就调用 `Accept`，否则调用 `AcceptAfterInput(pending)`，传入尚未读取的对端字节数。 |
| `Advance(n, err)` | 传输层释放缓冲区后，报告实际写入的总字节数和错误。`Result.Written` 只统计本地确认写入的 DATA 载荷字节数。 |
| `Reuse` | 仅在 `Conn.Retired()` 返回真后复用连接。 |

## 验证

在模块根目录运行可移植部分的测试。

```sh
go test -count=1 -timeout=120s . ./route ./internal/slots
```

在已启用 `io_uring` 且可使用回环接口的 Linux 系统上，运行包括原生绑定在内的全部测试并检测数据竞争。

```sh
go test -race -count=1 -timeout=120s ./...
```

原生绑定将输出复制到 urex 管理的缓冲区。请分别测量建立连接和在已有连接上收发请求与响应的成本。[测试指南](agents/verification.md) · [基准测试与内存分配](docs/performance.md)

[客户端与服务端示例](urex/example_test.go) · [让 urex 处理程序支持 HTTP/2](docs/migration.md) · [使用指南](AGENTS.md)

## 许可证

[MIT](LICENSE) · ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
