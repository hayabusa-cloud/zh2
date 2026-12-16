# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zh2` 为运行在 [urex](https://code.hybscloud.com/urex) 上的 Go 客户端和服务端提供 HTTP/2 支持。每个请求和对应的响应使用同一个流。HTTP/2 在一条 TCP 连接上复用多个流，因此后发起的请求也可以先完成。例如，服务端可以在一个流上传输文件，同时在另一个流上响应健康检查。

在 Linux 上，urex 通过现有的 `io_uring` 事件循环处理 HTTP/2。`zh2/urex` 使用 `ByteStream` 收发数据，由 `Driver` 推进每条连接的协议状态。

| 包 | 职责 |
|---|---|
| [`code.hybscloud.com/zh2/urex`](urex) | 对接受的连接充当服务端，对主动发起的连接充当客户端。 |
| [`code.hybscloud.com/zh2/route`](route) | 从初始首部中读取请求目标，组合路由中间件。 |
| [`code.hybscloud.com/zh2`](docs/core.md) | 在每条连接预留的内存中处理帧、HPACK 和流量控制。传输层提供输入字节并报告写入进度。 |

## 安装

urex 原生绑定需要 Linux 6.18 或更高版本，并启用 `io_uring`。在项目的 Go 模块中，使用 Go 1.27 或更高版本的标准工具链安装绑定。

```sh
go get code.hybscloud.com/zh2/urex
```

服务端示例使用 `zh2/route`，需要 [zh2 模块](go.mod) v0.1.0 或更高版本。

默认情况下，urex 为每个环注册 64 MiB 的缓冲区。用同一账号同时运行服务端和客户端时，这些缓冲区共需锁定 128 MiB 内存。请为仍在关闭的环留出余量，也可以[缩小测试用的缓冲区](docs/native.md#registered-buffers)。

示例通过明文 TCP 直接使用双方预先约定的 HTTP/2。HTTPS 需要独立的 TLS 传输层，通过 ALPN 协商 `h2`。不支持 HTTP/1.1 Upgrade 和服务端推送。

## 服务端

服务端提供两个健康检查接口，都支持 GET 和 HEAD。`/ping` 返回 `204 No Content`。`/healthz` 返回 `200 OK`，GET 的响应正文为 `ok\n`，HEAD 只返回相同的响应首部。

将下列代码用作 `func serve(ctx context.Context, addr string) error` 的函数体。导入 `context`、`strings`、`code.hybscloud.com/urex`、`code.hybscloud.com/zh2` 和 `code.hybscloud.com/zh2/route`，并为 `code.hybscloud.com/zh2/urex` 指定别名 `h2urex`。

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

core := zh2.Options{
	OnHeaders:  handle.Wrap(nil),
	OnComplete: func(t zh2.Ticket) { _ = t.Return() },
}
binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: core})
if err != nil {
	return err
}
opts, err := binding.Configure(urex.DefaultRuntimeOptions())
if err != nil {
	return err
}
handler := binding.Middleware()(urex.NoopHandler{})
return urex.ListenAndServe(ctx, "tcp4", addr, handler, opts)
```

`Residents: 32` 为 32 条连接预留空间，每条连接可以承载多个流。调用 `serve(ctx, "127.0.0.1:8080")` 后，在另一个终端发送以下请求，预期依次收到 `HTTP/2 200` 和 `HTTP/2 204`。

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

### 路由与背压

处理函数直接匹配未经解码的路径。它在第一个 `?` 处拆分 `RawPath()`，这样 `/healthz?live` 就能匹配 `/healthz`，而 `%2F` 等转义后的分隔符仍保持原样。

`handle.Wrap(nil)` 仅在收到请求的初始首部时调用一次处理函数。尾部字段不会再次触发路由。用 `route.Apply` 组合[请求中间件](docs/native.md#routing-a-server-request)，例如对每个请求检查目标主机和端口。用 `urex.Apply` 组合处理传输层事件的中间件。

最后一次发送要设置流结束标志。对于 `HEAD /healthz`，将 `true` 传给 `SendHeaders`。对于 `GET /healthz`，则在发送响应正文时将这个参数传给 `SendData`。

每次调用成功后，输入的副本就已入队，返回的票据用于跟踪本地写入。服务端在 `OnComplete` 中归还每张票据，释放对应的命令槽位。

示例在发送出错时重置流。如果要等待空位，请保留 `StreamRef` 和未能入队的命令所需的输入。例如，若 `SendHeaders` 已成功而 `SendData` 返回 `iox.ErrWouldBlock`，等空出槽位后只需重试 `SendData`。

## 客户端

客户端用一次 `HEAD /healthz` 请求检查上面的服务端。将 `addr` 设为 `127.0.0.1:8080`，导入 `strconv` 解析状态码。对于 HTTP 和 HTTPS 请求，请将转义后的路径和可选的查询字符串放在 `:path` 中。

收到服务端的首个 SETTINGS 帧后，`OnReady` 提交请求。如果 TCP 连接遭到拒绝，`events.OnError` 可能在 HTTP/2 启动前就收到错误。

```go
request := []zh2.Header{
	{Name: ":method", Value: "HEAD"},
	{Name: ":scheme", Value: "http"},
	{Name: ":authority", Value: addr},
	{Name: ":path", Value: "/healthz"},
}
var (
	status       int
	complete     bool
	stopped      bool
	requestErr   error
	transportErr error
)
client := zh2.Options{
	OnReady: func(c *zh2.Conn) {
		_, _, requestErr = c.Request(request, true)
	},
	OnHeaders: func(_ zh2.StreamRef, fields []zh2.Header, end bool) {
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
	OnData:  func(_ zh2.StreamRef, _ zh2.DataChunk, end bool) { complete = end },
	OnReset: func(zh2.StreamRef, uint32) { stopped = true },
	OnClose: func(*zh2.Conn, error) { stopped = true },
	OnComplete: func(t zh2.Ticket) {
		result, _ := t.Observe()
		requestErr = result.Err
		_ = t.Return()
	},
}
var events urex.ServeMux
events.OnError(func(_ context.Context, err error) {
	if transportErr == nil {
		transportErr = err
	}
})
```

1. 调用 `h2urex.New(h2urex.Options{Residents: 1, Core: client})` 创建绑定。和服务端一样调用 `Configure`，然后把 `binding.Middleware()(&events)` 和配置好的选项传给 `urex.NewRuntime`。
2. 在同一个 goroutine 上依次调用 `runtime.Start(ctx)` 和 `runtime.Connect("tcp4", addr)`，逐一检查错误。循环调用 `runtime.Poll()`，直至探测结束或到达截止时间。遇到 `iox.ErrWouldBlock` 时退避，轮询因错误终止时报告该错误。
3. 每次轮询后先检查 `complete`。若为真，即使连接已关闭，也应读取 `status`。否则，只要 `requestErr != nil`、`transportErr != nil` 或 `stopped` 中任一条件成立，就停止探测。在同一个 goroutine 上关闭运行时。

预期结果为 `status == 200`。客户端跳过 `103 Early Hints` 等临时响应，记录最终状态码。只有收到 `END_STREAM`，响应才算完整。最终响应首部、空 DATA 帧或尾部字段都可以携带这个标志。

### 共享连接

上面的示例只跟踪一个请求。多个请求并发时，应分别记录每个流的状态。本地写入可能在对端响应到达前就已完成，因此 `Request` 成功时会返回两个句柄。

| 句柄 | 用途 |
|---|---|
| `zh2.StreamRef` | 保留完整引用，将响应首部、DATA 和流重置事件关联到对应的请求。 |
| `zh2.Ticket` | 在 `OnComplete` 中调用 `Observe` 检查本地写入结果。每张票据都要调用一次 `Return` 释放命令槽位，无需等待对端响应。 |

运行时可能会把同一个 `*zh2.Conn` 用于新连接。如果稍后还要在原连接上发起请求，请在 `OnReady` 中保存 `binding.Endpoint(c)` 返回的端点，再将它传给 `binding.Request`。

[双请求示例](docs/native.md#waiting-for-a-response)使用 `sess` 和 `kont` 分别挂起两个调用方。`cove` 检查是否允许恢复执行，`tempo` 记录各个流的结果，`takt` 推进等待中的计算。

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
go test -count=1 . ./route ./internal/slots
```

在已启用 `io_uring` 且可使用回环接口的 Linux 系统上，运行包括原生绑定在内的全部测试并检测数据竞争。

```sh
go test -race -count=1 ./...
```

原生绑定将输出复制到 urex 管理的缓冲区。请分别测量建立连接和在已有连接上收发请求与响应的成本。[测试指南](agents/verification.md) · [基准测试与内存分配](docs/performance.md)

[客户端与服务端示例](urex/example_test.go) · [让 urex 处理程序支持 HTTP/2](docs/migration.md) · [贡献指南](AGENTS.md)
