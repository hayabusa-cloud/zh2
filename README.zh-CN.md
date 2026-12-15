# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

使用 `zh2` 的 urex 服务可以在处理一个请求的同时，通过同一条 TCP 连接响应健康探测。每个请求都有自己的 `StreamRef`，处理函数用它在对应的流上发送响应。urex 客户端也可以用同一个绑定打开流并接收响应。

在 Linux 上，`code.hybscloud.com/zh2/urex` 将 urex 运行时基于 io_uring 的 `ByteStream` 和 `Driver` 接到可移植的 Go 协议核心。核心在每条连接预留的空间内处理 HTTP/2 帧、HPACK 和流量控制。

## 安装

使用标准 Go 1.27 或更高版本安装模块。原生示例在 Linux 6.18 或更高版本上运行，通过 TCP 使用明文 HTTP/2。每个 urex 环默认注册 64 MiB 的缓冲区。用同一账号同时运行这两个示例时，请预留 128 MiB 可锁定内存，并为尚未完成清理的环留出余量。[减小测试用的缓冲区](docs/native.md#registered-buffers)

```sh
go get code.hybscloud.com/zh2
```

单独构建时，Go 使用模块清单指定的 `urex` 发布版本。要同时开发两个模块，可以使用 Go 工作区。[模块依赖](go.mod)

## urex 中间件

这个服务提供两个健康检查端点。对于 `/ping`，它用一个头块返回 `204 No Content`。将 `SendHeaders` 的最后一个参数设为 `true`，响应便随这个头块结束。

```go
pingHeaders := []zh2.Header{{Name: ":status", Value: "204"}}
ping := func(s zh2.StreamRef) error {
	_, err := s.SendHeaders(pingHeaders, true)
	return err
}
```

### 返回 200 OK

在 `/healthz` 上，GET 和 HEAD 返回相同的状态码 `200` 和内容类型。GET 还会发送一行 `ok`，末尾带换行符。HEAD 的响应则在发送完响应头后结束。

```go
okHeaders := []zh2.Header{
	{Name: ":status", Value: "200"},
	{Name: "content-type", Value: "text/plain; charset=utf-8"},
}
body := []byte("ok\n")
health := func(s zh2.StreamRef, headOnly bool) error {
	if _, err := s.SendHeaders(okHeaders, headOnly); err != nil || headOnly {
		return err
	}
	_, err := s.SendData(body, true)
	return err
}
```

### 配置服务端

在同一个配置函数里定义 `ping` 和 `health`，导入 `strings` 和 [`code.hybscloud.com/zh2/route`](route)，在 `OnHeaders` 中选择处理函数。收到尾部字段时，服务器也会调用 `OnHeaders`，`route.Opening` 会跳过这些字段。这里，`/healthz` 和 `/healthz?live` 由同一个函数处理。请求字段只在回调期间有效。

```go
notFound := []zh2.Header{{Name: ":status", Value: "404"}}
methodNotAllowed := []zh2.Header{
	{Name: ":status", Value: "405"},
	{Name: "allow", Value: "GET, HEAD"},
}
server := zh2.Options{
	OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, _ bool) {
		target, ok := route.Opening(fields)
		if !ok {
			return
		}
		method := target.Method()
		path, _, _ := strings.Cut(target.RawPath(), "?")
		var err error
		switch {
		case target.Form() != route.Path || (path != "/ping" && path != "/healthz"):
			_, err = s.SendHeaders(notFound, true)
		case method != "GET" && method != "HEAD":
			_, err = s.SendHeaders(methodNotAllowed, true)
		case path == "/ping":
			err = ping(s)
		default:
			err = health(s, method == "HEAD")
		}
		if err != nil {
			_ = s.Reset(zh2.ErrCodeInternalError)
		}
	},
	OnComplete: func(t zh2.Ticket) { _ = t.Return() },
}
```

每条受理的写命令都会得到一张票据。本地写入完成时，`OnComplete` 归还票据，槽位便可再次使用。一次成功的 `GET /healthz` 用两张票据，响应头和正文各一张。如果写命令无法入队，这个服务会重置当前流。

如果需要先确认站点再选择路径，可以用 `route.Apply` [包装请求处理函数](docs/native.md#routing-a-server-request)。中间件只在收到初始请求头时执行一次。DATA 和尾部字段仍由该流原来的回调处理。

要运行这个服务，按包名导入 `code.hybscloud.com/zh2` 和 `code.hybscloud.com/urex`，并为 `code.hybscloud.com/zh2/urex` 指定别名 `h2urex`。

```go
binding, err := h2urex.New(h2urex.Options{Residents: 32, Core: server})
if err != nil {
	panic(err)
}
options, err := binding.Configure(urex.DefaultRuntimeOptions())
if err != nil {
	panic(err)
}
runtime, err := urex.NewRuntime(binding.Middleware()(urex.NoopHandler{}), options)
if err != nil {
	panic(err)
}
defer runtime.Shutdown()
```

`runtime.Start(ctx)` 成功后，用 `runtime.Listen("tcp4", addr)` 监听，并在同一个 goroutine 中持续调用 `runtime.Poll()`。将 `addr` 设为 `127.0.0.1:8080` 后，可以在另一个终端检查服务。

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:8080/healthz
```

输出应包含 `HTTP/2 200` 和一行 `ok`。把 `-i` 改为 `-I` 就会发送 HEAD，访问 `/ping` 则会收到没有正文的 204。[客户端和服务端示例](urex/example_test.go)

### 用 urex 客户端检查服务

urex 客户端也可以用 `HEAD /healthz` 检查同一台服务器。将 `addr` 设为服务端地址，例如 `127.0.0.1:8080`，并导入 `context` 和 `strconv`。这次检查只建立一条连接。收到服务端的首个 SETTINGS 帧时，`OnReady` 提交请求。`OnHeaders` 跳过 `103 Early Hints`，保存最终状态码。响应可能就此结束，也可能稍后才结束，例如以一个空的 DATA 帧结束。

```go
request := []zh2.Header{
	{Name: ":method", Value: "HEAD"},
	{Name: ":scheme", Value: "http"},
	{Name: ":authority", Value: addr},
	{Name: ":path", Value: "/healthz"},
}
var (
	status     int
	requestErr error
	complete   bool
	stopped    bool
)
client := zh2.Options{
	OnReady: func(c *zh2.Conn) {
		_, _, requestErr = c.Request(request, true)
	},
	OnHeaders: func(_ zh2.StreamRef, fields []zh2.Header, end bool) {
		complete = end
		for _, field := range fields {
			if field.Name != ":status" {
				continue
			}
			if code, _ := strconv.Atoi(field.Value); code >= 200 {
				status = code
			}
			return
		}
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
```

用 `h2urex.New(h2urex.Options{Residents: 1, Core: client})` 创建客户端绑定，按服务端示例配置运行时选项。即使 `Connect` 已经返回，TCP 连接仍可能在调用 `OnReady` 前被拒绝。这次检查独占一个运行时，可以在 urex 的错误回调中记录原因。

```go
var transportErr error
var events urex.ServeMux
events.OnError(func(_ context.Context, err error) {
	if transportErr == nil {
		transportErr = err
	}
})
handler := binding.Middleware()(&events)
```

将 `handler` 和配置好的选项传给 `urex.NewRuntime`。`Start` 成功后，检查 `runtime.Connect("tcp4", addr)` 返回的错误，再在同一个 goroutine 中轮询。为检查设定截止时间，`Poll` 返回 `iox.ErrWouldBlock` 时退避等待，遇到无法继续轮询的错误时将其返回给调用方。

先检查 `complete`。如果为 `true`，即使之后流被重置或连接已关闭，也可以读取 `status`。`/healthz` 的预期状态码是 `200`，`/ping` 是 `204`。如果在响应完成前发生传输错误（`transportErr`）、无法重试的请求错误（`requestErr`）、流重置或连接关闭（`stopped`），就结束检查，按响应不完整处理。

要在连接仍可用时重试因 `iox.ErrWouldBlock` 未被受理的请求，可在 `OnReady` 中保存 `binding.Endpoint(c)` 返回的端点，等有空闲容量后在该端点上调用 `binding.Request`。同一连接上有多个请求时，按 `StreamRef` 分别保存结果。[在一条连接上处理两个请求](docs/native.md#waiting-for-a-response)

## 核心 API

绑定在同一个 goroutine 中串行驱动核心。`Request`、`SendHeaders` 和 `SendData` 成功时会复制输入并返回票据。遇到 `iox.ErrWouldBlock`，调用方可以等容量恢复后重试。命令一经受理，就通过它的票据跟踪到完成。`Written` 记录本地确认写入的 DATA 字节数，对端的响应则通过接收回调到达。

| 操作 | API |
|---|---|
| 为客户端或服务端连接分配资源并启动连接 | `NewConn`, `Start` |
| 传入字节并通知输入结束 | `Input`, `InputEnd` |
| 发起请求、发送响应或重置流 | `Conn.Request`, `StreamRef.SendHeaders`, `SendData`, `Reset` |
| 读取本地写入结果并释放槽位 | `Ticket.Observe`, `Ticket.Return` |
| 向传输层提交输出并报告进度 | `NextOutput`, `Output.Ready`, `Accept`, `AcceptAfterInput`, `Advance`, `Discard` |
| 在回调后保留 DATA 并于使用完毕后归还 | `DataChunk.Retain`, `DataLoan.Return` |
| 排空、中止或复用连接 | `Drain`, `Tick`, `Abort`, `Retired`, `Reuse` |
| 检查流的准入、数据交付和输出恢复 | `Options.Check` |

根包还提供帧、载荷、SETTINGS 和 HPACK 的编解码工具。原生绑定通过 `Configure` 选择字节流提供方和传输策略。应用层即使过滤常规处理函数通知，绑定仍会继续驱动连接的 I/O。[原生绑定指南](docs/native.md)

## 输入、输出与数据保留

`Input(p, quantum)` 返回已消费的字节数。如果回调可能中止连接，先检查 `Conn.Closed()`。连接已关闭时，停止解析输入。遇到 `iox.ErrMore`，在下一轮传入 `p[n:]`。遇到 `iox.ErrWouldBlock`，等待更多输入。如果提供的字节恰好在一个 HEADERS 帧末尾用完，`Input` 可能返回 `nil`，此时头块仍在等待 CONTINUATION。

头字段和 DATA 只在各自的回调期间借用。如果稍后还要使用头字段，请先复制。`DataChunk.Retain` 将 DATA 复制到独立的存储区，传输层的输入缓冲区仍可接收控制帧。每份借出的数据都要归还一次，即使流已重置或连接已经关闭。

直接驱动输出时，在提交前检查 `Output.Ready`。传输层受理后调用 `Accept`。如果输入队列中还有已接收但未读取的数据，改用 `AcceptAfterInput(pending)`，传入未读字节数。待传输层释放已提交的字节后，再调用 `Advance(n, err)`。如果新的 SETTINGS 暂时阻止了尚未提交的 DATA 帧，`Discard` 可以让出输出位置，先发送控制帧，原 DATA 命令仍在队列中。[核心执行契约](docs/core.md)

## CONNECT 与关闭

原生绑定在明文 TCP 上直接从 HTTP/2 连接前言开始通信，即 prior knowledge 模式。HTTPS 需要单独的 TLS 字节流绑定，通过 ALPN 协商 `h2`。HTTP/1 Upgrade 和服务端推送不在支持范围内，路由由应用决定。

普通 CONNECT 和 RFC 8441 扩展 CONNECT 都可以建立隧道。服务端设置 `EnableConnect` 即可通告对扩展 CONNECT 的支持。客户端收到该设置后即可使用。服务端在核心受理待发送的 2xx 响应头时进入隧道，客户端在收到并验证这些响应头后进入隧道。`StreamRef.Tunnel` 可查询当前状态。WebSocket 等上层协议自行验证握手。

要平稳关闭连接，请在传输层仍可写入时调用 `Conn.Drain(deadline)`，然后继续轮询，让已受理的流完成。进入排空阶段后，连接不再接受新请求，并沿用首次传入的非零截止时间。如果 `Runtime.Shutdown` 返回 `urex.ErrDrainTimeout`，且仍有未归还的票据或借出的 DATA，请将其归还，再在同一运行时上重试 `Shutdown`。

## 验证与性能

运行 `go test -count=1 .` 可以测试可移植核心。在支持 io_uring 和本机回环的 Linux 6.18 或更高版本上，运行 `go test -race -count=1 ./...` 还可以测试原生绑定。[测试命令](agents/verification.md)

基准测试分别测量一次完整的 HTTP/2 交换、帧编码，以及唤醒并轮询一次原生驱动的成本。每次运行都会记录耗时、内存分配和主机信息。绑定会把输出复制到 urex 管理的缓冲区。请分别测量建立连接和在已有连接上处理请求的成本。[基准测试与内存分配检查](docs/performance.md)

[让 urex 处理程序支持 HTTP/2](docs/migration.md) · [开发指南](AGENTS.md)
