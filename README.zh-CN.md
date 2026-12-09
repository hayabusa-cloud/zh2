# zh2

适用于由 urex 运行时管理的客户端和服务端的 HTTP/2 库，协议核心使用 Go 1.27+，容量有界。

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

根包负责帧、HPACK、流、流量控制与 CONNECT，不执行 I/O，也不导入运行时。`code.hybscloud.com/zh2/urex` 通过一个 ByteStream 和 Driver 将核心接入 urex。TCP、TLS/ALPN、WebSocket 帧和应用路由由各自的层负责。

## 环境与安装

单独构建原生绑定时，Go 会使用 [go.mod](go.mod) 指定的 `urex` 已发布版本。如需同时开发这两个模块，可以使用 Go 工作区。

核心和原生绑定均可使用 Go 1.27 或更高版本的标准工具链构建。原生绑定在 Linux 6.18 或更高版本上运行，直接支持明文 HTTP/2 prior knowledge。TLS/ALPN 需要单独的合格字节流绑定；不支持 HTTP/1 Upgrade 或服务端推送。

## urex 中间件

这个服务端为每个请求返回 HTTP 状态码 204。示例按包名导入 `code.hybscloud.com/urex` 和 `code.hybscloud.com/zh2`，并为 `code.hybscloud.com/zh2/urex` 指定别名 `h2urex`。

```go
response := []zh2.Header{{Name: ":status", Value: "204"}}
binding, err := h2urex.New(h2urex.Options{
	Residents: 32,
	Core: zh2.Options{
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, _ bool) {
			for _, field := range fields {
				if field.Name == ":method" {
					if _, err := s.SendHeaders(response, true); err != nil {
						_ = s.Reset(zh2.ErrCodeInternalError)
					}
					return
				}
			}
		},
		OnComplete: func(ticket zh2.Ticket) { _ = ticket.Return() },
	},
})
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

调用 `Start` 后，用 `Listen` 接受连接或用 `Connect` 发起连接，并在同一运行时所有者上调用 `Poll`。

按顺序调用 `h2urex.New`、`binding.Configure` 和 `binding.Middleware`，然后创建 Runtime。入站连接使用服务端角色，出站连接使用客户端角色；客户端可在 `OnReady` 中直接调用 `Conn.Request`，也可保存 `binding.Endpoint(core)` 返回的端点，稍后在同一运行时所有者上调用 `binding.Request`。普通 Handler 通知被过滤时，强制生命周期管理仍然生效。

[客户端和服务端示例](urex/example_test.go) · [绑定指南](docs/native.md) · [核心契约](docs/core.md)

服务端接纳 CONNECT 的 2xx 响应后才能进入隧道；客户端必须收到经过验证的 2xx 响应。扩展 CONNECT 依赖对端启用设置，不额外等待 SETTINGS ACK。高级协议保留自己的握手验证。

正常关闭时，先调用 `Conn.Drain(deadline)`，再调用 `Runtime.Shutdown`。`Drain` 采用首次传入的非零截止时间。如果仍有未归还的票据或借出的 DATA，且 `Shutdown` 返回 `urex.ErrDrainTimeout`，请将它们归还，然后在同一运行时上重试 `Shutdown`。

[双请求示例](docs/native.md#waiting-for-a-response)展示了流关闭后，两个调用方如何分别取得各自的响应。

## 使用模型

- `NewConn(ServerRole/ClientRole, Options)` 预分配存储，`Start` 明确激活连接。
- 客户端用 `Request` 发起请求，服务端用 `StreamRef.SendHeaders/SendData` 响应。
- 接纳成功会复制整个输入并返回 Ticket；失败不接纳任何数据。成功后观察 Ticket，不要重试原命令。完成后调用 Return。
- `Input(p, quantum)` 返回从 `p` 开头已消费的字节数 `n`。遇到 `ErrMore` 时，在下一个处理轮次传入 `p[n:]`；遇到 `ErrWouldBlock` 时，等待新的输入字节。完整的 HEADERS 帧恰好用完输入时，即使字段块仍在等待 CONTINUATION，调用也可以返回 `nil`。
- 字段和 DATA 是回调期间的借用。DataChunk.Retain 将数据复制到独立存储，DataLoan.Return 精确归还一次，即使连接已关闭。
- Output.Ready、Accept 和 Advance 将主机接纳、准确写入进度与存储释放分开。Written 不代表远端应用收到数据。

所有调用由同一所有者串行执行。Options.Check 在命令接纳、协议交付及输出恢复处执行有类型的检查。

## 验证与性能

运行 `go test -count=1 .` 测试可移植核心。原生测试在 Linux 6.18 或更高版本上使用 io_uring 和回环接口。[测试命令](agents/verification.md)

原生绑定将 HTTP/2 输出复制到 urex 拥有的缓冲区。请分别测量连接初始化和在已初始化连接上收发请求的开销。[基准测试与内存分配检查](docs/performance.md)

[让 urex 处理程序支持 HTTP/2](docs/migration.md) · [开发指南](AGENTS.md)
