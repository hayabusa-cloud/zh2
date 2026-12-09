# zh2

urex ランタイムが管理するクライアントとサーバー向けの HTTP/2 ライブラリです。Go 1.27 以降で動作し、プロトコルコアは使用する容量をあらかじめ確保します。

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

ルートパッケージはフレーム、HPACK、ストリーム、フロー制御、CONNECT を担当し、I/O を実行せずランタイムもインポートしません。`code.hybscloud.com/zh2/urex` は一つの ByteStream と Driver でコアを urex に接続します。TCP、TLS/ALPN、WebSocket フレーム、アプリケーションのルーティングは各層が担当します。

## 環境とセットアップ

ネイティブバインディングを単独でビルドする場合は、[go.mod](go.mod) で指定された `urex` の公開リリースを使用します。両方のモジュールを同時に開発する場合は、Go ワークスペースを利用できます。

コアとネイティブバインディングは、どちらも Go 1.27 以降の標準ツールチェーンでビルドできます。ネイティブバインディングは Linux 6.18 以降で動作し、平文 HTTP/2 の prior knowledge を直接サポートします。TLS/ALPN は別途適合するバイトストリームバインディングが必要です。HTTP/1 Upgrade とサーバープッシュは対象外です。

## urex ミドルウェア

このサーバーは各リクエストに HTTP ステータス 204 を返します。`code.hybscloud.com/urex` と `code.hybscloud.com/zh2` はパッケージ名のまま、`code.hybscloud.com/zh2/urex` は別名 `h2urex` でインポートします。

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

`Start` 後、着信接続を受け付けるには `Listen`、接続を開始するには `Connect` を呼びます。同じ実行主体から `Poll` を呼んでください。

`h2urex.New`、`binding.Configure`、`binding.Middleware` の順に構成してから Runtime を作成します。受信接続はサーバー、送信接続はクライアントです。クライアントは `OnReady` 内で `Conn.Request` を呼ぶか、`binding.Endpoint(core)` で取得したエンドポイントを保存し、後で同じ実行主体から `binding.Request` を呼べます。通常の Handler 通知を抑制しても、必須のライフサイクル管理は維持されます。

[クライアントとサーバーの例](urex/example_test.go) · [バインディング](docs/native.md) · [コア契約](docs/core.md)

サーバーでは CONNECT の 2xx 応答の受理、クライアントでは検証済みの 2xx 応答の受信がトンネル開始条件です。Extended CONNECT は相手の有効化設定を待ちますが、追加の SETTINGS ACK 待ちはありません。上位プロトコルのハンドシェイク検証は上位層に残ります。

正常終了するには、`Runtime.Shutdown` より先に `Conn.Drain(deadline)` を呼びます。`Drain` に渡した最初のゼロ値以外の期限が適用されます。未返却のチケットや DATA の貸し出しがあり、`Shutdown` が `urex.ErrDrainTimeout` を返した場合は、それらを返却してから同じランタイムで `Shutdown` を再試行してください。

[2 件のリクエストを扱う例](docs/native.md#waiting-for-a-response)では、各ストリームが閉じた後に呼び出し元が対応する応答を受け取る方法を示します。

## 使用モデル

- `NewConn(ServerRole/ClientRole, Options)` で容量を確保し、Start で明示的に開始します。
- クライアントは Request、サーバーは StreamRef.SendHeaders/SendData を使います。
- コマンド受理時に入力全体をコピーし Ticket を返します。エラー時には何も受理しません。受理後は元のコマンドを再送せず、Ticket を観測して完了後に Return します。
- `Input(p, quantum)` は `p` の先頭から消費したバイト数 `n` を返します。`ErrMore` の場合は次の処理で `p[n:]` を渡し、`ErrWouldBlock` の場合は次の入力を待ちます。完全な HEADERS フレームで入力を使い切ると、フィールドブロックが CONTINUATION 待ちでも `nil` を返します。
- ヘッダーと DATA はコールバック中だけ借用できます。DataChunk.Retain は独立した領域にコピーします。接続終了後も DataLoan.Return を一度だけ行います。
- Output.Ready、Accept、Advance はホストへの受理、正確な進捗、解放を区別します。Written は相手のアプリケーションによる受信を証明しません。

同じ所有者がすべての呼び出しを直列化します。Options.Check はコマンド受理、入力配送、出力再開の実際の境界で型付きの検査を行います。

## 検証と性能

ポータブルなコアのテストには `go test -count=1 .` を使います。ネイティブテストは Linux 6.18 以降で io_uring とループバックを使って実行します。[テストコマンド](agents/verification.md)。

ネイティブバインディングは HTTP/2 の出力を urex が所有するバッファにコピーします。接続の初期化と、初期化済みの接続での送受信は個別に計測してください。[ベンチマークとメモリ割り当ての確認](docs/performance.md)。

[urex ハンドラーを HTTP/2 に対応させる](docs/migration.md) · [開発ガイド](AGENTS.md)
