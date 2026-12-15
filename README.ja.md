# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

`zh2` を使うと、urex サービスはあるリクエストの処理中でも、同じ TCP 接続でヘルスチェックに応答できます。各リクエストには `StreamRef` が渡され、ハンドラーはそのストリームに応答を書き込みます。urex クライアントも同じバインディングを使ってストリームを開き、応答を受け取れます。

Linux では、`code.hybscloud.com/zh2/urex` が io_uring を使う urex ランタイムの `ByteStream` と `Driver` を、Go で書かれたポータブルなコアに接続します。コアは接続ごとに確保した領域で HTTP/2 フレーム、HPACK、フロー制御を扱います。

## インストール

標準の Go 1.27 以降でモジュールをインストールします。以下の実行例は Linux 6.18 以降で TCP 上の平文 HTTP/2 を使います。既定では urex のリングごとに 64 MiB のバッファを登録します。同じユーザーで両方の例を実行する場合は、ロック可能なメモリを 128 MiB 確保し、終了処理中のリングの分も見込んでください。[テスト用にメモリを減らす設定](docs/native.md#registered-buffers)

```sh
go get code.hybscloud.com/zh2
```

単独でビルドすると、モジュールのマニフェストで指定された `urex` の公開リリースが使われます。両モジュールを同時に開発する場合は Go ワークスペースを利用できます。[モジュールの依存関係](go.mod)

## urex ミドルウェア

このサービスにはヘルスチェック用のパスが 2 つあります。`/ping` には 1 つのヘッダーブロックで `204 No Content` を返します。`SendHeaders` の最後の引数に `true` を渡すと、そのヘッダーで応答が完結します。

```go
pingHeaders := []zh2.Header{{Name: ":status", Value: "204"}}
ping := func(s zh2.StreamRef) error {
	_, err := s.SendHeaders(pingHeaders, true)
	return err
}
```

### 200 OK を返す

`/healthz` は GET と HEAD に同じステータス `200` とコンテンツタイプを返します。GET では本文に `ok` と改行を送り、HEAD ではヘッダーを送った時点で応答を終えます。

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

### サーバーの設定

同じセットアップ関数で `ping` と `health` を定義します。`strings` と [`code.hybscloud.com/zh2/route`](route) をインポートし、`OnHeaders` でハンドラーを選びます。トレーラーを受信したときも `OnHeaders` が呼ばれますが、`route.Opening` はトレーラーを読み飛ばします。この例では `/healthz` と `/healthz?live` を同じハンドラーで処理します。リクエストの各フィールドを参照できるのはコールバックの実行中だけです。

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

受理された書き込みにはそれぞれチケットが発行されます。ローカルの書き込みが終わると `OnComplete` がチケットを返却し、その枠を再利用できます。`GET /healthz` の応答にはヘッダーと本文で 1 枚ずつ使います。書き込みをキューに追加できなければ、このサービスは該当するストリームをリセットします。

パスを選ぶ前にサイトを確認するには、`route.Apply` で[リクエストハンドラーをラップ](docs/native.md#routing-a-server-request)します。ミドルウェアは最初のヘッダーを受け取ったときに一度だけ実行されます。DATA とトレーラーは引き続きそのストリームのコールバックに届きます。

ハンドラーを組み込むには、`code.hybscloud.com/zh2` と `code.hybscloud.com/urex` をそれぞれのパッケージ名で、`code.hybscloud.com/zh2/urex` を `h2urex` という別名でインポートします。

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

`runtime.Start(ctx)` に成功したら `runtime.Listen("tcp4", addr)` で待ち受け、同じ goroutine から繰り返し `runtime.Poll()` を呼びます。`addr` を `127.0.0.1:8080` に設定して、別の端末からサービスにアクセスしてみてください。

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:8080/healthz
```

`HTTP/2 200` と、本文に `ok` の 1 行が表示されます。`-i` を `-I` に替えると HEAD を送り、パスを `/ping` に替えると本文のない 204 が返ります。[クライアントとサーバーの例](urex/example_test.go)

### urex クライアントからサーバーを確認する

urex クライアントからも `HEAD /healthz` で同じサーバーを確認できます。`addr` にサーバーのアドレス（例 `127.0.0.1:8080`）を設定し、`context` と `strconv` をインポートします。接続は 1 本だけ使います。サーバーから最初の SETTINGS フレームが届くと、`OnReady` がリクエストを送信します。`OnHeaders` は `103 Early Hints` を読み飛ばし、最終ステータスを保存します。応答はその時点で終わることも、後から届く空の DATA フレームなどで終わることもあります。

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

`h2urex.New(h2urex.Options{Residents: 1, Core: client})` でクライアントのバインディングを作り、サーバーの例と同じ手順でランタイムのオプションを設定します。`Connect` が戻った後、`OnReady` が呼ばれる前に TCP 接続が拒否されることもあります。このチェックには専用のランタイムを使うので、urex のエラーハンドラーでその原因を記録できます。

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

`handler` と設定済みのオプションを `urex.NewRuntime` に渡します。`Start` が成功したら、`runtime.Connect("tcp4", addr)` の戻り値でエラーを確認し、同じ goroutine で `Poll` を呼びます。チェックには期限を設け、`Poll` が `iox.ErrWouldBlock` を返したらバックオフし、処理を続行できないエラーは呼び出し元に返します。

まず `complete` を確認します。`true` なら、その後にストリームがリセットされたり接続が閉じたりしても `status` を読み取ります。期待する値は `/healthz` なら `200`、`/ping` なら `204` です。応答の完了前にトランスポートエラー（`transportErr`）、再試行できないリクエストエラー（`requestErr`）、ストリームのリセットや接続終了（`stopped`）が発生した場合は、応答を未完了としてチェックを終了します。

接続が有効な間に `iox.ErrWouldBlock` で拒否されたリクエストを再試行するには、`OnReady` で `binding.Endpoint(c)` から取得したエンドポイントを保存し、空きができたらそのエンドポイントで `binding.Request` を呼びます。1 本の接続で複数のリクエストを扱う場合は、`StreamRef` ごとに結果を保存します。[1 本の接続で 2 件のリクエストを扱う例](docs/native.md#waiting-for-a-response)

## コア API

バインディングは、接続を担当する goroutine からコアを順に呼び出します。`Request`、`SendHeaders`、`SendData` は、コマンドを受理すると入力をコピーしてチケットを返します。`iox.ErrWouldBlock` の場合は空きができてから再試行できます。受理されたコマンドはチケットで完了まで追跡します。`Written` はローカルで書き込みを確認できた DATA のバイト数です。対向側の応答は受信コールバックに届きます。

| 操作 | API |
|---|---|
| クライアントまたはサーバーの接続用領域を確保して起動する | `NewConn`, `Start` |
| 入力バイトを渡し、入力の終了を通知する | `Input`, `InputEnd` |
| リクエストを開始する、応答する、ストリームをリセットする | `Conn.Request`, `StreamRef.SendHeaders`, `SendData`, `Reset` |
| ローカルの書き込み結果を読み、使用枠を解放する | `Ticket.Observe`, `Ticket.Return` |
| 出力をトランスポートに渡し、進捗を報告する | `NextOutput`, `Output.Ready`, `Accept`, `AcceptAfterInput`, `Advance`, `Discard` |
| コールバック後も DATA を保持し、使用後に返却する | `DataChunk.Retain`, `DataLoan.Return` |
| 接続をドレイン、中止、再利用する | `Drain`, `Tick`, `Abort`, `Retired`, `Reuse` |
| ストリームの受理時、データの配信時、出力の再開時に検査する | `Options.Check` |

ルートパッケージには、フレーム、ペイロード、SETTINGS、HPACK を扱う関数もあります。ネイティブバインディングでは `Configure` がバイトストリームのプロバイダーとトランスポートポリシーを選択します。アプリケーションのハンドラーが通常の通知をフィルターしても、接続の I/O は継続します。[ネイティブバインディングのガイド](docs/native.md)

## 入出力とデータの保持

`Input(p, quantum)` は消費したバイト数を返します。コールバックで接続を中止する可能性がある場合は、先に `Conn.Closed()` を確認し、接続が閉じていれば入力処理を終了します。`iox.ErrMore` なら次の処理で `p[n:]` を渡し、`iox.ErrWouldBlock` なら次の入力を待ちます。渡したバイト列が HEADERS フレームの末尾でちょうど尽きた場合、ヘッダーブロックが CONTINUATION 待ちでも `Input` は `nil` を返すことがあります。

ヘッダーフィールドと DATA は、それぞれのコールバックの実行中だけ借用できます。後で必要なヘッダーはコピーしてください。`DataChunk.Retain` は DATA を別の領域にコピーするため、トランスポートの入力バッファは制御フレームの受信に使えます。借用した DATA は、ストリームのリセット後や接続の終了後も必ず一度だけ返却します。

出力を直接扱う場合は、送信の直前に `Output.Ready` を確認します。トランスポートが受理したら `Accept` を呼びます。受信済みのデータが入力キューに残っている場合は、代わりに未読バイト数を `AcceptAfterInput(pending)` に渡します。トランスポートが送信バイト列を解放したら `Advance(n, err)` を呼びます。新しい SETTINGS により未送信の DATA フレームを送れなくなった場合は、`Discard` で出力を制御フレームに譲れます。DATA コマンドはキューに残ります。[コアの実行契約](docs/core.md)

## CONNECT とシャットダウン

ネイティブバインディングは平文 TCP で HTTP/2 の接続プリフェイスから通信を始めます（prior knowledge）。HTTPS を使うには、ALPN で `h2` をネゴシエートする TLS バイトストリーム用のバインディングが別途必要です。HTTP/1 Upgrade とサーバープッシュは対象外です。リクエストのルーティングはアプリケーションが担当します。

通常の CONNECT と RFC 8441 の拡張 CONNECT は、どちらもトンネルを開きます。サーバーは `EnableConnect` で拡張 CONNECT への対応を通知します。クライアントはその設定を受信した時点で利用できます。サーバー側ではコアが 2xx 応答ヘッダーの送信を受理すると、クライアント側ではそれを受信して検証するとトンネルが開きます。状態は `StreamRef.Tunnel` で確認できます。WebSocket などの上位プロトコルはそれぞれのハンドシェイクを検証します。

正常に終了するには、トランスポートがまだ書き込み可能なうちに `Conn.Drain(deadline)` を呼び、受理済みのストリームが完了するまでポーリングを続けます。ドレイン中は新しいリクエストの受付を止め、最初に指定したゼロ値以外の期限を使います。未返却のチケットや DATA があり、`Runtime.Shutdown` が `urex.ErrDrainTimeout` を返した場合は、それらを返却してから同じランタイムで `Shutdown` を再試行してください。

## 検証と性能

ポータブルなコアのテストには `go test -count=1 .` を使います。io_uring とループバックが利用できる Linux 6.18 以降では、`go test -race -count=1 ./...` でネイティブバインディングもテストできます。[テストコマンド](agents/verification.md)

ベンチマークでは、HTTP/2 の一連の送受信、フレームのエンコード、ネイティブドライバーを起こして 1 回ポーリングする処理を計測します。各実行で所要時間、メモリ割り当て、ホストの情報を記録します。バインディングは出力を urex が管理するバッファにコピーします。接続の確立と確立済みの接続での処理は分けて計測してください。[ベンチマークとメモリ割り当ての確認](docs/performance.md)

[urex ハンドラーを HTTP/2 に対応させる](docs/migration.md) · [開発ガイド](AGENTS.md)
