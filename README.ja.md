# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

`zh2` は [urex](https://code.hybscloud.com/urex) 上で動作する Go のクライアントとサーバー向けに HTTP/2 を実装しています。リクエストごとに専用のストリームを使い、応答も同じストリームで返します。HTTP/2 は複数のストリームを 1 本の TCP 接続上で多重化するため、後から送信したリクエストが先に完了することがあります。たとえば、サーバーはあるストリームでファイルを送信しながら、別のストリームでヘルスチェックに応答できます。

Linux では、urex が既存の `io_uring` イベントループで HTTP/2 を処理します。`zh2/urex` では、`ByteStream` がデータの送受信を担い、`Driver` が接続ごとにプロトコルの処理を進めます。

| パッケージ | 役割 |
|---|---|
| [`code.hybscloud.com/zh2/urex`](urex) | 接続を受け付ける場合はサーバー、自ら接続を開始する場合はクライアントとして動作します。 |
| [`code.hybscloud.com/zh2/route`](route) | 最初のヘッダーからリクエストの宛先を読み取り、ルーティング用ミドルウェアを組み合わせます。 |
| [`code.hybscloud.com/zh2`](docs/core.md) | 接続ごとに確保したメモリの範囲内で、フレーム処理、HPACK、フロー制御を行います。トランスポートが入力バイト列を渡し、書き込みの進捗を報告します。 |

## インストール

urex のネイティブバインディングには、`io_uring` が有効な Linux 6.18 以降が必要です。プロジェクトの Go モジュール内で、Go 1.27 以降の標準ツールチェーンを使ってインストールします。

```sh
go get code.hybscloud.com/zh2/urex
```

サーバーの例では `zh2/route` を使うため、[zh2 モジュール](go.mod)の v0.1.0 以降が必要です。

既定では、urex はリングごとに 64 MiB のバッファを登録します。同一ユーザーでサーバーとクライアントを同時に動かすと、バッファ用に合計 128 MiB のメモリをロックします。終了処理中のリングの分も見込んで上限に余裕を持たせるか、[テスト用にバッファを小さくする設定](docs/native.md#registered-buffers)を使ってください。

以下の例では、両端があらかじめ HTTP/2 の使用を前提として平文 TCP で通信します。HTTPS には、ALPN で `h2` をネゴシエートする TLS トランスポートが別途必要です。HTTP/1.1 Upgrade とサーバープッシュには対応していません。

## サーバー

サーバーにはヘルスチェック用のパスが 2 つあり、どちらも GET と HEAD に対応しています。`/ping` は `204 No Content` を返します。`/healthz` は `200 OK` を返し、GET では本文が `ok\n` になります。HEAD では GET と同じヘッダーだけを返します。

以下は `func serve(ctx context.Context, addr string) error` の関数本体です。`context`、`strings`、`code.hybscloud.com/urex`、`code.hybscloud.com/zh2`、`code.hybscloud.com/zh2/route` をインポートし、`code.hybscloud.com/zh2/urex` には `h2urex` という別名を付けます。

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

`Residents: 32` は 32 接続分の領域を確保します。各接続では複数のストリームを扱えます。`serve(ctx, "127.0.0.1:8080")` を呼び出し、別の端末から次のリクエストを送信します。順に `HTTP/2 200` と `HTTP/2 204` が返ります。

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

### ルーティングとバックプレッシャー

ハンドラーはパスをデコードせずに照合します。`RawPath()` を最初の `?` で分割するため、`/healthz?live` は `/healthz` に一致し、`%2F` などのエスケープされた区切り文字はそのまま残ります。

`handle.Wrap(nil)` はリクエストの最初のヘッダーを受け取ったときにだけハンドラーを呼び出します。トレーラーでは呼び出しません。宛先の確認などを行う[リクエスト用ミドルウェア](docs/native.md#routing-a-server-request)には `route.Apply` を、トランスポートのイベント処理には `urex.Apply` を使います。

最後の送信でストリームの終了を示すフラグを立てます。`HEAD /healthz` では `SendHeaders` に `true` を渡します。`GET /healthz` では本文を送る `SendData` にこの値を渡します。

呼び出しが成功すると入力のコピーがキューに入り、ローカルの書き込みを追跡するチケットが返ります。サーバーは `OnComplete` でチケットを返却し、コマンドスロットを解放します。

この例では送信エラー時にストリームをリセットします。空きを待つ場合は `StreamRef` と、キューに入らなかったコマンドの入力を保持します。たとえば、`SendHeaders` が成功し、`SendData` が `iox.ErrWouldBlock` を返した場合は、スロットが空いてから `SendData` だけを再試行します。

## クライアント

クライアントは `HEAD /healthz` を 1 回送って、先ほどのサーバーの状態を確認します。`addr` に `127.0.0.1:8080` を設定し、ステータスコードを整数に変換するために `strconv` をインポートします。HTTP と HTTPS では、エスケープしたパスと必要に応じてクエリを `:path` に指定します。

サーバーから最初の SETTINGS フレームを受け取ると、`OnReady` がリクエストを送信します。TCP 接続が拒否されると、HTTP/2 の開始前に `events.OnError` にエラーが届くことがあります。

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

1. `h2urex.New(h2urex.Options{Residents: 1, Core: client})` でバインディングを作成します。サーバーと同様に `Configure` を呼び出し、`binding.Middleware()(&events)` と設定済みのオプションを `urex.NewRuntime` に渡します。
2. `runtime.Start(ctx)` と `runtime.Connect("tcp4", addr)` を順に呼び出し、それぞれのエラーを確認します。同じゴルーチンで、確認が終わるか期限が切れるまで `runtime.Poll()` を繰り返します。`iox.ErrWouldBlock` ではバックオフし、ポーリングがエラーで終了した場合はその原因を報告します。
3. ポーリングのたびに、まず `complete` を確認します。真なら、すでに接続が閉じていても `status` を読み取ります。偽なら、`requestErr != nil`、`transportErr != nil`、`stopped` のいずれかが成り立った時点で確認を打ち切ります。同じゴルーチンでランタイムを終了します。

期待する結果は `status == 200` です。クライアントは `103 Early Hints` などの情報応答を読み飛ばし、最終応答のステータスコードを記録します。最終応答のヘッダー、空の DATA フレーム、またはトレーラーで `END_STREAM` を受け取った時点で応答が完了します。

### 接続の共有

この例で扱うリクエストは 1 件だけです。複数のリクエストを並行して処理するときは、ストリームごとに状態を管理します。相手から応答が届く前にローカルの書き込みが完了することがあるため、`Request` は成功時に 2 つのハンドルを返します。

| ハンドル | 用途 |
|---|---|
| `zh2.StreamRef` | リクエストごとに参照全体を保持し、応答ヘッダー、DATA、リセットを対応するリクエストに関連付けます。 |
| `zh2.Ticket` | `OnComplete` 内で `Observe` を使ってローカルの書き込み結果を確認し、`Return` を必ず 1 回だけ呼び出します。応答を待っている間でもコマンドスロットを解放できます。 |

ランタイムは `*zh2.Conn` を別の接続に再利用することがあります。後で元の接続にリクエストを送るには、`OnReady` で `binding.Endpoint(c)` が返すエンドポイントを保存し、`binding.Request` に渡します。

[2 件のリクエストを扱う例](docs/native.md#waiting-for-a-response)では、`sess` と `kont` を使い、呼び出し元ごとに独立して処理を中断します。`cove` が再開の可否を確認し、`tempo` が各ストリームの結果を記録し、`takt` が待機中の処理を進めます。

## 接続のライフサイクル

接続の操作はすべてランタイムを駆動するゴルーチンで行います。アプリケーションのコールバック内では、コマンドの発行やストリームのリセットが可能です。コールバックから戻ってからポーリングを再開します。

トランスポートのイベントをフィルタリングしても HTTP/2 ドライバーは動作を続けます。プロトコル上の操作を許可するかどうかは `zh2.Options.Check` で判断します。判定には副作用を伴う処理を含めず、`Check` と `Wake` からコアを呼び出さないでください。

- **バッファ**　ヘッダーフィールド、ルーティング対象、DATA はコールバック中だけ有効です。後で使うヘッダー名と値はコピーしてください。`OnData` 内で `DataChunk.Retain` の呼び出しに成功すると、ペイロードが別の領域にコピーされます。`DataLoan.Return` を呼ぶまでは、その分の受信ウィンドウを消費したままです。ストリームのリセットや切断の後でも、借りたバッファはそれぞれ必ず 1 回だけ返却します。
- **[CONNECT トンネル](docs/core.md#input-and-guards)**　通常の CONNECT ではホストとポートを指定します。Extended CONNECT ではサーバーで `EnableConnect` を設定し、クライアントがその設定を受け取るまで待ちます。どちらも `Content-Length` は省略します。`StreamRef.Tunnel()` は、サーバー側では 2xx 応答のヘッダーを送信対象として受け付けた時点で、クライアント側ではそのヘッダーを検証した時点で真を返します。
- **[終了手順](docs/native.md#shutdown)**　各接続で `Conn.Drain(deadline)` を呼び出し、新規リクエストの受け付けを停止して GOAWAY を送信します。接続が閉じるまでポーリングを続けてから、`Runtime.Shutdown` を呼び出します。`urex.ErrDrainTimeout` が返ったら、残っているチケットとバッファを返却し、同じランタイムで終了処理を再試行します。

## ポータブルなコア

urex のバインディングがコアを自動的に駆動します。独自のトランスポートを使う場合は、`go get code.hybscloud.com/zh2` でコアをインストールします。`NewConn` と `Start` で各接続を初期化し、[コアの契約](docs/core.md#binding-algorithm)に従います。

| 操作 | 呼び出し側の処理 |
|---|---|
| `Input(p, quantum)` | エラー時も `p[:n]` は消費済みです。`Conn.Closed()` が真なら解析を終了します。`iox.ErrMore` では `p[n:]` を次の処理まで保持し、`iox.ErrWouldBlock` では追加入力を待ちます。`nil` が返っても、ヘッダーブロックが CONTINUATION 待ちの場合があります。入力の終端は `InputEnd` で通知します。 |
| `NextOutput` | 送信直前に `Output.Ready` を再確認します。新しい SETTINGS で準備済みの DATA フレームが送信できなくなった場合、`Discard` はコマンドをキューに残したまま出力を解放します。 |
| `Accept`, `AcceptAfterInput` | トランスポートが出力を受け付けた時点で、入力キューが空なら `Accept` を呼び出します。未処理の受信データがある場合は、そのバイト数を `AcceptAfterInput(pending)` に渡します。 |
| `Advance(n, err)` | トランスポートがバッファを解放した後に、実際に書き込んだ総バイト数とエラーを報告します。`Result.Written` は、ローカルで書き込みを確認した DATA ペイロードのバイト数だけを数えます。 |
| `Reuse` | `Conn.Retired()` が真を返してから接続を再利用します。 |

## 検証

モジュールのルートでポータブルな部分をテストします。

```sh
go test -count=1 . ./route ./internal/slots
```

`io_uring` とループバックが使える Linux では、データ競合の検出を有効にしてすべてのテストを実行します。

```sh
go test -race -count=1 ./...
```

バインディングは出力を urex が所有するバッファにコピーします。接続の初期化コストと確立済み接続でのやり取りのコストは分けて測定してください。[テストガイド](agents/verification.md) · [ベンチマークとメモリ割り当て](docs/performance.md)

[クライアントとサーバーの例](urex/example_test.go) · [urex ハンドラーを HTTP/2 に対応させる](docs/migration.md) · [開発ガイド](AGENTS.md)
