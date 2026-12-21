# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Go で構築する HTTP/2 クライアントとサーバー。

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

## 概要

`zh2` は、移植可能なプロトコルコアと Linux 向けのネイティブバインディングを備えた Go の HTTP/2 パッケージです。

リクエストとそれに対する応答は同じストリームを使います。HTTP/2 では 1 本の TCP 接続で複数のストリームを扱えるため、サーバーはファイルを送信しながらヘルスチェックに応答できます。クライアントはファイル転送の途中でも、ヘルスチェックのストリームが終了した時点で結果を利用できます。

Linux では、[urex](https://code.hybscloud.com/urex) が既存の `io_uring` イベントループで HTTP/2 を処理します。`zh2/urex` では、`ByteStream` がデータの送受信を担い、`Driver` が接続ごとにプロトコルの処理を進めます。

| パッケージ | 役割 |
|---|---|
| [`code.hybscloud.com/zh2/urex`](urex) | 接続を受け付ける場合はサーバー、自ら接続を開始する場合はクライアントとして動作します。 |
| [`code.hybscloud.com/zh2/route`](route) | 最初のヘッダーからリクエストの宛先を読み取り、ルーティング用ミドルウェアを組み合わせます。 |
| [`code.hybscloud.com/zh2`](docs/core.md) | 接続ごとに確保したメモリの範囲内で、フレーム処理、HPACK によるヘッダー圧縮、フロー制御を行います。トランスポートが入力バイト列を渡し、書き込みの進捗を報告します。 |

## インストール

urex のネイティブバインディングには、`io_uring` が有効な Linux 6.18 以降が必要です。プロジェクトの Go モジュール内で、Go 1.27 以降の標準ツールチェーンを使ってインストールします。

```sh
go get code.hybscloud.com/zh2/urex
```

サーバーの例では `zh2/route` を使うため、[zh2 モジュール](go.mod)の v0.1.0 以降が必要です。

## ヘルスチェックの実行

このリポジトリのルートディレクトリで[サンプルサーバー](examples/health/main_linux.go)を起動します。

```sh
go run ./examples/health
```

`Listening on 127.0.0.1:8080` と表示されたら、別のターミナルで同じディレクトリを開き、[クライアント](examples/health/probe_linux.go)を実行します。

```sh
go run ./examples/health -probe
```

クライアントは `HEAD /healthz 200` と表示して終了します。HTTP/2 対応の curl があれば、GET と HEAD の応答を比較できます。

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/healthz
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

`/healthz` への 2 つのリクエストには、どちらも `HTTP/2 200` が返ります。GET では本文に `ok` が含まれ、HEAD では同じヘッダーだけが返ります。`/ping` の応答は `HTTP/2 204` です。最初のターミナルで Ctrl+C を押すとサーバーが停止します。

この例ではリングごとに 256 KiB の固定バッファを登録します。urex の既定値はリングあたり 64 MiB で、2 つのリングで合計 128 MiB です。キューや終了処理中のリングの分も考慮して、ロック可能なメモリに余裕を持たせてください。詳しくは[バッファの登録](docs/native.md#registered-buffers)を参照してください。

以下の例では、両端があらかじめ HTTP/2 の使用を前提として平文 TCP で通信します。HTTPS には、ALPN で `h2` をネゴシエートする TLS トランスポートが別途必要です。HTTP/1.1 Upgrade とサーバープッシュには対応していません。

## サーバー

サーバーにはヘルスチェック用のパスが 2 つあり、どちらも GET と HEAD に対応しています。`/ping` は `204 No Content` を返します。`/healthz` は `200 OK` を返し、GET では本文が `ok\n` になります。HEAD では GET と同じヘッダーだけを返します。

`serve` は、サーバーが接続の待ち受けを開始したときにアドレスを表示するコールバックを登録し、イベントハンドラーを `serveHTTP2` に渡します。

```go
func serve(ctx context.Context, addr string, opts urex.RuntimeOptions) error {
	var events urex.ServeMux
	events.OnListen(func(context.Context, urex.Listener) {
		fmt.Println("Listening on", addr)
	})
	return serveHTTP2(ctx, addr, opts, &events)
}
```

[`serveHTTP2` 関数](examples/health/main_linux.go)では、まず `route.Handler` を定義します。このハンドラーはリクエストの宛先を読み取り、同じストリームで応答を送信します。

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

最後の送信でストリームの終了を示すフラグを立てます。`HEAD /healthz` では `SendHeaders` に `true` を渡します。`GET /healthz` では本文を送る `SendData` にこの値を渡します。

呼び出しが成功すると入力のコピーがキューに入り、ローカルの書き込みを追跡するチケットが返ります。サーバーは `OnComplete` でチケットを返却し、コマンドスロットを解放します。

次に、`serveHTTP2` はハンドラーをランタイムに接続します。`h2urex` は `zh2/urex` をインポートするときの別名です。`Residents: 32` で 32 接続分の領域を確保します。各接続で複数のストリームを扱えます。コンテキスト、アドレス、ランタイムのオプションは `main` から受け取ります。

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

### ルーティングとバックプレッシャー

ハンドラーはパスをデコードせずに照合します。`RawPath()` を最初の `?` で分割するため、`/healthz?live` は `/healthz` に一致し、`%2F` などのエスケープされた区切り文字はそのまま残ります。

`handle.Wrap(nil)` はリクエストの最初のヘッダーを受け取ったときにだけハンドラーを呼び出します。トレーラーでは呼び出しません。宛先の確認などを行う[リクエスト用ミドルウェア](docs/native.md#routing-a-server-request)には `route.Apply` を、トランスポートのイベント処理には `urex.Apply` を使います。

この例では送信エラー時にストリームをリセットします。空きを待つ場合は `StreamRef` と、キューに入らなかったコマンドの入力を保持します。たとえば、`SendHeaders` が成功し、`SendData` が `iox.ErrWouldBlock` を返した場合は、スロットが空いてから `SendData` だけを再試行します。

## クライアント

[`probe` 関数](examples/health/probe_linux.go)は `HEAD /healthz` を 1 回送信します。`:authority` にはサーバーのアドレスを、`:path` にはエスケープ済みのパスと必要に応じてクエリ文字列を指定します。コールバックはステータスコードを名前付き戻り値 `status` に保存します。

サーバーから最初の SETTINGS フレームを受け取ると、`OnReady` がエンドポイントを保存し、イベントループに最初の送信を促します。TCP 接続が拒否されると、HTTP/2 の開始前に `events.OnError` にエラーが届くことがあります。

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

期待する結果は `status == 200` です。クライアントは `103 Early Hints` などの情報応答を読み飛ばし、最終応答のステータスコードを記録します。最終応答のヘッダー、空の DATA フレーム、またはトレーラーで `END_STREAM` を受け取った時点で応答が完了します。

クライアントは `h2urex.New(h2urex.Options{Residents: 1, Core: client})` で 1 接続分の領域を確保します。`Configure` の呼び出し後、`binding.Middleware()(&events)` と設定済みのオプションを `urex.NewRuntime` に渡します。

1 つのゴルーチンが `Start`、`Connect` の順に呼び出し、チェックが完了するか 5 秒の期限に達するまで `Poll` を繰り返します。`Poll` から戻るたびに `failure` より先に `complete` を確認します。これにより、同じ呼び出し内で応答が完了した後に接続が閉じても結果が残ります。

サーバーは同時に開けるストリーム数の上限を一時的に 0 に設定できます。`binding.Request` が `iox.ErrWouldBlock` を返すと、クライアントはリクエストを保留し、`Wake` の通知を受けたイベントループが再試行します。リクエストが受理された後は、次の通知が届いても再送しません。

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

`Poll` が `iox.ErrWouldBlock` を返したら、クライアントは [iox](https://code.hybscloud.com/iox) の `Backoff.Wait` を呼び出して空回りを防ぎます。処理が進んだら `Reset` を呼び出します。`Shutdown` も同じゴルーチンで実行します。

### 接続の共有

ローカルの書き込みが完了するのは、相手から応答が届く前の場合も後の場合もあります。複数のリクエストで接続を共有するときは、`Request` が成功時に返す 2 つのハンドルをリクエストごとに保持します。

| ハンドル | 用途 |
|---|---|
| `zh2.StreamRef` | リクエストごとに参照全体を保持し、応答ヘッダー、DATA、リセットを対応するリクエストに関連付けます。 |
| `zh2.Ticket` | `OnComplete` 内で `Observe` を使ってローカルの書き込み結果を確認し、`Return` を必ず 1 回だけ呼び出します。応答を待っている間でもコマンドスロットを解放できます。 |

ランタイムは `*zh2.Conn` を別の接続に再利用することがあります。後で元の接続にリクエストを送るには、`OnReady` で `binding.Endpoint(c)` が返すエンドポイントを保存し、`binding.Request` に渡します。

[2 つのリクエストを送る例](docs/native.md#waiting-for-a-response)では、サーバーが同時に開けるストリームを 1 本に制限しています。`HEAD /left` のチケットを返却すると、クライアントに 1 つしかないコマンドスロットが空きます。それでも `200` を受信しただけでは、`HEAD /right` を送る `Request` は `iox.ErrWouldBlock` を返します。空の DATA フレームで最初のストリームが終了すると、再試行が成功します。

各呼び出し元は [sess](https://code.hybscloud.com/sess) で送信と受信を記述します。[kont](https://code.hybscloud.com/kont) は待機中の送信を保持し、[cove](https://code.hybscloud.com/cove) は試行のたびに実行の許可を確認します。[tempo](https://code.hybscloud.com/tempo) がストリームごとに結果を記録し、[takt](https://code.hybscloud.com/takt) が対応する呼び出し元の処理を再開します。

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
go test -count=1 -timeout=120s . ./route ./internal/slots
```

`io_uring` とループバックが使える Linux では、データ競合の検出を有効にしてすべてのテストを実行します。

```sh
go test -race -count=1 -timeout=120s ./...
```

バインディングは出力を urex が所有するバッファにコピーします。接続の初期化コストと確立済み接続でのやり取りのコストは分けて測定してください。[テストガイド](agents/verification.md) · [ベンチマークとメモリ割り当て](docs/performance.md)

[クライアントとサーバーの例](urex/example_test.go) · [urex ハンドラーを HTTP/2 に対応させる](docs/migration.md) · [利用ガイド](AGENTS.md)

## ライセンス

[MIT](LICENSE) · ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
