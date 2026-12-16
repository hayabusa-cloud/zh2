# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

`zh2` implementa HTTP/2 para clientes y servidores Go que usan [urex](https://code.hybscloud.com/urex). Cada solicitud y su respuesta comparten un flujo propio. HTTP/2 multiplexa estos flujos en una sola conexión TCP, de modo que las solicitudes pueden completarse en un orden distinto al de envío. Por ejemplo, un servidor puede responder a una comprobación de estado en un flujo mientras envía un archivo en otro.

En Linux, urex procesa HTTP/2 en su propio bucle de eventos de `io_uring`. El paquete `zh2/urex` usa `ByteStream` para la entrada y salida de datos y `Driver` para actualizar el estado del protocolo en cada conexión.

| Paquete | Función |
|---|---|
| [`code.hybscloud.com/zh2/urex`](urex) | Actúa como servidor en las conexiones entrantes y como cliente en las salientes. |
| [`code.hybscloud.com/zh2/route`](route) | Lee el destino de la solicitud en las cabeceras iniciales y permite combinar capas de middleware de enrutamiento. |
| [`code.hybscloud.com/zh2`](docs/core.md) | Gestiona las tramas, la compresión HPACK y el control de flujo con memoria acotada por conexión. El transporte aporta los bytes e informa del avance de las escrituras. |

## Instalación

La integración nativa con urex requiere Linux 6.18 o posterior con `io_uring` habilitado. Desde el módulo Go de su proyecto, instálela con las herramientas estándar de Go 1.27 o posterior.

```sh
go get code.hybscloud.com/zh2/urex
```

El ejemplo del servidor usa `zh2/route` y requiere [zh2](go.mod) v0.1.0 o posterior.

Por defecto, urex registra 64 MiB de búferes por anillo. Al ejecutar el servidor y el cliente a la vez con la misma cuenta, esos búferes requieren 128 MiB de memoria bloqueada. Deje margen para los anillos que aún se estén cerrando o use la [configuración de prueba con menos memoria](docs/native.md#registered-buffers).

Los ejemplos usan HTTP/2 sin cifrar sobre TCP. Ambos extremos conocen de antemano el protocolo. HTTPS requiere un transporte TLS independiente que negocie `h2` mediante ALPN. No se admiten HTTP/1.1 Upgrade ni el envío por iniciativa del servidor (server push).

## Servidor

El servidor ofrece dos rutas para comprobar el estado del servicio. Ambas admiten GET y HEAD. `/ping` devuelve `204 No Content`. `/healthz` devuelve `200 OK` con el cuerpo `ok\n` para GET y las mismas cabeceras sin cuerpo para HEAD.

Use el siguiente código como cuerpo de `func serve(ctx context.Context, addr string) error`. Importe `context`, `strings`, `code.hybscloud.com/urex`, `code.hybscloud.com/zh2` y `code.hybscloud.com/zh2/route`. Asigne el alias `h2urex` a `code.hybscloud.com/zh2/urex`.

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

`Residents: 32` reserva espacio para 32 conexiones, cada una con sus propios flujos. Llame a `serve(ctx, "127.0.0.1:8080")` y envíe estas solicitudes desde otra terminal. Las respuestas esperadas son `HTTP/2 200` y `HTTP/2 204`, respectivamente.

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

### Enrutamiento y contrapresión

El manejador compara la ruta sin decodificarla. Al dividir `RawPath()` en el primer `?`, `/healthz?live` coincide con `/healthz` y los separadores codificados, como `%2F`, se mantienen intactos.

`handle.Wrap(nil)` invoca al manejador una sola vez, al recibir las cabeceras iniciales de la solicitud. Los campos de cierre (trailers) no vuelven a activarlo. Use `route.Apply` para el [middleware de solicitudes](docs/native.md#routing-a-server-request), por ejemplo para comprobar la autoridad de destino, y `urex.Apply` para los eventos del transporte.

El último envío marca el fin del flujo. Para `HEAD /healthz`, pase `true` a `SendHeaders`. Para `GET /healthz`, páselo a `SendData` junto con el cuerpo de la respuesta.

Cada llamada que tiene éxito pone en cola una copia de los datos y devuelve un comprobante de la escritura local. El servidor devuelve cada comprobante en `OnComplete` para liberar el espacio que ocupa el comando.

En este ejemplo, el servidor restablece el flujo si falla un envío. Si prefiere esperar a que haya espacio, conserve `StreamRef` y los datos del comando que no pudo entrar en la cola. Por ejemplo, si `SendHeaders` tiene éxito pero `SendData` devuelve `iox.ErrWouldBlock`, reintente solo `SendData` cuando se libere un espacio.

## Cliente

El cliente comprueba el estado del mismo servidor con una sola solicitud `HEAD /healthz`. Asigne `127.0.0.1:8080` a `addr` e importe `strconv` para convertir el código de estado en un entero. Para HTTP y HTTPS, incluya en `:path` la ruta codificada y, si la hay, la cadena de consulta.

`OnReady` envía la solicitud tras recibir la primera trama SETTINGS del servidor. Si se rechaza la conexión TCP, `events.OnError` puede recibir el error antes de que se inicie HTTP/2.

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

1. Cree la integración con `h2urex.New(h2urex.Options{Residents: 1, Core: client})`. Llame a `Configure` como en el servidor y pase `binding.Middleware()(&events)` y las opciones resultantes a `urex.NewRuntime`.
2. Llame a `runtime.Start(ctx)` y después a `runtime.Connect("tcp4", addr)`. Compruebe ambos errores. En la misma gorutina, llame a `runtime.Poll()` hasta que termine la comprobación o venza el plazo. Si recibe `iox.ErrWouldBlock`, espere antes de volver a sondear. Comunique cualquier error que interrumpa el sondeo.
3. Después de cada sondeo, compruebe primero `complete`. Si es verdadero, lea `status` aunque la conexión ya se haya cerrado. En caso contrario, deténgase si se cumple `requestErr != nil`, `transportErr != nil` o `stopped`. Cierre la instancia de urex en la misma gorutina.

El resultado esperado es `status == 200`. El cliente omite las respuestas informativas como `103 Early Hints` y guarda el código de estado definitivo. La respuesta solo se completa al recibir `END_STREAM`, que puede llegar con las cabeceras definitivas, una trama DATA vacía o los campos de cierre.

### Conexiones compartidas

El ejemplo sigue una sola solicitud. Si hay varias en curso, mantenga el estado de cada flujo por separado. La escritura local puede terminar antes de que llegue la respuesta, por lo que `Request` devuelve dos referencias cuando tiene éxito.

| Referencia | Uso |
|---|---|
| `zh2.StreamRef` | Conserve la referencia completa para asociar las cabeceras de respuesta, las tramas DATA y los reinicios de flujo a la solicitud. |
| `zh2.Ticket` | Consulte la escritura local con `Observe` dentro de `OnComplete` y llame a `Return` exactamente una vez. Así se libera espacio para otro comando aunque la respuesta siga pendiente. |

urex puede reutilizar un `*zh2.Conn` para otra conexión. Para enviar más tarde una solicitud por la conexión original, guarde en `OnReady` el extremo que devuelve `binding.Endpoint(c)` y páselo a `binding.Request`.

El [ejemplo con dos solicitudes](docs/native.md#waiting-for-a-response) usa `sess` y `kont` para suspender cada llamada por separado. `cove` comprueba si puede reanudarse, `tempo` registra el resultado de cada flujo y `takt` hace avanzar la llamada en espera.

## Ciclo de vida de la conexión

Ejecute todas las operaciones de conexión en la gorutina que controla urex. Los manejadores de la aplicación pueden enviar comandos y restablecer flujos. Espere a que termine el manejador antes de reanudar el sondeo.

El controlador HTTP/2 sigue activo aunque se filtren los eventos del transporte. Use `zh2.Options.Check` para decidir qué operaciones del protocolo se permiten. La comprobación debe estar libre de efectos secundarios. Ni `Check` ni `Wake` pueden volver a llamar al núcleo.

- **Búferes.** Las cabeceras, el destino de la solicitud y los datos de las tramas DATA solo son válidos durante la ejecución del manejador. Copie los nombres y valores de cabecera que necesite conservar. Si `DataChunk.Retain` tiene éxito dentro de `OnData`, copia la carga útil en memoria independiente. El préstamo sigue consumiendo crédito de control de flujo hasta que se llama a `DataLoan.Return`. Devuelva cada préstamo exactamente una vez, incluso tras un reinicio del flujo o el cierre de la conexión.
- **[Túneles CONNECT](docs/core.md#input-and-guards).** CONNECT ordinario requiere host y puerto. Para Extended CONNECT, active `EnableConnect` en el servidor y espere a que el cliente reciba el ajuste. Omita `Content-Length` en ambos casos. `StreamRef.Tunnel()` devuelve verdadero en el servidor cuando este acepta las cabeceras 2xx para su envío y en el cliente cuando las valida.
- **[Cierre ordenado](docs/native.md#shutdown).** Llame a `Conn.Drain(deadline)` en cada conexión para dejar de admitir solicitudes y enviar GOAWAY. Siga sondeando hasta que se cierren las conexiones y llame a `Runtime.Shutdown`. Si recibe `urex.ErrDrainTimeout`, devuelva los comprobantes y préstamos pendientes y reintente el cierre de la misma instancia.

## Núcleo portable

La integración con urex ejecuta el núcleo automáticamente. Si implementa su propio transporte, instale el núcleo con `go get code.hybscloud.com/zh2`. Inicialice cada conexión con `NewConn` y `Start` y siga el [contrato del núcleo](docs/core.md#binding-algorithm).

| Operación | Responsabilidad de la aplicación |
|---|---|
| `Input(p, quantum)` | Considere consumido `p[:n]` incluso si se devuelve un error. Deténgase si `Conn.Closed()` es verdadero. Con `iox.ErrMore`, conserve `p[n:]` para la siguiente iteración. Con `iox.ErrWouldBlock`, espere más bytes. Incluso con `nil`, un bloque de cabeceras puede seguir esperando CONTINUATION. Señale el fin de la entrada con `InputEnd`. |
| `NextOutput` | Vuelva a comprobar `Output.Ready` justo antes del envío. Si una nueva trama SETTINGS bloquea una trama DATA ya preparada, `Discard` libera la salida y deja el comando en la cola. |
| `Accept`, `AcceptAfterInput` | Cuando el transporte acepte la salida, llame a `Accept` si la cola de entrada está vacía. Si quedan bytes del otro extremo por leer, pase su número a `AcceptAfterInput(pending)`. |
| `Advance(n, err)` | Cuando el transporte libere el búfer, informe del número exacto de bytes escritos en la conexión y del error. `Result.Written` cuenta solo los bytes de carga útil DATA cuya escritura se confirmó localmente. |
| `Reuse` | Reutilice la conexión solo cuando `Conn.Retired()` devuelva verdadero. |

## Verificación

Ejecute las pruebas portables desde la raíz del módulo.

```sh
go test -count=1 . ./route ./internal/slots
```

En Linux con `io_uring` y la interfaz de bucle local disponibles, ejecute todas las pruebas con el detector de condiciones de carrera.

```sh
go test -race -count=1 ./...
```

La integración copia la salida en búferes de urex. Mida por separado el coste de establecer la conexión y el de los intercambios en una conexión abierta. [Guía de pruebas](agents/verification.md) · [Pruebas de rendimiento y asignaciones](docs/performance.md)

[Ejemplos de cliente y servidor](urex/example_test.go) · [Adaptar un manejador de urex a HTTP/2](docs/migration.md) · [Guía de contribución](AGENTS.md)
