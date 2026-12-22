# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Clientes y servidores HTTP/2 en Go.

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

## Descripción general

El paquete `zh2` implementa HTTP/2 en Go con un núcleo de protocolo portátil y una integración nativa para Linux.

Cada solicitud y su respuesta comparten un flujo. HTTP/2 permite que varios flujos compartan una conexión TCP. Así, un servidor puede responder a una comprobación de estado mientras envía un archivo. En cuanto termina el flujo de la comprobación, el cliente puede usar el resultado aunque la transferencia siga en curso.

En Linux, [urex](https://code.hybscloud.com/urex) procesa HTTP/2 en su propio bucle de eventos de `io_uring`. El paquete `zh2/urex` usa `ByteStream` para la entrada y salida de datos y `Driver` para actualizar el estado del protocolo en cada conexión.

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

## Ejecutar la comprobación de estado

Desde la raíz de este repositorio, inicie el [servidor de ejemplo](examples/health/main_linux.go).

```sh
go run ./examples/health
```

Cuando aparezca `Listening on 127.0.0.1:8080`, abra otro terminal en el mismo directorio y ejecute el [cliente](examples/health/probe_linux.go).

```sh
go run ./examples/health -probe
```

El cliente imprime `HEAD /healthz 200` y termina. Si su versión de curl admite HTTP/2, puede usarla para comparar las respuestas a GET y HEAD.

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/healthz
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

Ambas solicitudes a `/healthz` devuelven `HTTP/2 200`. GET incluye el texto `ok` en el cuerpo. HEAD devuelve las mismas cabeceras sin cuerpo. La ruta `/ping` devuelve `HTTP/2 204`. Pulse Ctrl+C en el primer terminal para detener el servidor.

El ejemplo registra 256 KiB de búferes fijos por anillo. Por defecto, urex registra 64 MiB por anillo, es decir, 128 MiB para dos anillos. Reserve memoria bloqueada adicional para las colas y los anillos que aún se estén cerrando. Consulte la sección sobre [búferes registrados](docs/native.md#registered-buffers).

Los ejemplos usan HTTP/2 sin cifrar sobre TCP. Ambos extremos conocen de antemano el protocolo. HTTPS requiere un transporte TLS independiente que negocie `h2` mediante ALPN. No se admiten HTTP/1.1 Upgrade ni el envío por iniciativa del servidor (server push).

## Servidor

El servidor ofrece dos rutas para comprobar el estado del servicio. Ambas admiten GET y HEAD. `/ping` devuelve `204 No Content`. `/healthz` devuelve `200 OK` con el cuerpo `ok\n` para GET y las mismas cabeceras sin cuerpo para HEAD.

La función `serve` registra una función que muestra la dirección cuando el servidor comienza a escuchar. Luego pasa el manejador de eventos a `serveHTTP2`.

```go
func serve(ctx context.Context, addr string, opts urex.RuntimeOptions) error {
	var events urex.ServeMux
	events.OnListen(func(context.Context, urex.Listener) {
		fmt.Println("Listening on", addr)
	})
	return serveHTTP2(ctx, addr, opts, &events)
}
```

La [función `serveHTTP2`](examples/health/main_linux.go) comienza por definir un `route.Handler` que lee el destino de la solicitud y envía la respuesta por el mismo flujo.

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

El último envío marca el fin del flujo. Para `HEAD /healthz`, pase `true` a `SendHeaders`. Para `GET /healthz`, páselo a `SendData` junto con el cuerpo de la respuesta.

Cada llamada que tiene éxito pone en cola una copia de los datos y devuelve un comprobante de la escritura local. El servidor devuelve cada comprobante en `OnComplete` para liberar el espacio que ocupa el comando.

A continuación, `serveHTTP2` conecta el manejador con el entorno de ejecución. El alias `h2urex` identifica el paquete `zh2/urex`. Con `Residents: 32` se reserva espacio para 32 conexiones, cada una con sus propios flujos. La función `main` proporciona el contexto, la dirección y las opciones de ejecución.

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

### Enrutamiento y contrapresión

El manejador compara la ruta sin decodificarla. Al dividir `RawPath()` en el primer `?`, `/healthz?live` coincide con `/healthz` y los separadores codificados, como `%2F`, se mantienen intactos.

`handle.Wrap(nil)` invoca al manejador una sola vez, al recibir las cabeceras iniciales de la solicitud. Los campos de cierre (trailers) no vuelven a activarlo. Use `route.Apply` para el [middleware de solicitudes](docs/native.md#routing-a-server-request), por ejemplo para comprobar la autoridad de destino, y `urex.Apply` para los eventos del transporte.

En este ejemplo, el servidor restablece el flujo si falla un envío. Si prefiere esperar a que haya espacio, conserve `StreamRef` y los datos del comando que no pudo entrar en la cola. Por ejemplo, si `SendHeaders` tiene éxito pero `SendData` devuelve `iox.ErrWouldBlock`, reintente solo `SendData` cuando se libere un espacio.

## Cliente

La [función `probe`](examples/health/probe_linux.go) envía una sola solicitud `HEAD /healthz`. El campo `:authority` contiene la dirección del servidor. En `:path` se incluye la ruta con sus secuencias de escape y, si la hay, la cadena de consulta. Las funciones de retorno guardan el código de estado en `status`, el resultado con nombre de `probe`.

Al recibir la primera trama SETTINGS del servidor, `OnReady` guarda el extremo de la conexión y programa el primer intento. Si se rechaza la conexión TCP, `events.OnError` puede recibir el error antes de que se inicie HTTP/2.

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

El resultado esperado es `status == 200`. El cliente omite las respuestas informativas como `103 Early Hints` y guarda el código de estado definitivo. La respuesta solo se completa al recibir `END_STREAM`, que puede llegar con las cabeceras definitivas, una trama DATA vacía o los campos de cierre.

El cliente reserva espacio para una conexión con `h2urex.New(h2urex.Options{Residents: 1, Core: client})`. Tras llamar a `Configure`, pasa `binding.Middleware()(&events)` y las opciones configuradas a `urex.NewRuntime`.

Una sola goroutine llama a `Start` y a `Connect`, y luego repite `Poll` hasta que termine la comprobación o venza el plazo de cinco segundos. Al volver de `Poll`, el cliente comprueba `complete` antes que `failure`. Así conserva la respuesta completa aunque la conexión se haya cerrado después en la misma llamada.

El servidor puede limitar temporalmente a cero el número de flujos simultáneos. Si `binding.Request` devuelve `iox.ErrWouldBlock`, la solicitud queda pendiente. `Wake` indica al bucle que vuelva a intentarlo. Una vez aceptada la solicitud, las siguientes notificaciones ya no la vuelven a enviar.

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

Cuando `Poll` devuelve `iox.ErrWouldBlock`, el cliente llama a `Wait` en un `Backoff` de [iox](https://code.hybscloud.com/iox) para evitar el sondeo continuo. Si hay progreso, llama a `Reset`. La misma goroutine llama a `Shutdown`.

### Conexiones compartidas

La escritura local puede terminar antes o después de que responda el servidor. Cuando varias solicitudes compartan una conexión, conserve los dos identificadores que devuelve `Request` al aceptar cada solicitud.

| Referencia | Uso |
|---|---|
| `zh2.StreamRef` | Conserve la referencia completa para asociar las cabeceras de respuesta, las tramas DATA y los reinicios de flujo a la solicitud. |
| `zh2.Ticket` | Consulte la escritura local con `Observe` dentro de `OnComplete` y llame a `Return` exactamente una vez. Así se libera espacio para otro comando aunque la respuesta siga pendiente. |

urex puede reutilizar un `*zh2.Conn` para otra conexión. Para enviar más tarde una solicitud por la conexión original, guarde en `OnReady` el extremo que devuelve `binding.Endpoint(c)` y páselo a `binding.Request`.

En el [ejemplo con dos solicitudes](docs/native.md#waiting-for-a-response), el servidor solo permite un flujo abierto a la vez. Devolver el comprobante de `HEAD /left` libera el único espacio de la cola de comandos del cliente. Incluso después de recibir `200`, la llamada a `Request` para `HEAD /right` sigue devolviendo `iox.ErrWouldBlock`. El reintento tiene éxito cuando una trama DATA vacía cierra el primer flujo.

Cada solicitante usa [sess](https://code.hybscloud.com/sess) para describir el envío y la recepción. [kont](https://code.hybscloud.com/kont) mantiene pendiente el envío bloqueado y [cove](https://code.hybscloud.com/cove) comprueba el permiso en cada intento. [tempo](https://code.hybscloud.com/tempo) registra el resultado de cada flujo para que [takt](https://code.hybscloud.com/takt) pueda reanudar al solicitante correspondiente.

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
go test -count=1 -timeout=120s . ./route ./internal/slots
```

En Linux con `io_uring` y la interfaz de bucle local disponibles, ejecute todas las pruebas con el detector de condiciones de carrera.

```sh
go test -race -count=1 -timeout=120s ./...
```

La integración copia la salida en búferes de urex. Mida por separado el coste de establecer la conexión y el de los intercambios en una conexión abierta. [Guía de pruebas](agents/verification.md) · [Pruebas de rendimiento y asignaciones](docs/performance.md)

[Ejemplos de cliente y servidor](urex/example_test.go) · [Adaptar un manejador de urex a HTTP/2](docs/migration.md) · [Guía de uso](AGENTS.md)

## Licencia

[MIT](LICENSE) · ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
