# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

Con `zh2`, un servicio urex puede responder a un sondeo de salud mientras otra solicitud sigue usando la misma conexión TCP. Cada solicitud llega con un `StreamRef` que el manejador utiliza para responder por ese flujo. Un cliente urex puede usar la misma integración para abrir flujos y recibir respuestas.

En Linux, `code.hybscloud.com/zh2/urex` conecta el `ByteStream` y el `Driver` del runtime urex, basados en io_uring, con un núcleo portable escrito en Go. El núcleo procesa las tramas HTTP/2, la compresión HPACK y el control de flujo con memoria acotada por conexión.

## Instalación

Instale el módulo con las herramientas estándar de Go 1.27 o posterior. Los ejemplos nativos utilizan HTTP/2 sin cifrar sobre TCP en Linux 6.18 o posterior. Cada anillo de urex registra por defecto 64 MiB de búferes. Para ejecutar ambos ejemplos con la misma cuenta, reserve 128 MiB de memoria bloqueable y deje un margen para los anillos que aún se estén cerrando. [Configuración de prueba con menos memoria](docs/native.md#registered-buffers)

```sh
go get code.hybscloud.com/zh2
```

Al compilar por separado, Go usa la versión publicada de `urex` que indica el manifiesto del módulo. Para desarrollar los dos módulos juntos puede usar un espacio de trabajo de Go. [Dependencias del módulo](go.mod)

## Middleware urex

El servicio ofrece dos rutas para comprobar su estado. Para `/ping`, envía `204 No Content` en un único bloque de cabeceras. Al pasar `true` a `SendHeaders`, la respuesta termina con ese bloque.

```go
pingHeaders := []zh2.Header{{Name: ":status", Value: "204"}}
ping := func(s zh2.StreamRef) error {
	_, err := s.SendHeaders(pingHeaders, true)
	return err
}
```

### Responder con 200 OK

En `/healthz`, GET y HEAD devuelven el mismo estado `200` y el mismo tipo de contenido. GET envía además una línea con `ok` y un salto de línea al final. La respuesta a HEAD termina con las cabeceras.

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

### Configurar el servidor

Defina `ping` y `health` en la misma función de configuración. Importe `strings` y [`code.hybscloud.com/zh2/route`](route) para elegir el manejador en `OnHeaders`. El servidor vuelve a llamar a `OnHeaders` cuando recibe campos finales, que `route.Opening` omite. Aquí, `/healthz` y `/healthz?live` llegan al mismo manejador. Los campos de la solicitud solo son válidos durante la llamada.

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

Cada escritura admitida obtiene un ticket. `OnComplete` lo devuelve al terminar la escritura local. Una respuesta completa a `GET /healthz` usa dos tickets, uno para las cabeceras y otro para el cuerpo. Si no puede encolar una escritura, el servicio reinicia el stream afectado.

Para comprobar el sitio antes de elegir una ruta, [envuelva el manejador de solicitudes](docs/native.md#routing-a-server-request) con `route.Apply`. El middleware se ejecuta una sola vez al recibir las cabeceras iniciales. Los datos y los campos finales siguen llegando a las funciones del stream.

Para ejecutar el manejador, importe `code.hybscloud.com/zh2` y `code.hybscloud.com/urex` con sus nombres de paquete y `code.hybscloud.com/zh2/urex` con el alias `h2urex`.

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

Una vez que `runtime.Start(ctx)` se complete, escuche con `runtime.Listen("tcp4", addr)` y llame a `runtime.Poll()` desde la misma goroutine. Con `addr` en `127.0.0.1:8080`, pruebe el servicio desde otro terminal.

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:8080/healthz
```

La respuesta muestra `HTTP/2 200` y una línea con `ok`. Cambie `-i` por `-I` para enviar HEAD, o use `/ping` para ver el 204 sin cuerpo. [Ejemplos de cliente y servidor](urex/example_test.go)

### Comprobar el servidor desde un cliente urex

Un cliente urex puede comprobar el mismo servidor con `HEAD /healthz`. Asigne a `addr` la dirección del servidor, por ejemplo `127.0.0.1:8080`, e importe `context` y `strconv`. La comprobación abre una sola conexión. Al recibir la primera trama SETTINGS del servidor, `OnReady` envía la solicitud. `OnHeaders` omite `103 Early Hints` y guarda el estado final. La respuesta puede terminar en ese momento o más tarde, incluso con una trama DATA vacía.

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

Cree la integración del cliente con `h2urex.New(h2urex.Options{Residents: 1, Core: client})` y configure las opciones del runtime como en el servidor. El servidor puede rechazar la conexión TCP después de que `Connect` retorne y antes de que se ejecute `OnReady`. Como esta comprobación tiene su propio runtime, puede guardar la causa en un manejador de errores de urex.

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

Pase `handler` y las opciones configuradas a `urex.NewRuntime`. Una vez que `Start` tenga éxito, compruebe el error de `runtime.Connect("tcp4", addr)` y llame a `Poll` desde la misma goroutine. Fije un plazo para la comprobación, use una espera adaptativa cuando `Poll` devuelva `iox.ErrWouldBlock` y comunique cualquier error definitivo de `Poll`.

Consulte primero `complete`. Si vale `true`, lea `status` aunque después se haya reiniciado el stream o cerrado la conexión. El estado esperado es `200` para `/healthz` y `204` para `/ping`. Si antes de completar la respuesta se produce un error de transporte (`transportErr`), un error definitivo de la solicitud (`requestErr`), un reinicio o un cierre (`stopped`), termine la comprobación sin dar por válida la respuesta parcial.

Para reintentar una solicitud rechazada con `iox.ErrWouldBlock` mientras la conexión sigue operativa, guarde el endpoint que devuelve `binding.Endpoint(c)` en `OnReady` y llame a `binding.Request` en ese endpoint cuando vuelva a haber capacidad. Si varias solicitudes comparten la conexión, guarde el resultado de cada `StreamRef` por separado. [Dos solicitudes en una conexión](docs/native.md#waiting-for-a-response)

## API del núcleo

La integración ejecuta las operaciones del núcleo de forma secuencial desde la goroutine que controla la conexión. Al admitir una llamada, `Request`, `SendHeaders` y `SendData` copian la entrada y devuelven un ticket. Con `iox.ErrWouldBlock` puede reintentar cuando se libere capacidad. Una vez admitido el comando, siga su ticket hasta que termine. `Written` cuenta los bytes de DATA cuya escritura se ha confirmado localmente. La respuesta del servidor llega por separado.

| Operación | API |
|---|---|
| Reservar memoria e iniciar una conexión de cliente o servidor | `NewConn`, `Start` |
| Entregar bytes e indicar el fin de la entrada | `Input`, `InputEnd` |
| Abrir una solicitud, enviar una respuesta o reiniciar un stream | `Conn.Request`, `StreamRef.SendHeaders`, `SendData`, `Reset` |
| Leer el resultado de una escritura local y liberar su posición | `Ticket.Observe`, `Ticket.Return` |
| Entregar la salida al transporte e informar del progreso | `NextOutput`, `Output.Ready`, `Accept`, `AcceptAfterInput`, `Advance`, `Discard` |
| Conservar DATA tras el callback y devolverlo después | `DataChunk.Retain`, `DataLoan.Return` |
| Drenar, abortar o reutilizar una conexión | `Drain`, `Tick`, `Abort`, `Retired`, `Reuse` |
| Comprobar la admisión, la entrega y la reanudación de la salida de un stream | `Options.Check` |

El paquete raíz también ofrece funciones para tramas, cargas útiles, SETTINGS y HPACK. En la integración nativa, `Configure` selecciona el proveedor del flujo de bytes y la política de transporte. La conexión sigue procesando E/S aunque el manejador filtre las notificaciones ordinarias. [Guía de la integración nativa](docs/native.md)

## Entrada, salida y retención de datos

`Input(p, quantum)` devuelve el número de bytes consumidos. Si un callback puede abortar la conexión, compruebe primero `Conn.Closed()`. Si está cerrada, deje de procesar la entrada. Con `iox.ErrMore`, pase `p[n:]` en el siguiente turno. Con `iox.ErrWouldBlock`, espere más bytes de entrada. Si los datos suministrados terminan justo al final de una trama HEADERS, `Input` puede devolver `nil` mientras el bloque de cabeceras aún espera una trama CONTINUATION.

Las cabeceras y los bytes de DATA se prestan durante sus respectivos callbacks. Copie las cabeceras que vaya a usar después. `DataChunk.Retain` copia DATA en memoria separada y deja libre el búfer de entrada para las tramas de control. Devuelva cada préstamo una sola vez, incluso después de un reinicio del stream o del cierre de la conexión.

Si gestiona la salida directamente, compruebe `Output.Ready` justo antes del envío. Cuando el transporte acepte los bytes, llame a `Accept`. Si hay datos del otro extremo en la cola de entrada, use `AcceptAfterInput(pending)` con la cantidad de bytes pendientes de lectura. Llame a `Advance(n, err)` cuando el transporte libere los bytes enviados. Si una nueva configuración SETTINGS bloquea una trama DATA antes del envío, `Discard` deja paso a las tramas de control y mantiene el comando DATA en la cola. [Contrato de ejecución del núcleo](docs/core.md)

## CONNECT y cierre

La integración nativa inicia HTTP/2 sin cifrar directamente con el prefacio de conexión, en modo de conocimiento previo. HTTPS requiere una integración TLS separada que negocie `h2` mediante ALPN. HTTP/1 Upgrade y el envío push del servidor quedan fuera de este perfil. La aplicación decide cómo encaminar las solicitudes.

Tanto CONNECT ordinario como Extended CONNECT de RFC 8441 permiten abrir túneles. Active `EnableConnect` en el servidor para anunciar Extended CONNECT. El cliente puede usarlo en cuanto reciba ese ajuste. En el servidor, el túnel se abre cuando el núcleo admite las cabeceras de la respuesta 2xx para su envío. En el cliente, se abre al recibirlas y validarlas. `StreamRef.Tunnel` indica ese estado. Los protocolos superiores, como WebSocket, comprueban su propio handshake.

Para cerrar la conexión de forma ordenada, llame a `Conn.Drain(deadline)` mientras el transporte aún pueda escribir y siga ejecutando `Poll` hasta que terminen los streams admitidos. Durante el cierre dejan de admitirse solicitudes nuevas y se conserva el primer plazo distinto de cero. Si `Runtime.Shutdown` devuelve `urex.ErrDrainTimeout` y quedan tickets o préstamos de DATA, devuélvalos y vuelva a llamar a `Shutdown` en el mismo runtime.

## Verificación y rendimiento

Ejecute `go test -count=1 .` para probar el núcleo portable. En Linux 6.18 o posterior, con io_uring y la interfaz de loopback disponibles, ejecute `go test -race -count=1 ./...` para probar también la integración nativa. [Comandos de prueba](agents/verification.md)

Los benchmarks miden un intercambio HTTP/2 completo, la codificación de tramas y el coste de despertar el controlador nativo y ejecutar un ciclo de sondeo. Cada ejecución registra tiempos, asignaciones de memoria y datos del equipo. La integración copia la salida en búferes de urex. Mida por separado el coste de abrir una conexión y el de atender solicitudes en una ya establecida. [Benchmarks y comprobación de asignaciones de memoria](docs/performance.md)

[Adaptar un manejador de urex a HTTP/2](docs/migration.md) · [Guía de contribución](AGENTS.md)
