# zh2

HTTP/2 para clientes y servidores gestionados por un runtime urex, con un núcleo de protocolo de capacidad acotada en Go 1.27+.

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

El paquete raíz gestiona tramas, HPACK, streams, control de flujo y CONNECT. No realiza E/S ni importa el runtime. `code.hybscloud.com/zh2/urex` conecta el núcleo mediante un ByteStream y un Driver. TCP, TLS/ALPN, las tramas WebSocket y el enrutamiento de la aplicación conservan sus propios responsables.

## Preparación

Al compilar el enlace nativo de forma independiente, Go utiliza la versión publicada de `urex` que indica [go.mod](go.mod). Para desarrollar ambos módulos a la vez, utiliza un espacio de trabajo de Go.

El núcleo y la integración nativa se compilan con las herramientas estándar de Go 1.27 o posterior. La integración nativa se ejecuta en Linux 6.18 o posterior y admite directamente HTTP/2 sin cifrar con conocimiento previo. TLS/ALPN necesita una integración de bytes cualificada por separado. HTTP/1 Upgrade y server push quedan fuera del alcance.

## Middleware urex

Este servidor responde a cada solicitud con el estado HTTP 204. El ejemplo importa `code.hybscloud.com/urex` y `code.hybscloud.com/zh2` con sus nombres de paquete, y `code.hybscloud.com/zh2/urex` con el alias `h2urex`.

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

Tras `Start`, use `Listen` para aceptar conexiones o `Connect` para iniciarlas. Ejecute `Poll` en el mismo propietario.

Construya con h2urex.New, Configure y Middleware antes de crear Runtime. Las conexiones entrantes usan el rol servidor; las salientes, el rol cliente. En `OnReady`, el cliente puede llamar a `Conn.Request` o guardar el resultado de `binding.Endpoint(core)` para llamar a `binding.Request` más tarde desde el mismo propietario. Filtrar notificaciones ordinarias de Handler no suprime la gestión obligatoria del ciclo de vida.

[Ejemplos de cliente y servidor](urex/example_test.go) · [Integración](docs/native.md) · [Contrato del núcleo](docs/core.md)

El servidor establece el túnel al admitir una respuesta CONNECT 2xx; el cliente necesita recibir una respuesta 2xx validada. Extended CONNECT requiere la configuración habilitadora del par, sin una espera adicional de SETTINGS ACK. Los protocolos superiores conservan su validación de apertura.

Llame a `Conn.Drain(deadline)` antes de `Runtime.Shutdown` para un cierre ordenado. Se conserva el primer plazo distinto de cero que se pase a `Drain`. Si quedan tickets o préstamos de DATA y `Shutdown` devuelve `urex.ErrDrainTimeout`, devuélvalos y vuelva a llamar a `Shutdown` en el mismo runtime.

El [ejemplo con dos solicitudes](docs/native.md#waiting-for-a-response) muestra cómo cada solicitante recibe su respuesta después de que se cierra su stream.

## Modelo de uso

- NewConn(ServerRole/ClientRole, Options) reserva almacenamiento; Start activa la conexión explícitamente.
- El cliente inicia Request; el servidor responde con StreamRef.SendHeaders/SendData.
- La admisión copia la entrada completa y devuelve un Ticket. Un error no admite nada. Tras la admisión, observe el Ticket sin repetir el comando original y llame a Return cuando termine.
- `Input(p, quantum)` devuelve el número de bytes consumidos de `p`. Con `ErrMore`, pase `p[n:]` en el siguiente turno. Con `ErrWouldBlock`, espere más bytes de entrada. Una trama HEADERS completa puede agotar la entrada y devolver `nil` aunque el bloque aún espere CONTINUATION.
- Los campos y DATA se prestan durante el callback. DataChunk.Retain copia a almacenamiento separado. Devuelva cada DataLoan una vez, incluso después del cierre.
- Output.Ready, Accept y Advance separan admisión, progreso y liberación. Written no demuestra recepción por la aplicación remota.

Un único propietario serializa las llamadas. Options.Check aplica controles tipados en admisión, entrega y reanudación de salida.

## Verificación y rendimiento

Ejecute `go test -count=1 .` para probar el núcleo portable. Las pruebas nativas usan io_uring y la interfaz de loopback en Linux 6.18 o posterior. [Comandos de prueba](agents/verification.md).

La integración nativa copia la salida HTTP/2 en búferes de urex. Mida por separado la creación de la conexión y los intercambios que realiza una vez inicializada. [Benchmarks y comprobación de asignaciones de memoria](docs/performance.md).

[Adaptar un manejador de urex a HTTP/2](docs/migration.md) · [Guía para colaboradores](AGENTS.md)
