# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Clients et serveurs HTTP/2 en Go.

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

## Présentation

Le paquet `zh2` implémente HTTP/2 en Go avec un cœur de protocole portable et une liaison native pour Linux.

Chaque requête et sa réponse empruntent le même flux. HTTP/2 permet à plusieurs flux de partager une connexion TCP. Un serveur peut ainsi répondre à une sonde de disponibilité pendant qu’il envoie un fichier. Dès que le flux de la sonde se termine, le client peut exploiter le résultat même si le transfert du fichier se poursuit.

Sous Linux, [urex](https://code.hybscloud.com/urex) traite HTTP/2 dans sa boucle d’événements `io_uring`. Le paquet `zh2/urex` utilise `ByteStream` pour les entrées-sorties et `Driver` pour faire évoluer l’état du protocole sur chaque connexion.

| Paquet | Fonction |
|---|---|
| [`code.hybscloud.com/zh2/urex`](urex) | Joue le rôle de serveur sur les connexions entrantes et de client sur les connexions sortantes. |
| [`code.hybscloud.com/zh2/route`](route) | Lit la cible de la requête dans les en-têtes initiaux et permet de composer les middlewares de routage. |
| [`code.hybscloud.com/zh2`](docs/core.md) | Gère les trames, la compression HPACK et le contrôle de flux avec une quantité de mémoire bornée par connexion. Le transport fournit les octets et signale la progression des écritures. |

## Installation

La liaison native avec urex nécessite Linux 6.18 ou une version ultérieure avec `io_uring` activé. Depuis votre module Go, installez-la avec la chaîne d’outils standard de Go 1.27 ou d’une version ultérieure.

```sh
go get code.hybscloud.com/zh2/urex
```

L’exemple de serveur utilise `zh2/route` et nécessite [zh2](go.mod) v0.1.0 ou une version ultérieure.

## Vérifier la disponibilité du serveur

Depuis la racine de ce dépôt, démarrez le [serveur d’exemple](examples/health/main_linux.go).

```sh
go run ./examples/health
```

Lorsque le serveur affiche `Listening on 127.0.0.1:8080`, ouvrez un second terminal dans le même répertoire et lancez le [client](examples/health/probe_linux.go).

```sh
go run ./examples/health -probe
```

Le client affiche `HEAD /healthz 200` puis se termine. Si votre version de curl prend en charge HTTP/2, vous pouvez comparer les réponses à GET et à HEAD.

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/healthz
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

Les deux requêtes vers `/healthz` renvoient `HTTP/2 200`. Avec GET, le corps contient le texte `ok`. Avec HEAD, le serveur renvoie les mêmes en-têtes sans corps. Le chemin `/ping` renvoie `HTTP/2 204`. Appuyez sur Ctrl+C dans le premier terminal pour arrêter le serveur.

Cet exemple enregistre 256 Kio de tampons fixes par anneau. Par défaut, urex enregistre 64 Mio par anneau, soit 128 Mio pour deux anneaux. Prévoyez une marge de mémoire verrouillable pour les files et les anneaux en cours de fermeture. Consultez la section sur les [tampons enregistrés](docs/native.md#registered-buffers).

Les exemples utilisent HTTP/2 en clair sur TCP. Les deux parties connaissent le protocole à l’avance. HTTPS nécessite un transport TLS distinct qui négocie `h2` via ALPN. La mise à niveau HTTP/1.1 (Upgrade) et l’envoi à l’initiative du serveur (server push) ne sont pas pris en charge.

## Serveur

Le serveur propose deux chemins pour vérifier l’état du service. Tous deux acceptent GET et HEAD. `/ping` renvoie `204 No Content`. `/healthz` renvoie `200 OK` avec le corps `ok\n` pour GET et les mêmes en-têtes sans corps pour HEAD.

La fonction `serve` enregistre une fonction de rappel qui affiche l’adresse dès que le serveur se met à l’écoute. Elle transmet le gestionnaire d’événements à `serveHTTP2`.

```go
func serve(ctx context.Context, addr string, opts urex.RuntimeOptions) error {
	var events urex.ServeMux
	events.OnListen(func(context.Context, urex.Listener) {
		fmt.Println("Listening on", addr)
	})
	return serveHTTP2(ctx, addr, opts, &events)
}
```

La [fonction `serveHTTP2`](examples/health/main_linux.go) commence par définir un gestionnaire `route.Handler`. Il lit la cible de la requête et envoie la réponse sur le même flux.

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

Le dernier envoi marque la fin du flux. Pour `HEAD /healthz`, passez `true` à `SendHeaders`. Pour `GET /healthz`, passez cette valeur à `SendData` avec le corps de la réponse.

Chaque appel réussi place une copie des données dans la file et renvoie un ticket de suivi de l’écriture locale. Le serveur restitue chaque ticket dans `OnComplete` pour libérer la place occupée par la commande.

La suite de `serveHTTP2` relie le gestionnaire au moteur d’exécution. Le paquet `zh2/urex` est importé sous le nom `h2urex`. L’option `Residents: 32` réserve de la place pour 32 connexions, chacune avec ses propres flux. La fonction `main` fournit le contexte, l’adresse et les options d’exécution.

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

### Routage et saturation de la file d’envoi

Le gestionnaire compare les chemins sans les décoder. Il coupe `RawPath()` au premier `?` pour que `/healthz?live` corresponde à `/healthz`, tout en préservant les séparateurs encodés comme `%2F`.

`handle.Wrap(nil)` appelle le gestionnaire une seule fois, à la réception des en-têtes initiaux. Les champs de fin de message (trailers) ne déclenchent pas de nouvel appel. Utilisez `route.Apply` pour les [middlewares de requêtes](docs/native.md#routing-a-server-request), par exemple pour vérifier l’autorité de destination, et `urex.Apply` pour les événements du transport.

Dans cet exemple, le serveur réinitialise le flux en cas d’erreur d’envoi. Si vous préférez attendre, conservez le `StreamRef` et les données de la commande qui n’a pas pu être mise en file. Par exemple, si `SendHeaders` réussit mais que `SendData` renvoie `iox.ErrWouldBlock`, relancez uniquement `SendData` dès qu’une place se libère.

## Client

La [fonction `probe`](examples/health/probe_linux.go) envoie une seule requête `HEAD /healthz`. Le champ `:authority` contient l’adresse du serveur. Le champ `:path` contient le chemin avec ses séquences d’échappement et, le cas échéant, la chaîne de requête. Les fonctions de rappel enregistrent le code de statut dans `status`, la valeur de retour nommée de `probe`.

À la réception de la première trame SETTINGS du serveur, `OnReady` conserve le point de terminaison et programme la première tentative. En cas de refus de la connexion TCP, `events.OnError` peut signaler l’erreur avant le démarrage de HTTP/2.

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

Le résultat attendu est `status == 200`. Le client ignore les réponses informatives comme `103 Early Hints` et enregistre le code de statut définitif. La réponse n’est complète qu’à la réception de `END_STREAM`, qui peut accompagner les en-têtes définitifs, une trame DATA vide ou les champs de fin de message.

Le client réserve de la place pour une connexion avec `h2urex.New(h2urex.Options{Residents: 1, Core: client})`. Après l’appel à `Configure`, il passe `binding.Middleware()(&events)` et les options obtenues à `urex.NewRuntime`.

Une même goroutine appelle `Start` puis `Connect` et répète `Poll` jusqu’à la fin de la vérification ou l’expiration du délai de cinq secondes. Au retour de `Poll`, le client vérifie `complete` avant `failure`. Il conserve ainsi la réponse complète même si la connexion s’est fermée ensuite au cours du même appel.

Le serveur peut temporairement fixer à zéro le nombre de flux simultanés. Si `binding.Request` renvoie `iox.ErrWouldBlock`, la requête reste en attente. `Wake` invite la boucle à réessayer. Une fois la requête acceptée, les notifications suivantes ne provoquent aucun nouvel envoi.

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

Lorsque `Poll` renvoie `iox.ErrWouldBlock`, le client appelle `Wait` sur un `Backoff` d’[iox](https://code.hybscloud.com/iox) pour éviter l’attente active. Il appelle `Reset` dès que le traitement progresse. La même goroutine appelle `Shutdown`.

### Partage d’une connexion

L’écriture locale peut s’achever avant ou après la réponse du serveur. Lorsque plusieurs requêtes partagent une connexion, conservez les deux identifiants que `Request` renvoie pour chaque requête acceptée.

| Référence | Utilisation |
|---|---|
| `zh2.StreamRef` | Conservez la référence complète pour associer les en-têtes de réponse, les trames DATA et les réinitialisations de flux à la requête. |
| `zh2.Ticket` | Dans `OnComplete`, consultez le résultat de l’écriture locale avec `Observe`, puis appelez `Return` une seule fois. Une place se libère ainsi pour une autre commande, même si la réponse est encore en attente. |

urex peut réutiliser un `*zh2.Conn` pour une nouvelle connexion. Pour envoyer plus tard une requête sur la connexion d’origine, conservez dans `OnReady` le point de terminaison renvoyé par `binding.Endpoint(c)` et passez-le à `binding.Request`.

Dans l’[exemple à deux requêtes](docs/native.md#waiting-for-a-response), le serveur n’autorise qu’un seul flux ouvert à la fois. Restituer le ticket de `HEAD /left` libère l’unique place de la file de commandes du client. Même après réception du statut `200`, l’appel à `Request` pour `HEAD /right` renvoie encore `iox.ErrWouldBlock`. La tentative suivante réussit une fois qu’une trame DATA vide a fermé le premier flux.

Chaque appelant utilise [sess](https://code.hybscloud.com/sess) pour décrire l’envoi et la réception. [kont](https://code.hybscloud.com/kont) garde l’envoi bloqué en attente et [cove](https://code.hybscloud.com/cove) vérifie l’autorisation à chaque tentative. [tempo](https://code.hybscloud.com/tempo) enregistre le résultat de chaque flux pour que [takt](https://code.hybscloud.com/takt) puisse reprendre l’exécution de l’appelant correspondant.

## Cycle de vie d’une connexion

Effectuez tous les appels relatifs à la connexion dans la goroutine qui pilote urex. Les fonctions de rappel de l’application peuvent soumettre des commandes et réinitialiser des flux. Attendez leur retour avant de reprendre la boucle d’événements.

Le pilote HTTP/2 reste actif même si vous filtrez les événements du transport. Utilisez `zh2.Options.Check` pour décider quelles opérations du protocole autoriser. Ce contrôle doit rester sans effet de bord. Ni `Check` ni `Wake` ne doivent appeler le cœur du protocole.

- **Tampons.** Les en-têtes, la cible de routage et les données des trames DATA ne sont valides que pendant le rappel. Copiez les noms et les valeurs des en-têtes à conserver. Si l’appel à `DataChunk.Retain` dans `OnData` réussit, il copie la charge utile dans une zone distincte. L’emprunt mobilise du crédit de contrôle de flux jusqu’à l’appel de `DataLoan.Return`. Restituez chaque emprunt une seule fois, même après une réinitialisation du flux ou la fermeture de la connexion.
- **[Tunnels CONNECT](docs/core.md#input-and-guards).** CONNECT ordinaire exige un hôte et un port. Pour Extended CONNECT, activez `EnableConnect` côté serveur et attendez que le client reçoive ce paramètre. Omettez `Content-Length` dans les deux cas. `StreamRef.Tunnel()` renvoie vrai côté serveur lorsque les en-têtes de la réponse 2xx sont acceptés pour envoi et côté client lorsqu’ils sont validés.
- **[Arrêt progressif](docs/native.md#shutdown).** Appelez `Conn.Drain(deadline)` sur chaque connexion pour refuser les nouvelles requêtes et envoyer GOAWAY. Continuez à traiter les événements jusqu’à la fermeture des connexions, puis appelez `Runtime.Shutdown`. En cas de `urex.ErrDrainTimeout`, restituez les tickets et les tampons encore détenus et relancez l’arrêt sur la même instance.

## Cœur portable

La liaison avec urex pilote automatiquement le cœur. Si vous utilisez votre propre transport, installez le cœur avec `go get code.hybscloud.com/zh2`. Initialisez chaque connexion avec `NewConn` et `Start`, puis suivez le [contrat du cœur](docs/core.md#binding-algorithm).

| Opération | Responsabilité de l’appelant |
|---|---|
| `Input(p, quantum)` | Le préfixe `p[:n]` est consommé même en cas d’erreur. Arrêtez l’analyse si `Conn.Closed()` est vrai. Avec `iox.ErrMore`, gardez `p[n:]` pour le prochain tour. Avec `iox.ErrWouldBlock`, attendez la suite des données. Même avec `nil`, un bloc d’en-têtes peut encore attendre une trame CONTINUATION. Signalez la fin de l’entrée avec `InputEnd`. |
| `NextOutput` | Vérifiez de nouveau `Output.Ready` juste avant l’envoi. Si de nouveaux paramètres SETTINGS bloquent une trame DATA déjà préparée, `Discard` libère la sortie et laisse la commande dans la file. |
| `Accept`, `AcceptAfterInput` | Lorsque le transport accepte la sortie, appelez `Accept` si la file d’entrée est vide. Sinon, passez à `AcceptAfterInput(pending)` le nombre d’octets reçus qui restent à lire. |
| `Advance(n, err)` | Une fois le tampon libéré par le transport, indiquez le nombre exact d’octets écrits sur la connexion et l’erreur éventuelle. `Result.Written` compte uniquement les octets de charge utile DATA dont l’écriture a été confirmée localement. |
| `Reuse` | Réutilisez la connexion uniquement lorsque `Conn.Retired()` renvoie vrai. |

## Vérification

Exécutez les tests portables depuis la racine du module.

```sh
go test -count=1 -timeout=120s . ./route ./internal/slots
```

Sous Linux, avec `io_uring` et l’interface de bouclage disponibles, exécutez tous les tests avec le détecteur d’accès concurrents aux données (race detector).

```sh
go test -race -count=1 -timeout=120s ./...
```

La liaison copie les données sortantes dans les tampons d’urex. Mesurez séparément le coût de l’établissement de la connexion et celui des échanges sur une connexion ouverte. [Guide des tests](agents/verification.md) · [Mesures de performance et allocations](docs/performance.md)

[Exemples de client et de serveur](urex/example_test.go) · [Adapter un gestionnaire urex à HTTP/2](docs/migration.md) · [Guide d’utilisation](AGENTS.md)

## Licence

[MIT](LICENSE) · ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
