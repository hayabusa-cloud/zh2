# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

`zh2` implémente HTTP/2 pour les clients et serveurs Go qui utilisent [urex](https://code.hybscloud.com/urex). Chaque requête et sa réponse empruntent un flux dédié. HTTP/2 multiplexe ces flux sur une même connexion TCP, ce qui permet à une requête de se terminer avant une autre reçue plus tôt. Par exemple, un serveur peut répondre à une sonde de disponibilité sur un flux pendant qu’il envoie un fichier sur un autre.

Sous Linux, urex traite HTTP/2 dans sa boucle d’événements `io_uring`. Le paquet `zh2/urex` utilise `ByteStream` pour les entrées-sorties et `Driver` pour faire évoluer l’état du protocole sur chaque connexion.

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

Par défaut, urex enregistre 64 Mio de tampons par anneau. Si vous exécutez le serveur et le client en même temps sous un même compte, ces tampons occupent 128 Mio de mémoire verrouillée. Prévoyez une marge pour les anneaux en cours de fermeture ou [réduisez la taille des tampons pour les tests](docs/native.md#registered-buffers).

Les exemples utilisent HTTP/2 en clair sur TCP. Les deux parties connaissent le protocole à l’avance. HTTPS nécessite un transport TLS distinct qui négocie `h2` via ALPN. La mise à niveau HTTP/1.1 (Upgrade) et l’envoi à l’initiative du serveur (server push) ne sont pas pris en charge.

## Serveur

Le serveur propose deux chemins pour vérifier l’état du service. Tous deux acceptent GET et HEAD. `/ping` renvoie `204 No Content`. `/healthz` renvoie `200 OK` avec le corps `ok\n` pour GET et les mêmes en-têtes sans corps pour HEAD.

Voici le corps de la fonction `func serve(ctx context.Context, addr string) error`. Importez `context`, `strings`, `code.hybscloud.com/urex`, `code.hybscloud.com/zh2` et `code.hybscloud.com/zh2/route`. Donnez à `code.hybscloud.com/zh2/urex` l’alias `h2urex`.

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

`Residents: 32` réserve de la place pour 32 connexions, chacune pouvant transporter plusieurs flux. Appelez `serve(ctx, "127.0.0.1:8080")` puis envoyez ces requêtes depuis un autre terminal. Vous devriez obtenir `HTTP/2 200` puis `HTTP/2 204`.

```sh
curl --http2-prior-knowledge -i 'http://127.0.0.1:8080/healthz?live'
curl --http2-prior-knowledge -I http://127.0.0.1:8080/ping
```

### Routage et saturation de la file d’envoi

Le gestionnaire compare les chemins sans les décoder. Il coupe `RawPath()` au premier `?` pour que `/healthz?live` corresponde à `/healthz`, tout en préservant les séparateurs encodés comme `%2F`.

`handle.Wrap(nil)` appelle le gestionnaire une seule fois, à la réception des en-têtes initiaux. Les champs de fin de message (trailers) ne déclenchent pas de nouvel appel. Utilisez `route.Apply` pour les [middlewares de requêtes](docs/native.md#routing-a-server-request), par exemple pour vérifier l’autorité de destination, et `urex.Apply` pour les événements du transport.

Le dernier envoi marque la fin du flux. Pour `HEAD /healthz`, passez `true` à `SendHeaders`. Pour `GET /healthz`, passez cette valeur à `SendData` avec le corps de la réponse.

Chaque appel réussi place une copie des données dans la file et renvoie un ticket de suivi de l’écriture locale. Le serveur restitue chaque ticket dans `OnComplete` pour libérer la place occupée par la commande.

Dans cet exemple, le serveur réinitialise le flux en cas d’erreur d’envoi. Si vous préférez attendre, conservez le `StreamRef` et les données de la commande qui n’a pas pu être mise en file. Par exemple, si `SendHeaders` réussit mais que `SendData` renvoie `iox.ErrWouldBlock`, relancez uniquement `SendData` dès qu’une place se libère.

## Client

Le client vérifie l’état du même serveur avec une seule requête `HEAD /healthz`. Donnez à `addr` la valeur `127.0.0.1:8080` et importez `strconv` pour convertir le code de statut en entier. Pour HTTP et HTTPS, placez le chemin encodé et la chaîne de requête éventuelle dans `:path`.

`OnReady` soumet la requête dès réception de la première trame SETTINGS du serveur. En cas de refus de la connexion TCP, `events.OnError` peut signaler l’erreur avant le démarrage de HTTP/2.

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

1. Créez la liaison avec `h2urex.New(h2urex.Options{Residents: 1, Core: client})`. Appelez `Configure` comme pour le serveur, puis passez `binding.Middleware()(&events)` et les options obtenues à `urex.NewRuntime`.
2. Dans la même goroutine, appelez `runtime.Start(ctx)` puis `runtime.Connect("tcp4", addr)`. Vérifiez chaque erreur. Fixez une échéance et appelez `runtime.Poll()` jusqu’à la fin du contrôle ou l’expiration du délai. Si vous recevez `iox.ErrWouldBlock`, attendez avant de réessayer. Signalez toute erreur qui interrompt la boucle.
3. Après chaque tour de boucle, vérifiez d’abord `complete`. Si sa valeur est vraie, lisez `status` même si la connexion a été fermée depuis. Sinon, arrêtez la sonde dès que l’une des conditions `requestErr != nil`, `transportErr != nil` ou `stopped` est remplie. Fermez l’instance d’urex dans la même goroutine.

Le résultat attendu est `status == 200`. Le client ignore les réponses informatives comme `103 Early Hints` et enregistre le code de statut définitif. La réponse n’est complète qu’à la réception de `END_STREAM`, qui peut accompagner les en-têtes définitifs, une trame DATA vide ou les champs de fin de message.

### Partage d’une connexion

Cet exemple suit une seule requête. Si plusieurs requêtes sont en cours, conservez l’état de chaque flux séparément. L’écriture locale peut se terminer avant l’arrivée de la réponse. C’est pourquoi `Request` renvoie deux références en cas de succès.

| Référence | Utilisation |
|---|---|
| `zh2.StreamRef` | Conservez la référence complète pour associer les en-têtes de réponse, les trames DATA et les réinitialisations de flux à la requête. |
| `zh2.Ticket` | Dans `OnComplete`, consultez le résultat de l’écriture locale avec `Observe`, puis appelez `Return` une seule fois. Une place se libère ainsi pour une autre commande, même si la réponse est encore en attente. |

urex peut réutiliser un `*zh2.Conn` pour une nouvelle connexion. Pour envoyer plus tard une requête sur la connexion d’origine, conservez dans `OnReady` le point de terminaison renvoyé par `binding.Endpoint(c)` et passez-le à `binding.Request`.

L’[exemple à deux requêtes](docs/native.md#waiting-for-a-response) utilise `sess` et `kont` pour suspendre chaque appel indépendamment. `cove` vérifie l’autorisation de reprise, `tempo` suit le résultat de chaque flux et `takt` fait progresser l’appel en attente.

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
go test -count=1 . ./route ./internal/slots
```

Sous Linux, avec `io_uring` et l’interface de bouclage disponibles, exécutez tous les tests avec le détecteur d’accès concurrents aux données (race detector).

```sh
go test -race -count=1 ./...
```

La liaison copie les données sortantes dans les tampons d’urex. Mesurez séparément le coût de l’établissement de la connexion et celui des échanges sur une connexion ouverte. [Guide des tests](agents/verification.md) · [Mesures de performance et allocations](docs/performance.md)

[Exemples de client et de serveur](urex/example_test.go) · [Adapter un gestionnaire urex à HTTP/2](docs/migration.md) · [Guide de contribution](AGENTS.md)
