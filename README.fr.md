# zh2

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zh2.svg)](https://pkg.go.dev/code.hybscloud.com/zh2)
[![CI](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zh2/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zh2/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zh2)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

Avec `zh2`, un service urex peut répondre à une sonde de santé pendant qu’une autre requête utilise la même connexion TCP. Chaque requête fournit un `StreamRef` au gestionnaire pour qu’il réponde sur le flux correspondant. Un client urex utilise la même liaison pour ouvrir des flux et recevoir les réponses.

Sous Linux, `code.hybscloud.com/zh2/urex` relie le `ByteStream` et le `Driver` du runtime urex, qui s’appuient sur io_uring, à un cœur portable écrit en Go. Ce cœur traite les trames HTTP/2, la compression HPACK et le contrôle de flux dans un espace mémoire borné pour chaque connexion.

## Installation

Installez le module avec la chaîne d’outils standard de Go 1.27 ou ultérieur. Les exemples natifs utilisent HTTP/2 en clair sur TCP sous Linux 6.18 ou ultérieur. Par défaut, chaque anneau urex enregistre 64 Mio de tampons. Pour exécuter les deux exemples sous le même compte, prévoyez 128 Mio de mémoire verrouillable, plus une marge pour les anneaux en cours de fermeture. [Réduire la mémoire pour les tests](docs/native.md#registered-buffers)

```sh
go get code.hybscloud.com/zh2
```

Le module se compile seul avec la version publiée de `urex` indiquée dans son manifeste. Pour développer les deux modules ensemble, utilisez un espace de travail Go. [Dépendances du module](go.mod)

## Middleware urex

Le service expose deux points de contrôle. Pour `/ping`, il envoie `204 No Content` dans un seul bloc d’en-têtes. Passer `true` à `SendHeaders` termine la réponse avec ce bloc.

```go
pingHeaders := []zh2.Header{{Name: ":status", Value: "204"}}
ping := func(s zh2.StreamRef) error {
	_, err := s.SendHeaders(pingHeaders, true)
	return err
}
```

### Renvoyer 200 OK

Sur `/healthz`, GET et HEAD renvoient le même statut `200` et le même type de contenu. GET envoie aussi `ok` suivi d’un saut de ligne. La réponse à HEAD se termine après les en-têtes.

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

### Configurer le serveur

Définissez `ping` et `health` dans la même fonction de configuration. Importez `strings` et [`code.hybscloud.com/zh2/route`](route) pour choisir le gestionnaire dans `OnHeaders`. Le serveur rappelle `OnHeaders` pour les champs de fin de message, que `route.Opening` ignore. Ici, `/healthz` et `/healthz?live` aboutissent au même gestionnaire. Les champs de la requête ne sont valides que pendant le rappel.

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

Chaque écriture acceptée reçoit un ticket. `OnComplete` le rend quand l’écriture locale est terminée. Une réponse complète à `GET /healthz` utilise deux tickets, un pour les en-têtes et un pour le corps. Si une écriture ne peut pas être mise en file d’attente, le service réinitialise le flux concerné.

Pour vérifier le site avant de choisir un chemin, [entourez le gestionnaire de requêtes](docs/native.md#routing-a-server-request) avec `route.Apply`. Le middleware intervient une seule fois, à la réception des en-têtes initiaux. Les données et les champs de fin de message parviennent toujours aux fonctions de rappel du flux.

Pour lancer le service, importez `code.hybscloud.com/zh2` et `code.hybscloud.com/urex` sous leurs noms de paquet et `code.hybscloud.com/zh2/urex` sous l’alias `h2urex`.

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

Une fois `runtime.Start(ctx)` exécuté avec succès, appelez `runtime.Listen("tcp4", addr)` puis `runtime.Poll()` en boucle depuis la même goroutine. Avec `addr` fixé à `127.0.0.1:8080`, interrogez le service depuis un autre terminal.

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:8080/healthz
```

La réponse affiche `HTTP/2 200` et une ligne contenant `ok`. Remplacez `-i` par `-I` pour envoyer HEAD ou utilisez `/ping` pour obtenir un 204 sans corps. [Exemples client et serveur](urex/example_test.go)

### Vérifier le serveur depuis un client urex

Un client urex peut tester le même serveur avec `HEAD /healthz`. Affectez l’adresse du serveur à `addr`, par exemple `127.0.0.1:8080`, et importez `context` et `strconv`. La sonde ouvre une seule connexion. `OnReady` soumet la requête à la réception de la première trame SETTINGS du serveur. `OnHeaders` ignore `103 Early Hints` et conserve le statut final. La réponse peut se terminer à cet instant ou plus tard, même par une trame DATA vide.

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

Créez la liaison cliente avec `h2urex.New(h2urex.Options{Residents: 1, Core: client})` et configurez les options du runtime comme pour le serveur. Le serveur peut refuser la connexion TCP après le retour de `Connect` et avant l’appel à `OnReady`. Comme cette sonde dispose de son propre runtime, elle peut enregistrer la cause dans un gestionnaire d’erreurs urex.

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

Passez `handler` et les options configurées à `urex.NewRuntime`. Après le démarrage avec `Start`, vérifiez l’erreur renvoyée par `runtime.Connect("tcp4", addr)` et appelez `Poll` depuis la même goroutine. Fixez une échéance, espacez les appels lorsque `Poll` renvoie `iox.ErrWouldBlock` et signalez toute erreur qui empêche de poursuivre.

Vérifiez d’abord `complete`. Si sa valeur est `true`, lisez `status` même si le flux a été réinitialisé ou la connexion fermée entre-temps. Le statut attendu est `200` pour `/healthz` et `204` pour `/ping`. Tant que la réponse est incomplète, arrêtez la sonde en cas d’erreur de transport (`transportErr`), d’échec définitif de la requête (`requestErr`), de réinitialisation du flux ou de fermeture de la connexion (`stopped`).

Pour réessayer après un refus avec `iox.ErrWouldBlock` sur une connexion encore ouverte, conservez dans `OnReady` le point de terminaison renvoyé par `binding.Endpoint(c)`. Dès qu’une place se libère, appelez `binding.Request` sur ce point de terminaison. Si plusieurs requêtes partagent la connexion, conservez un résultat par `StreamRef`. [Deux requêtes sur une connexion](docs/native.md#waiting-for-a-response)

## API du cœur

La liaison sérialise les appels au cœur sur une même goroutine. En cas de succès, `Request`, `SendHeaders` et `SendData` copient leurs entrées et renvoient un ticket. Sur `iox.ErrWouldBlock`, l’appelant peut réessayer dès qu’une place se libère. Une fois la commande acceptée, son ticket permet de la suivre jusqu’à la fin. `Written` compte les octets DATA dont l’écriture locale est confirmée. La réponse du pair arrive séparément.

| Opération | API |
|---|---|
| Préparer et démarrer une connexion cliente ou serveur | `NewConn`, `Start` |
| Fournir des octets et signaler la fin de l’entrée | `Input`, `InputEnd` |
| Ouvrir une requête, envoyer une réponse ou réinitialiser un flux | `Conn.Request`, `StreamRef.SendHeaders`, `SendData`, `Reset` |
| Lire le résultat d’une écriture locale et libérer sa place | `Ticket.Observe`, `Ticket.Return` |
| Soumettre la sortie au transport et signaler sa progression | `NextOutput`, `Output.Ready`, `Accept`, `AcceptAfterInput`, `Advance`, `Discard` |
| Conserver des données au-delà du rappel et les rendre | `DataChunk.Retain`, `DataLoan.Return` |
| Drainer, interrompre ou réutiliser une connexion | `Drain`, `Tick`, `Abort`, `Retired`, `Reuse` |
| Vérifier un flux à l’admission, à la livraison et à la reprise de la sortie | `Options.Check` |

Le paquet racine fournit aussi des fonctions pour les trames, leurs charges utiles, SETTINGS et HPACK. Dans la liaison native, `Configure` sélectionne le fournisseur d’E/S et la politique de transport. Les E/S de la connexion se poursuivent même lorsqu’un gestionnaire filtre les notifications ordinaires. [Guide de la liaison native](docs/native.md)

## Entrée, sortie et conservation des données

`Input(p, quantum)` renvoie le nombre d’octets consommés. Si un rappel peut interrompre la connexion, vérifiez d’abord `Conn.Closed()`. Arrêtez l’analyse dès que la connexion est fermée. Sur `iox.ErrMore`, présentez `p[n:]` au tour suivant. Sur `iox.ErrWouldBlock`, attendez d’autres octets. Si les données fournies s’arrêtent exactement à la fin d’une trame HEADERS, `Input` peut renvoyer `nil` alors que la suite du bloc d’en-têtes attend encore une trame CONTINUATION.

Les en-têtes et les octets DATA sont empruntés pour la durée du rappel. Copiez les en-têtes dont vous aurez besoin ensuite. `DataChunk.Retain` copie les données dans un espace distinct et laisse l’entrée du transport disponible pour les trames de contrôle. Appelez `DataLoan.Return` une fois pour rendre ces données, y compris après une réinitialisation ou une fermeture.

Pour piloter directement la sortie, vérifiez `Output.Ready` juste avant l’envoi. Quand le transport accepte les octets, appelez `Accept`. Si la file d’entrée contient déjà des données du pair, utilisez `AcceptAfterInput(pending)` avec le nombre d’octets restant à lire. Appelez `Advance(n, err)` quand le transport libère les octets envoyés. Si de nouveaux paramètres SETTINGS bloquent une trame DATA avant sa soumission, `Discard` libère la sortie pour les trames de contrôle tout en gardant la commande DATA en attente. [Contrat d’exécution du cœur](docs/core.md)

## CONNECT et arrêt

En clair, la liaison native ouvre la connexion avec le préambule HTTP/2 prévu pour les pairs qui connaissent déjà le protocole. HTTPS nécessite une liaison TLS distincte qui négocie `h2` par ALPN. Le profil exclut la mise à niveau HTTP/1 et l’envoi à l’initiative du serveur (server push). L’application choisit comment aiguiller les requêtes.

CONNECT et son extension définie par la RFC 8441 permettent d’ouvrir des tunnels. Activez `EnableConnect` sur le serveur pour annoncer la prise en charge d’Extended CONNECT. Le client peut l’utiliser dès qu’il reçoit ce paramètre. Le tunnel s’ouvre côté serveur quand le cœur accepte les en-têtes de la réponse 2xx pour envoi, et côté client lorsqu’il les reçoit et les valide. `StreamRef.Tunnel` indique cet état. Un protocole de niveau supérieur tel que WebSocket vérifie son propre échange d’ouverture.

Pour arrêter le service, appelez `Conn.Drain(deadline)` pendant que le transport peut encore écrire, puis continuez à appeler `Poll` jusqu’à la fin des flux acceptés. Le drainage ferme l’admission aux nouvelles requêtes et conserve la première échéance non nulle. Si `Runtime.Shutdown` renvoie `urex.ErrDrainTimeout` avec des tickets ou des emprunts DATA en cours, rendez-les et rappelez `Shutdown` sur le même runtime.

## Vérification et performances

Exécutez `go test -count=1 .` pour tester le cœur portable. Sous Linux 6.18 ou ultérieur, avec io_uring et l’interface de bouclage disponibles, lancez `go test -race -count=1 ./...` pour tester aussi la liaison native. [Commandes de test](agents/verification.md)

Les benchmarks mesurent un échange HTTP/2 complet, l’encodage des trames et le coût d’un réveil du pilote natif suivi d’un tour de boucle. Chaque exécution enregistre les durées, les allocations et les caractéristiques de la machine. La liaison copie les données sortantes dans des tampons gérés par urex. Mesurez séparément l’ouverture d’une connexion et les échanges sur une connexion établie. [Mesures de performance et d’allocation](docs/performance.md)

[Adapter un gestionnaire urex à HTTP/2](docs/migration.md) · [Guide de contribution](AGENTS.md)
