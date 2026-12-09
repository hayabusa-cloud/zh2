# zh2

HTTP/2 pour les clients et serveurs pris en charge par un runtime urex, avec un cœur de protocole à capacité bornée en Go 1.27+.

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

Le paquet racine gère les trames, HPACK, les streams, le contrôle de flux et CONNECT. Il ne réalise aucune E/S et n'importe aucun runtime. `code.hybscloud.com/zh2/urex` relie ce cœur à un ByteStream et un Driver. TCP, TLS/ALPN, les trames WebSocket et le routage applicatif restent dans leurs couches respectives.

## Préparation

Pour compiler la liaison native séparément, Go utilise la version publiée de `urex` indiquée dans [go.mod](go.mod). Pour développer les deux modules ensemble, utilisez un espace de travail Go.

Le cœur et la liaison native se compilent avec les outils standard de Go 1.27 ou version ultérieure. La liaison native fonctionne sous Linux 6.18 ou version ultérieure et prend directement en charge HTTP/2 en clair avec connaissance préalable. TLS/ALPN nécessite une liaison d'octets qualifiée séparément. HTTP/1 Upgrade et server push sont exclus.

## Middleware urex

Ce serveur répond à chaque requête avec le statut HTTP 204. L’exemple importe `code.hybscloud.com/urex` et `code.hybscloud.com/zh2` sous leur nom de paquet, et `code.hybscloud.com/zh2/urex` sous l’alias `h2urex`.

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

Après `Start`, appelez `Listen` pour accepter des connexions ou `Connect` pour en ouvrir. Appelez `Poll` depuis la même boucle d’exécution.

Assemblez h2urex.New, Configure et Middleware avant de créer Runtime. Les connexions entrantes utilisent le rôle serveur ; les sortantes, le rôle client. Dans `OnReady`, le client peut appeler `Conn.Request` ou conserver le résultat de `binding.Endpoint(core)` pour appeler `binding.Request` plus tard sur le même propriétaire. Le filtrage des notifications ordinaires de Handler ne supprime pas la gestion obligatoire du cycle de vie.

[Exemples client et serveur](urex/example_test.go) · [Liaison native](docs/native.md) · [Contrat du cœur](docs/core.md)

Le serveur établit le tunnel après admission d'une réponse CONNECT 2xx ; le client doit recevoir une réponse 2xx validée. Extended CONNECT attend le paramètre d'activation du pair, sans barrière SETTINGS ACK supplémentaire. Les protocoles supérieurs conservent leur validation d'ouverture.

Pour un arrêt ordonné, appelez `Conn.Drain(deadline)` avant `Runtime.Shutdown`. La première échéance non nulle fournie à `Drain` reste en vigueur. Si des tickets ou des prêts de DATA sont en cours et que `Shutdown` renvoie `urex.ErrDrainTimeout`, restituez-les puis rappelez `Shutdown` sur le même runtime.

L’[exemple à deux requêtes](docs/native.md#waiting-for-a-response) montre comment chaque appelant reçoit sa réponse après la fermeture de son stream.

## Modèle d'utilisation

- NewConn(ServerRole/ClientRole, Options) réserve le stockage ; Start active explicitement la connexion.
- Le client lance Request ; le serveur répond avec StreamRef.SendHeaders/SendData.
- L'admission copie toute l'entrée et renvoie un Ticket. Une erreur n'admet rien. Après admission, observez le Ticket sans répéter la commande et appelez Return à sa terminaison.
- `Input(p, quantum)` indique combien d’octets de `p` ont été consommés. Avec `ErrMore`, présentez `p[n:]` au tour suivant. Avec `ErrWouldBlock`, attendez de nouveaux octets. Une trame HEADERS complète peut épuiser l’entrée et renvoyer `nil` alors que le bloc attend encore CONTINUATION.
- Les champs et DATA sont empruntés pendant le callback. DataChunk.Retain les copie dans un stockage séparé. Rendez chaque DataLoan une seule fois, même après la fermeture.
- Output.Ready, Accept et Advance distinguent admission, progression et libération. Written ne prouve pas la réception par l'application distante.

Un propriétaire unique sérialise les appels. Options.Check effectue des contrôles typés lors de l'admission, de la livraison et de la reprise de sortie.

## Vérification et performances

Exécutez `go test -count=1 .` pour tester le cœur portable. Les tests natifs utilisent io_uring et l’interface de bouclage sous Linux 6.18 ou ultérieur. [Commandes de test](agents/verification.md).

L’adaptateur natif copie la sortie HTTP/2 dans des tampons appartenant à urex. Mesurez séparément la création d’une connexion et les échanges sur une connexion déjà initialisée. [Mesures de performance et des allocations mémoire](docs/performance.md).

[Adapter un gestionnaire urex à HTTP/2](docs/migration.md) · [Guide de contribution](AGENTS.md)
