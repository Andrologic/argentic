# Piloter une revue depuis le terminal

Le [workflow de revue](../crates/argentic-runtime/examples/fixtures/revue-en-trois-versions.json)
organise jusqu’à trois versions d’une proposition. Une personne lit la
proposition et les deux avis avant de décider. Elle peut quitter le terminal
pendant la rédaction, puis ouvrir le dossier depuis un autre terminal.

| Étape | Responsable | Contexte reçu |
|---|---|---|
| Proposition | Claude Code | La question initiale, puis sa conversation et le dossier de la version précédente |
| Architecture | Codex | La proposition en cours, dans une nouvelle conversation |
| Tests | OpenCode | La même proposition, dans une autre nouvelle conversation |
| Décision | Personne | La proposition et les deux rapports, même si leurs avis divergent |

Les trois agents disposent du même accès en lecture seule aux fichiers.
Les relecteurs peuvent travailler en parallèle si les places sont disponibles.
La jonction attend les trois branches, dont celle qui transmet la proposition.
Les rapports contiennent un avis, une justification et une liste de corrections.

## Essayer les commandes sans modèle

Depuis la racine du dépôt, sur Unix, compilez le binaire et préparez un
répertoire temporaire privé. Lisez la politique de démonstration en lecture
seule avant d’en approuver les octets. L’exemple utilise Python 3 et sa
bibliothèque standard.

```sh
cargo build --locked --manifest-path crates/argentic-runtime/Cargo.toml \
  --target-dir target --bin argentic-host
host="$PWD/target/debug/argentic-host"
fixtures="$PWD/crates/argentic-runtime/examples/fixtures"
demo=$(mktemp -d)
mkdir "$demo/workspace"
policy="$fixtures/cli-policy.json"
cat "$policy"
printf 'Répertoire de données à utiliser dans le second terminal\n%s/data\n' "$demo"
```

Après vérification, lancez le serveur avec le [scénario à deux
vérifications](../crates/argentic-runtime/examples/fixtures/deux-verifications.json).
Le scénario utilise une attente AgSDL 0.7.0, qui exige une ouverture avec
`--resume-after-restart`. Laissez ce premier terminal ouvert.

```sh
"$host" --serve --stop-on-exit --resume-after-restart --data "$demo/data" \
  --workspace "$demo/workspace" --source "$fixtures/deux-verifications.json" \
  --policy "$policy" --approve-policy "$(shasum -a 256 "$policy" | cut -d ' ' -f 1)"
```

Dans un second terminal à la racine du dépôt, affectez à `data` le chemin
affiché. Le [client d’exemple](../crates/argentic-runtime/examples/operate.py)
utilise exclusivement le protocole public de `--connect`.

```sh
data=/chemin/affiché/data
client() {
  python3 crates/argentic-runtime/examples/operate.py \
    --host "$PWD/target/debug/argentic-host" --data "$data" "$@"
}
client start essai-1
client status essai-1
client review essai-1
```

Si la compilation échoue, le client affiche le premier diagnostic bloquant
avec son emplacement. La commande `preflight` donne accès au rapport complet,
qui peut contenir le document et les profils des harnais.

Appuyez sur Entrée sans choisir pour vous détacher. Relancez
`client review essai-1` puis saisissez `continue` et un commentaire éventuel.
Après cinq secondes, acceptez ou refusez la seconde vérification avec
`yes` ou `no`. Le premier choix `cancel` termine directement le chemin.
`client watch essai-1` suit l’activité sans répondre. Pour fermer le serveur
après vos essais, attendez que toutes les exécutions soient terminées, puis
utilisez la commande suivante.

```sh
printf '%s\n' '{"op":"quit","approved":[]}' | "$PWD/target/debug/argentic-host" --connect --data "$data"
```

## Retrouver les exécutions, les décisions et la capacité

Après une déconnexion, réutilisez le même répertoire de données.
Ces commandes consultent l’hôte sans clé de démarrage.

```sh
client runs
client inbox
client capacity
```

`runs` parcourt l’inventaire par pages. Dans `client status essai-1`,
remplacez `essai-1` par la clé affichée après « Démarrage ».
Utilisez `status` pour connaître le verdict du workflow, y compris si
`runs` signale une interruption enregistrée ou un arrêt en quarantaine.
Les enregistrements indisponibles sont comptés séparément. Si des
démarrages ont eu lieu pendant la lecture, relancez `runs`.

`inbox` réunit les décisions ouvertes de toutes les exécutions sans
afficher leur contenu ni envoyer de réponse. Le client les trie par
échéance croissante, même quand la date dépasse la plage d’affichage
en UTC. Les demandes sans délai viennent en dernier. Une pause laisse
courir le délai. Seul l’hôte confirme l’expiration.

Les demandes indisponibles sont comptées à part. Si la liste change
pendant la lecture, le client recommence, dans la limite de trois essais.
Le retrait d’une autorisation en cours de pause peut brièvement la rendre
indisponible. Une fois l’annulation confirmée, elle disparaît de la liste.

Pour examiner une seule décision, remplacez `essai-1` par la clé affichée
après « Démarrage » et `ID` par la valeur de « demande » sur la même ligne
de `client inbox`. Reprenez les valeurs exactes, sans les guillemets JSON.

```sh
client review essai-1 --decision-id ID
```

Ajoutez `--all-requests` pour les [demandes des agents](#examiner-les-demandes-dun-agent)
(plans, autorisations d’action et questions MCP). Le client libère la
connexion pendant la saisie et vérifie de nouveau la demande avant
l’envoi. Si elle est absente, close, ambiguë ou modifiée, le client
quitte sans répondre ni proposer une autre décision.

Après le dépôt, le client quitte sans attendre le verdict. Vérifiez la
suite avec `client status essai-1` ou `client watch essai-1`. Sans
`--decision-id`, `review` continue de proposer les décisions au fil de
l’exécution.

Dans une [jonction à quorum](agsdl-070.md), deux réponses concurrentes
peuvent obtenir chacune un reçu avant que le moteur arrête une branche.
Le reçu confirme le dépôt. Consultez le statut de la demande pour savoir
si le workflow a consommé la réponse ou annulé la demande.

`capacity` indique les places disponibles à cet instant et signale
si l’hôte est en cours d’arrêt. La ligne « Global » donne les réservations
d’agents, dont celles qui attendent une confirmation d’arrêt physique,
et les départs en attente. Les lignes par exécution reprennent le
`systemStartId` de `runs`. Un agent peut compter dans plusieurs groupes.
Le délai restant d’un groupe est affiché en millisecondes. Le plafond
de travaux par exécution inclut aussi les appels et les approbations.
Cet [instantané local](scheduling.md#lire-la-capacité) ne réserve aucune place.

## Piloter une exécution

`status` affiche l’état courant puis quitte le client. Il ne soumet aucune
réponse et ne suit pas les changements. `watch` reste en observation.
Pour essayer les commandes suivantes, gardez le serveur précédent ouvert.

```sh
client start essai-2
client pause essai-2 --operation-id essai-2-pause-1
client status essai-2
client resume essai-2 --operation-id essai-2-reprise-1
client stop essai-2 --operation-id essai-2-arret
client watch essai-2
```

Le deuxième argument identifie le démarrage. Chaque nouvelle commande
de contrôle possède sa propre clé `--operation-id`. Si la connexion se
coupe, répétez la même commande avec la même clé. Le reçu décrit la
commande enregistrée. Consultez `status` pour savoir si elle a pris effet.
Une pause déjà suivie d’une reprise ne sera pas rejouée une seconde fois.
Après réouverture, certains contrôles exigent encore un superviseur actif.

**Un arrêt porte sur toute l’exécution.** Attribuez à chaque arrêt une
clé unique dans tout le répertoire de données, y compris après réouverture.
L’état `requested` indique l’enregistrement de la demande. Attendez la
confirmation dans `watch`. En cas de fin physique incertaine, consultez
la [procédure de l’hôte](../crates/argentic-runtime/HOST.md#commands).

Pour interrompre uniquement un agent, copiez dans `--activation-id`
l’identifiant complet affiché par [`sessions`](#consulter-les-agents-et-leurs-résultats).
Avec cette option, `pause` envoie `interruptWork` et `resume` envoie
`resumeWork`. Attendez l’état
« suspendu » avant de reprendre. Les pauses nécessitent AgSDL 0.4.0
ou une édition ultérieure prise en charge et des harnais compatibles.
Claude Code, OpenCode et les exécutions avec serveurs MCP ne prennent pas
en charge cette commande. Voir les [limites des contrôles](../crates/argentic-runtime/HOST.md#operator-controls-for-agsdl-040).

Pour passer un message d’entrée, fournissez le JSON AgSDL en UTF-8.
L’hôte conserve le texte exact, y compris les espaces et les fins de ligne.
Un nouvel envoi de fichier avec la même clé de démarrage doit reproduire
ce texte à l’identique. Pour consulter une exécution, seul son identifiant
est nécessaire.

Pour un démarrage avec entrée, le client donne la même valeur à
`requestId` et à `deliveryId`. Si un
autre client a utilisé deux identifiants distincts, renvoyez sa commande
JSONL d’origine pour vérifier le message. Pendant l’arrêt de l’hôte,
utilisez `status` ou `start` sans option d’entrée pour relire le reçu existant.

```sh
printf '%s\n' '{"resources":{"dossier":{"value":{"ville":"Lyon"}}}}' > "$data/entree-3.json"
client start essai-3 --entry-file "$data/entree-3.json"
client review essai-3
```

## Envoyer un message à un agent

Pour un document AgSDL **sans graphe** (champ `flow` absent), utilisez
`start --no-entry`. L’exécution attend son premier message. Vous pouvez
l’arrêter avec `stop` avant tout envoi. Cet exemple suppose que le serveur
dispose d’un agent nommé `worker` et d’un fournisseur autorisé à traiter
la consigne. Les appels au modèle peuvent être facturés.

```sh
printf '%s\n' '{"prompt":"Résume les consignes en une phrase."}' > "$data/consigne.json"
client start atelier-1 --no-entry
client deliver atelier-1 --agent worker --instance dossier-1 --mode queue \
  --operation-id consigne-1 --message-file "$data/consigne.json"
client delivery atelier-1 --operation-id consigne-1
client sessions atelier-1
client watch atelier-1
```

Le premier identifiant désigne une exécution existante. `deliver` ne la
crée jamais. `--no-entry` et `--entry-file` s’excluent. Si vous répétez
`start` avec l’une de ces options, l’hôte revérifie le démarrage initial.
Une fois le dernier travail terminé, le document sans graphe peut déjà
avoir son verdict. Envoyez les messages suivants avant cette clôture.

- Sans `--instance`, la cible est l’instance partagée de cet agent. Dans
  un document sans graphe, un nom inédit crée une instance distincte. Un
  nom comporte 1 à 64 lettres ASCII, chiffres, tirets ou tirets bas. La
  valeur `new` est réservée. Pour un travail isolé suspendu, utilisez
  `resume` avec `--activation-id`.
- `queue` crée un travail dans l’ordre d’arrivée. `steer` tente de joindre
  le travail en cours sur les [harnais compatibles](harness-sessions.md).
  Avec un graphe en AgSDL 0.4.0 ou ultérieur, ciblez exactement l’agent et
  l’instance suspendus. **Ces deux modes lèvent la suspension individuelle**
  une fois celle-ci confirmée. Une pause globale exige toujours `resume`.
- Chaque nouveau message exige une clé `--operation-id` distincte
  (128 octets maximum). La limite du message JSON UTF-8 est de 1 000 000
  octets, sous réserve des [limites de la file](scheduling.md).

### Retrouver une remise après une coupure

Si vous perdez la réponse de `deliver`, consultez d’abord la remise avec
**`delivery`**. Utilisez l’identifiant du démarrage et la clé de l’envoi.
Le client interroge `lookupDelivery` une seule fois, sans lire le fichier,
afficher le message ni le renvoyer.

```sh
client delivery atelier-1 --operation-id consigne-1
```

Pour retrouver un envoi d’un autre client, `delivery` accepte toute clé
de 1 à 128 octets UTF-8. Utilisez des guillemets pour conserver les espaces,
par exemple `--operation-id "  "` pour deux espaces. Les envois et les
commandes de contrôle exigent au moins un caractère non blanc.

Le reçu donne la révision à laquelle l’hôte a accepté la commande
(`acceptedRevision`). La révision consultée (`revision`) peut être plus
récente. Copiez l’identifiant de la ligne `Activation` pour examiner sa
[`session`](#consulter-les-agents-et-leurs-résultats). Pour plusieurs
messages, `sessions` affiche les remises par identifiant. Le champ
`sequence` indique l’ordre des activations.

« Aucun reçu » signifie qu’à la révision lue, aucune acceptation n’est
enregistrée pour cette clé. Tant que l’exécution reste active, une commande
en cours peut encore aboutir. Une livraison ne lève pas la pause globale
(`paused`). Une attestation d’arrêt par un opérateur (`stopAttested`)
ne confirme pas la remise du message. L’incertitude sur la fin physique
du travail (`terminationUncertain`) peut subsister après cette attestation.

Si vous répétez volontairement `deliver`, conservez la même clé, la même
cible, le même mode et le fichier exact, espaces, nombres et fins de ligne
compris. Cette commande peut déclencher l’envoi si la première tentative
avait échoué avant l’enregistrement.

En AgSDL 0.4.0 et ultérieur, `delivered` indique la remise à l’exécuteur ou
la confirmation du guidage. Dans les journaux AgSDL 0.3.0, `delivered`
peut apparaître dès l’ordre de démarrage, avant l’admission du travail
par l’hôte (`admitted`). L’admission ne garantit pas qu’une requête a
atteint le fournisseur. Le statut `consumed` indique que le travail a
produit un résultat ou que le guidage a été confirmé. Ce résultat peut
être un échec. Vérifiez le verdict avant de conclure à un succès.

Pour `steer`, `targetActivationId` indique le travail visé et
`steeredInto` celui qui a confirmé la réception. Un retour en file
(`fallback`) peut conduire à un travail distinct. Si `steerFailure`
indique `STEER_UNCERTAIN`, ne renvoyez pas le message sous une nouvelle clé.
Voir les [règles de livraison](../crates/argentic-runtime/HOST.md#agsdl-040-delivery-and-cancellation).

## Lancer la revue avec trois harnais

Utilisez un **autre répertoire de données privé**. Installez le
[profil Codex qualifié](../crates/argentic-runtime/HOST.md#build-and-open) et
effectuez la connexion privée pour ce répertoire. Vérifiez les
[profils Claude Code et OpenCode](../crates/argentic-runtime/HOST.md#claude-code-and-opencode).
Celui de Claude Code lit `ANTHROPIC_API_KEY` et contacte Anthropic. Celui
d’OpenCode attend le modèle `coder` sur `http://127.0.0.1:8000/v1`. Adaptez
des copies privées si nécessaire. Des appels peuvent être facturés.

Placez uniquement les fichiers que les trois fournisseurs peuvent consulter
dans un espace de travail distinct. Par exemple, depuis le premier terminal,
exportez les sources Rust du dernier commit dans un répertoire neuf.
Remplacez le chemin de `data` par celui du profil Codex préparé plus haut.
Sur Linux ARM64, le profil en lecture seule de Codex 0.171.0 et 0.180.0
exige que les données et l’espace de travail restent hors de `/tmp`.

```sh
data=/chemin/privé/revue
workspace=$(mktemp -d "$HOME/argentic-revue.XXXXXX")
git archive HEAD README.md crates/argentic-core/src crates/argentic-runtime/src \
  | tar -xf - -C "$workspace"
"$host" --serve --stop-on-exit --data "$data" --workspace "$workspace" \
  --source "$fixtures/revue-en-trois-versions.json" \
  --policy "$policy" --approve-policy "$(shasum -a 256 "$policy" | cut -d ' ' -f 1)" \
  --codex --claude-code-config "$fixtures/claude-code.json" \
  --opencode-config "$fixtures/opencode.json"
```

Dans le second terminal, mettez à jour `data` avant de réutiliser la
fonction `client`.

```sh
data=/chemin/privé/revue
client start revue-1
client review revue-1
```

- `reviser` renvoie à l’auteur la proposition, les deux avis et le
  commentaire. Cette option disparaît après la deuxième révision.
- `accepter` termine la revue avec accord.
- `clore` termine la revue sans accord.

**Le verdict technique `succeeded` peut correspondre à un refus.**
Pour connaître le choix, lisez la résolution acceptée de la demande humaine.
Le client décode `flowJson` et affiche
`state.resolution.answer.answer.choice`. Un arrêt peut laisser
`resolution.answer` à `null`. Le bilan distingue une échéance dépassée,
une décision annulée et un choix accepté. Un reçu de dépôt seul ne vaut
pas décision.

## Consulter les agents et leurs résultats

`sessions` liste toutes les activations d’agents, y compris les travaux
en file et les tours terminés. La liste peut dépasser 100 éléments.
Le client parcourt les pages d’une même révision avant de les afficher.
Si les activations changent à chaque tentative, relancez la commande.

```sh
client sessions revue-1
client usage revue-1
```

Choisissez une activation d’après son agent et son étape. Exécutez les
deux lignes suivantes. Collez après l’invite la valeur qui suit
`Activation`, guillemets internes compris, puis appuyez sur Entrée.

```sh
printf 'Identifiant d’activation > '
IFS= read -r activation
```

Si un identifiant contient un caractère non imprimable, le client le
signale par `Activation (chaîne JSON)`. Décodez alors la chaîne JSON avant
de la passer en argument.

```sh
client session revue-1 --activation-id "$activation"
client response revue-1 --activation-id "$activation"
```

`session` affiche le harnais et le modèle capturés, l’admission, l’état de
l’instance et la disponibilité du résultat. Seule la commande `response`
affiche le [tour accepté](harness-sessions.md#récupérer-la-réponse-acceptée).
Ce contenu peut être privé. Une réponse acceptée avec `Texte null` indique
un tour silencieux qui peut avoir produit des résultats nommés. Le message
« Aucune réponse acceptée » peut aussi correspondre à un travail en cours,
annulé ou en échec.

`usage` affiche le total puis trois ventilations des mêmes admissions, par
harnais, agent et modèle. Ne les additionnez pas. Les nombres de jetons
et le coût déclaré en milliardièmes de dollar conservent chacun leur
[couverture](usage.md#interpréter-la-couverture). Une valeur `partial`
est un sous-total. Une mesure `unknown` ne permet pas de conclure à zéro.
Ces quatre commandes restent en lecture seule après la fin de l’exécution
et après réouverture de l’hôte.

## Examiner les demandes d’un agent

`watch` signale aussi les plans, les autorisations d’action et les questions
MCP sans jamais demander de réponse. Par défaut, `review` propose uniquement
les choix déclarés dans le workflow. Pour examiner aussi les demandes des
agents, relancez le client avec l’option explicite `--all-requests`.

```sh
client review revue-1 --all-requests
```

Avant chaque choix, y compris pour les approbations du workflow, vérifiez
l’étape concernée, l’agent éventuel, l’identifiant de la demande et sa
révision. Deux branches peuvent afficher le même titre. Pour une étape
répétée par `each`, le client affiche aussi l’indice disponible le plus
proche. Si l’étape est inconnue, il affiche l’identifiant du travail. Pour une demande
d’agent, il précise aussi l’heure d’ouverture en UTC. Lisez le contenu
complet avant de saisir l’un des choix proposés.

- Pour un **plan**, saisissez `approuver` ou `refuser`. Un refus avec
  commentaire peut demander une révision. Laissez le commentaire vide
  pour refuser le plan sans demander de modification.
- Pour une **action**, lisez la requête JSON, notamment la méthode et les
  paramètres, puis saisissez `autoriser` ou `refuser`. L’hôte contrôle
  encore la politique et la validité de la demande.
- Pour une **question MCP**, vérifiez le contrat affiché. Le client accepte
  un seul champ texte public. Choisissez `répondre`, saisissez le texte,
  puis confirmez par `envoyer`. L’hôte conserve la réponse et la destine
  à l’outil. **Ne saisissez aucun secret.** Le client filtre les champs
  privés reconnaissables, mais seul l’opérateur peut juger la sensibilité
  du texte demandé. Les choix `refuser` et `annuler` transmettent
  respectivement `decline` et `cancel` à MCP.

Appuyez sur Entrée au moment du choix ou de la confirmation pour quitter
sans rien envoyer. Le client refuse les contenus illisibles et les contrats
incompatibles. Cette option ne modifie ni les droits de l’agent ni les capacités de son
harnais. Les [questions MCP d’un agent](../crates/argentic-runtime/HOST.md#remote-endpoints-and-codex-equipment)
nécessitent notamment l’activation explicite de `with_agent_mcp_questions`
par l’hôte embarqué.

## Reprendre l’observation

`status`, `watch` et `review` retrouvent le démarrage par son `requestId`
avec `lookupRun`, même après un redémarrage du serveur. Cette recherche
directe évite de parcourir les pages de l’inventaire. Si le serveur
déjà lancé ne connaît pas `lookupRun`, le client parcourt ces pages.
Ces commandes ne créent jamais d’exécution. `start` réutilise aussi une exécution
existante pour cette clé. Pour une nouvelle revue, choisissez une clé neuve.
Le client relit un instantané cohérent par `changes`, attend les changements
par `subscribe` et renouvelle sa vue après une notification pertinente.

Si une clé ne correspond plus au reçu enregistré, l’hôte refuse la
recherche avec `CORRELATION`. Ne relancez pas le travail sous une autre
clé. Préservez le répertoire de données et consultez les exécutions
encore disponibles. Dans les réponses paginées, `unavailableRuns`
compte les enregistrements écartés sur la page courante.

Le client nomme les douze premières étapes actives et regroupe les autres
par état. Un agent en attente d’admission peut déjà avoir la phase
`running`. Pour savoir si l’hôte a confié le travail à l’exécuteur, le
client consulte au plus une page de `usage` par actualisation. Si la
révision a changé ou si la page tronquée ne contient pas l’agent,
il indique « admission non vérifiée ». Consultez alors
[`session.admitted`](harness-sessions.md#examiner-une-activation).
L’admission ne garantit pas qu’une requête a atteint le fournisseur.

Une interruption individuelle passe de « suspension en cours » à
« suspendu ». L’opérateur peut alors utiliser `resumeWork`. En cas de
pause globale, `resumeRun` libère les agents suspendus.

Au-delà de 100 éléments dans la projection ou de 64 demandes humaines, le
client parcourt les pages suivantes avec `inspect` et `humans`. Avant de vous
présenter les choix, il vérifie les changements survenus pendant la lecture.
Si l’hôte invalide une page ou signale une modification des étapes ou des
demandes, le client reprend les deux listes depuis un nouvel instantané.
Une forte activité peut donc retarder l’affichage. Le client rassemble
les deux listes en mémoire et inclut les décisions de toutes les pages
dans le bilan final.

Le client libère la connexion pendant votre réflexion. Une demande peut
expirer ou recevoir une autre réponse entre-temps. Le client relit la
demande avant l’envoi et abandonne la réponse si elle a changé. L’hôte
vérifie la révision et arbitre les réponses concurrentes. Le client
ne reporte jamais votre choix sur une nouvelle demande. Le bilan distingue
le dépôt, la résolution acceptée et la remise à son destinataire. Si la
remise est incertaine, ne renvoyez pas la réponse et ne relancez pas l’outil.
Le bilan ne reproduit pas le texte de la réponse MCP.

Pendant une pause, vous pouvez encore répondre aux demandes que l’hôte
maintient ouvertes, notamment aux plans et aux choix du workflow. Une
autorisation d’action peut être retirée pendant la suspension de l’agent.
`watch` signale alors l’annulation de la demande. Il signale aussi les
réponses d’autres clients et leur remise, sans reproduire le texte MCP.
Le client affiche l’échéance des demandes en UTC lorsque
l’horloge est disponible. Un délai trop grand pour être affiché laisse
les choix accessibles. La pause ne repousse pas cette échéance. La
réponse peut être enregistrée immédiatement. Seule une commande explicite
[`resumeRun`](../crates/argentic-runtime/HOST.md#commands) permet au
workflow de poursuivre son chemin. Utilisez `client resume` avec une
nouvelle clé. Les commandes `watch`, `status` et `review` n’envoient jamais
de demande de reprise.

L’hôte vérifie une seule exécution à la fois. Si plusieurs clients demandent
un rejeu au même instant, chacun peut réessayer la lecture cinq fois, avec
des pauses croissantes. Si le créneau reste occupé, le client signale que
le rejeu est indisponible et affiche le verdict enregistré, les décisions
et la consommation. Relancez `watch` pour vérifier le dossier plus tard.
Ces tentatives ne renvoient jamais la réponse humaine.

Après une panne pendant un arrêt, le client signale toute incertitude sur
la fin du travail ou une mise en quarantaine de la récupération. Consultez
[`inspect` et la procédure de récupération](../crates/argentic-runtime/HOST.md#stop-recovery).
Si l’opérateur a attesté la fin du travail avec `resolveStop`, le suivi
s’achève sans verdict AgSDL. Le rejeu du journal ne vérifie pas cette
attestation. Le client ne l’affiche pas et ne l’envoie jamais.

Fermer un client conserve le travail du serveur. Arrêter le serveur avec
Ctrl-C déclenche le retrait des exécutions. Une panne de l’hôte interrompt
cette revue dès lors qu’elle a utilisé les sessions des CLI externes.
Les décisions enregistrées restent consultables. La
[reprise durable](wait-runtime.md) exige un historique que l’hôte sait
vérifier et restaurer. Les compteurs de [consommation](usage.md) dépendent
des mesures effectivement fournies par chaque harnais.
