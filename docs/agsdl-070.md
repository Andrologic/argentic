# AgSDL 0.7.0 dans Argentic

Le marqueur `agsdl-0.7.0` permet de différer la suite d’un chemin dans la
même exécution. Le document ci-dessous propose une seconde vérification une
minute après un premier accord. Le choix `cancel` termine le chemin immédiatement.
La [variante exécutable](../crates/argentic-runtime/examples/fixtures/deux-verifications.json)
utilise un délai de cinq secondes et laisse une heure pour chaque décision.
Suivez le [guide du client](revue-orchestree.md#essayer-les-commandes-sans-modèle)
pour l’essayer sans fournisseur.

```json
{
  "contract": "agsdl-0.7.0",
  "id": "deux-verifications",
  "agents": {},
  "flow": {
    "entry": "premiere",
    "steps": {
      "premiere": {
        "type": "approval",
        "title": "Demander une seconde vérification ?",
        "next": { "continue": "delai", "cancel": [] }
      },
      "delai": { "type": "wait", "durationMs": 60000, "next": "seconde" },
      "seconde": {
        "type": "approval",
        "title": "Confirmer le résultat ?",
        "next": { "yes": [], "no": [] }
      }
    }
  }
}
```

## Préparation et reprise

Pour l’hôte autonome, activer `--resume-after-restart` ou ouvrir
`Host::open_resuming`, puis contrôler le résultat de `preflight`.
Une attente requiert une horloge UTC et une reprise durable du graphe.
Une capacité `wait` absente ou approximative entraîne un refus
`HOST_CAPABILITY` avant tout démarrage.

Le profil autonome prend en charge les approbations, les attentes, les
conversations Argentic partagées ou nommées et les missions Argentic
isolées (`"instance": "new"`). Toutes les instances Argentic d’une même
exécution partagent le plafond d’appels au fournisseur. Les conversations
continues gardent chacune leur historique. Il accepte aussi les adaptateurs
intégrés Codex, Claude Code et OpenCode si **chaque étape externe** déclare
`"instance": "new"`. Plusieurs agents peuvent ainsi collaborer avant et
après une attente. L’hôte vérifie les résultats déjà obtenus et lance
uniquement les nouvelles étapes. Il ne restaure aucune session externe.

Les appels directs et l’import de conversations d’une autre exécution
restent exclus. Une coupure en cours de travail ou
une preuve de fin manquante interrompt l’exécution. Un arrêt explicite
retire les attentes. Consultez les [conditions de reprise](wait-runtime.md)
et les règles générales de l’[hôte](../crates/argentic-runtime/HOST.md).

Une attente ne peut ouvrir un flux ou une composition. La durée est un
entier de 1 à 9 007 199 254 740 991 millisecondes. La route qui entre dans
l’attente ne fournit ni `message` ni `each`. La route `next` est obligatoire
et peut être vide. Un nouvel accès à l’étape compte comme une visite et
démarre son propre délai. La route `onError` peut traiter un dépassement
de `maxVisits`.

Le délai commence quand l’entrée dans l’attente est enregistrée. L’hôte
conserve la date limite absolue, y compris pendant une pause ou un arrêt
imprévu du processus. Le temps hors ligne compte. Au réveil, les sélections
`from`, `path` et `each` lisent toujours la sortie du producteur initial.
Les instructions gardent leur provenance. Une erreur déjà prise en charge
peut ainsi continuer par la route normale d’une attente.

Après une approbation, les sélections lisent la valeur de chaque ressource
intégrée au message. Ainsi, pour une ressource `guide` déclarée avec
`{"value":{"city":"Lyon"}}`, le chemin `["message","resources","guide","city"]`
donne `"Lyon"`. Cette règle vaut pour `from`, `each` et les arguments MCP
`path`, y compris après une attente. Un champ `value` présent dans les données
reste accessible sous ce nom. Le message affiché et retransmis par défaut
conserve la source et son type de média.

La même règle s’applique dès la première approbation. Si le document
déclare `"content":{"catalog":{"value":{"city":"Toulon"}}}`, une entrée
`{"resources":{"guide":{"ref":"catalog"}}}` présente la fiche de Toulon à
la personne. Le sélecteur ci-dessus donne alors `"Toulon"`. Le contenu
d’un champ `value` reste littéral, même s’il contient une clé `ref`. Une
source URI reste une référence jusqu’à sa lecture autorisée par l’hôte.

Pour une entrée 0.7.0 fournie, l’hôte autonome refuse une source mal
formée ou une référence absente dès `preflight` et `start`, avec
`INPUT_INVALID` à `/entry/messageJson`. Le rapport peut indiquer
`shapeValid: true` et `valid: false` quand `unassessed` énumère des
vérifications qui relèvent encore de l’hôte. Le rejeu utilise le catalogue
du plan capturé. Pour redemander le reçu d’un lancement, conserver le texte
original de `messageJson`, y compris les références et les espaces.

Dans une distribution parallèle, le chemin en attente conserve sa place
sous la limite `concurrency`. Une jonction avec `remaining: "stop"` retire
le réveil de la branche annulée. Avec `finish` ou `wait`, la branche peut
terminer ses travaux internes. Avec `wait`, la jonction attend aussi cette
fin avant de poursuivre.

Quand le quorum entraîne l’arrêt d’une branche, ses demandes en attente
quittent `inbox`. Une échéance franchie sur cette branche, y compris
pendant une coupure, laisse les autres branches continuer. Si deux
personnes ont répondu simultanément, les deux reçus peuvent être valides.
Pour savoir quelle décision a pris effet, consultez `humans` et repérez
le statut `consumed`. La demande de la branche arrêtée porte le statut
`cancelled` si la réponse n’a pas été remise. Avant de reprendre, l’hôte
vérifie la preuve d’arrêt du travail concerné.

## Interfaces du cœur

- `flow::reduce_at`, `reduce_owned_at` et `reduce_owned_detached_at` reçoivent
  les millisecondes UTC de la transaction. L’entrée dans une attente sans
  horodatage ou avec une échéance hors limites échoue.
- `FlowState030::waits` associe l’identifiant d’activation à ses deux
  horodatages. `FlowReceipt030::wait_started_at_ms` conserve le temps à
  réutiliser lors du rejeu d’une admission. Ces champs sont omis en
  l’absence d’attente ou d’admission, respectivement.
- `FlowEventKind030::Wake` porte l’identité de l’activation et l’heure
  observée par l’hôte. Le réducteur refuse un réveil anticipé ou révoqué.
  Le rejeu d’un événement déjà accepté ne réémet aucun effet.
- `accept_launch_input` valide une valeur JSON de lancement explicite.
  Une valeur `null` est fournie. `accept_run_input` lit le message d’entrée
  capturé par l’hôte. Si `flow.input` est absent, une ressource ordinaire
  nommée `input` reste disponible en 0.5.0 et 0.7.0.

## Échange et vérification

Un projet 0.7.0 utilise `agsdl-project-2` et s’exporte en `agsdl-archive-2`.
L’archive contient les déclarations. Les activations et les échéances
appartiennent aux données locales de l’hôte.

`validate_portable_document_json` applique les contraintes publiées.
Pour les anciens documents 0.5.0, `validate_document_json` et le
compilateur de l’hôte acceptent toujours l’extension privée
`mcp.requestSecret`. Le lecteur portable la refuse. Le contrat 0.7.0 la
refuse dans les deux modes. Les marqueurs 0.3.0, 0.4.0, 0.5.0 et le
prototype d’entrée gardent leurs schémas propres.

Le [lecteur officiel v0.7.0](https://github.com/Andrologic/AgSDL/tree/d6f2f699aa857552b6022527ce7b6e072f37490b)
fournit le schéma et les corpus. La suite Rust contient les 43 cas statiques
0.7.0, les 44 cas supplémentaires et les 8 scénarios d’entrée de la suite
0.5.0, ainsi que les corpus historiques. Depuis la racine du dépôt, exécuter
les tests avec les commandes suivantes.

```sh
cargo test --locked --manifest-path crates/argentic-core/Cargo.toml --all-targets
cargo test --locked --manifest-path crates/argentic-runtime/Cargo.toml --lib source::
```
