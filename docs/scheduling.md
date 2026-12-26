# Réguler les admissions d’agents entre exécutions

Les superviseurs qui partagent un même `HostContext` réservent les places
d’agent dans une file commune. Par défaut, aucun plafond d’agent ne s’ajoute
aux limites existantes. La configuration appartient à l’hôte. Un document
AgSDL ne peut ni l’augmenter ni la désactiver.

## Partager une capacité

Passez le fichier JSON avec `argentic-host --limits limites.json`, en
complément des options habituelles de démarrage. La commande
`argentic-host --limits-schema` affiche le schéma accepté.

Cet exemple autorise huit agents au total et trois agents Codex. Claude Code
et OpenCode se partagent ici deux places. Une seule des deux peut servir au
modèle `local/large` sur OpenCode.

```json
{
  "agents": {
    "global": 8,
    "harnesses": { "codex": 3 },
    "groups": {
      "equipe": {
        "limit": 2,
        "harnesses": ["claude-code", "opencode"],
        "retryCooldownMs": 1500
      },
      "calcul-local": {
        "limit": 1,
        "harnesses": ["opencode"],
        "models": ["local/large"]
      }
    }
  }
}
```

En Rust, passez la politique complète à `Host::with_limits`. Pour configurer
uniquement les agents, désérialisez l’objet intérieur `agents` en
`argentic_runtime::host::AgentLimits` et appelez `Host::with_agent_limits`
avant le premier démarrage. En cas de reprise, installez les limites dans
la fonction de configuration de `Host::open_resuming`, avant le rattachement
des superviseurs. Les clones du contexte partagent les mêmes compteurs.

Écrivez chaque plafond et le délai `retryCooldownMs` en chiffres entiers,
sans décimales ni exposant.
La valeur doit être strictement positive. Un plafond omis laisse
ce niveau libre. Un groupe doit citer au moins un harnais. Les noms des
harnais et des modèles correspondent exactement aux valeurs du plan figé
au démarrage. Un filtre `models` vide ou absent couvre tous les modèles des
harnais sélectionnés. Les limites s’appliquent simultanément à tous les
groupes correspondants.

Un nom de groupe est une étiquette locale qui figure dans les rapports.
Choisissez un libellé public comme `equipe`. N’y placez jamais d’adresse
de compte, de clé ni de jeton. L’hôte ne consulte aucun fournisseur pour
déduire les comptes partagés. Deux processus qui utilisent le même compte
disposent de files indépendantes.

## Ralentir les départs après un nouvel essai

Le délai facultatif `retryCooldownMs` s’applique aux nouvelles réservations
du groupe. Dans cet exemple, si OpenCode signale une nouvelle tentative,
les prochains agents de l’équipe, y compris ceux de Claude Code, attendent
au moins 1,5 seconde à partir de ce signal. Le travail déjà réservé continue.
La temporisation ne consomme aucune place. Les groupes indépendants, les
décisions humaines et les arrêts restent disponibles.

Chaque signal renouvelle le délai. Si plusieurs groupes couvrent le même
agent, il attend la fin de tous les délais applicables. Le superviseur
réexamine automatiquement la file à l’échéance. Un client peut donc se
déconnecter. Le délai utilise l’horloge monotone du processus et disparaît
au redémarrage. Pour le désactiver, omettez la propriété. Les valeurs
admises vont de 1 à 4 294 967 295 millisecondes.

| Harnais | Signal retenu pour le travail en cours |
|---|---|
| Argentic | Le transport HTTP du modèle principal entre en attente avant de réessayer. Cela inclut les délégations et les revues qui utilisent ce même modèle. Les ajustements d’options incompatibles et les tentatives d’un autre modèle de revue sont exclus. |
| Codex | Une erreur du fil et du tour actifs porte `willRetry: true`. |
| Claude Code | La session initialisée signale une nouvelle tentative par `system/api_retry`. |
| OpenCode | La session et l’étape actives correspondent à l’événement `retry`. |

Ce signal peut indiquer une surcharge ou une interruption de transport.
Il ne prouve pas l’épuisement d’un quota. L’hôte applique uniquement le
délai choisi par l’opérateur. Il ne déduit rien des messages du modèle
et il ne lance aucun appel de remplacement.

## Comprendre l’ordre de passage

Une exécution garde un seul tour dans la file, quel que soit le nombre de
branches ouvertes. À chaque tour, le superviseur prend le premier départ
admissible dans l’ordre du journal. Un départ qui attend une place reste
dans la file SQLite avec son identité et son instance d’origine. Un autre
harnais disponible peut passer. Si une branche indépendante démarre
entre-temps, chaque branche qui attendait avant elle conserve son
ancienneté, même si la place attendue se libère pendant la préparation
de l’autre branche.
Le superviseur conserve également les messages adressés à une instance
dont le départ attend encore.

Quand deux groupes se recouvrent, leurs places peuvent se libérer en
alternance. Si le premier départ attend déjà les deux groupes, la file
peut protéger temporairement la dernière place libérée dans l’un des
groupes jusqu’à la libération de l’autre. Les travaux qui utilisent des
ressources indépendantes continuent de progresser.

Cette priorité suppose qu’une place de travail est disponible dans
l’exécution elle-même. Quand toutes ses places sont occupées, l’hôte
rend les ressources partagées aux autres exécutions. Une branche peut
donc attendre plus longtemps si ses deux groupes ne se libèrent que
pendant l’activité d’une autre branche qui occupe sa seule place locale.

Les appels, les approbations humaines, l’horloge et les commandes de
contrôle ne consomment aucune place d’agent. Le plafond de travaux par
exécution, lorsqu’il existe, reste commun aux agents, aux appels et aux
approbations. Les limites de démarrages simultanés et d’exécutions actives
continuent elles aussi de s’appliquer.

## Lire la capacité

Dans le [client de pilotage](revue-orchestree.md#retrouver-les-exécutions-les-décisions-et-la-capacité),
`client capacity` affiche les places disponibles et les files d’attente.
`client inbox` rassemble séparément les décisions qui attendent une personne.

Envoyez cette commande JSON à l’hôte en cours d’exécution.

```jsonl
{"op":"capacity"}
```

`Host::agent_capacity()` renvoie un instantané en mémoire. Le même rapport
figure dans le champ `agents` de `Host::capacity()` et dans
`result.agents` de la réponse JSON. Le niveau `global`
couvre tous les agents. Les tables `harnesses`, `groups` et `runs`
détaillent les compteurs par harnais, par groupe et par identifiant local
d’exécution (`systemStartId`). Une exécution sans réservation ni attente
disparaît du rapport.

| Champ | Interprétation |
|---|---|
| `limit` | Plafond configuré ou `null`. Pour une exécution, ce plafond inclut aussi les appels et les approbations. |
| `active` | Places réservées, y compris pendant la préparation, le travail physique et le nettoyage. |
| `waiting` | Départs d’agents en attente observés au dernier passage de leur superviseur. |
| `uncertain` | Part de `active` dont l’arrêt physique reste incertain. |
| `cooldownRemainingMs` | Délai restant, arrondi à la milliseconde supérieure. Présent uniquement pour un groupe temporairement retardé. |

Quand `capacity.shutdownStarted` vaut `true`, l’hôte refuse tout nouveau
démarrage. Les champs `availableStartSlots` et `availableRunSlots` valent
alors zéro, y compris si aucun plafond n’est configuré. Le message d’accueil
d’une nouvelle connexion contient aussi `shutdownStarted: true`. On peut
toujours consulter les exécutions et suivre la fin des nettoyages.

Les compteurs de groupes peuvent se recouper. Utilisez `global` pour le
total. La lecture ne garantit aucune place pour le prochain démarrage.
Une attente AgSDL, un travail en pause avant admission ou une branche
encore inaccessible ne constituent pas une demande de place.

Un refus de préparation ou un arrêt avant admission restitue la réservation.
Après admission, la réception du résultat ou de la commande Stop ne suffit
pas. Le superviseur attend la fin physique et celle des nettoyages attachés.
Une terminaison incertaine garde sa place pendant la vie du contexte.
Les compteurs sont locaux au processus. Le redémarrage suit les règles
de reprise et de quarantaine du journal durable.
