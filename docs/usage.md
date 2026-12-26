# Mesurer la consommation d’un workflow AgSDL

La commande `usage` d’`argentic-host` et la méthode Rust
`Host::usage(&query).await` lisent les compteurs conservés dans SQLite,
y compris après redémarrage. La lecture ne lance aucun harnais et ne
contacte aucun fournisseur. Elle ne modifie ni les budgets ni le verdict.

## Lire le rapport

Réutilisez l’objet `query` d’`inspect` avec le `systemStartId` et la
`source` du démarrage. La première lecture peut omettre `snapshotId`.
Les lectures suivantes peuvent réutiliser directement le champ `scope`
du rapport. Un identifiant d’instantané ou une source qui ne correspond
pas au démarrage entraîne une erreur `CORRELATION`.

```jsonl
{"op":"usage","query":{"systemStartId":"run-id","source":{"owner":{"projectId":"project","planId":"plan","branch":"standalone"},"revision":"1","sourceSha256":"empreinte-de-la-source"}}}
```

Le rapport décrit un seul instantané de la base. La révision du moteur
figure dans `revision`. Le journal de consommation peut avancer sans
changement de révision. Après un événement `usage` de `changes` ou de
`subscribe`, relisez le rapport pour actualiser les compteurs.

| Champ | Périmètre |
|---|---|
| `totals` | Toutes les activations d’agents admises, même si les mesures manquent. |
| `byHarness`, `byAgent`, `byModel` | Trois ventilations du même total. Chaque clé provient du plan capturé au démarrage. |
| `activations` | Jusqu’à 100 admissions par page dans l’ordre lexicographique des identifiants d’activation, avec l’agent, le harnais, le modèle, le statut et les mesures. |
| `detailsTruncated` | Vaut `true` tant qu’il reste des détails à lire après cette page. |
| `nextPage` | Curseur à transmettre tel quel dans le champ `continuation` de la commande `usage` suivante. Ce champ est absent sur la dernière page. |

## Lire toutes les admissions

Avec 101 admissions, le premier rapport contient 100 détails et un curseur.
Renvoyez la même commande `usage` avec `continuation` à côté de `query`
pour lire le dernier détail. Chaque page contient les mêmes totaux pour
les 101 admissions. **Concaténez uniquement les listes `activations`.**

En Rust, la méthode `Host::usage` renvoie la première page. Pour recueillir
tous les détails, réutilisez le curseur de chaque réponse.

```rust
let mut page = host.usage(&query).await?;
let mut details = page.activations;
while let Some(next) = page.next_page {
    page = host.usage_page(&query, Some(&next)).await?;
    details.extend(page.activations);
}
```

Le curseur lie la position à l’exécution, à la source, à l’instantané de
démarrage, à la révision du workflow et aux mesures de toutes les admissions.
Il reste valable après réouverture si ces données sont inchangées.
En cas de nouvelle admission ou de mesure tardive, l’hôte renvoie
`CONFLICT` sur `continuation`. Abandonnez les pages déjà lues et repartez
de la première, sans curseur. Pour un workflow très actif, attendez que
ses compteurs se stabilisent avant de parcourir toutes les pages.

La limite des détails correspond à la taille d’une page de projection.
Chaque page relit en flux le journal complet pour vérifier le curseur et
calculer les totaux. Les approbations humaines et les
travaux encore en file n’ont pas d’admission d’agent. Les demandes de
résumé, de revue ou de délégation internes à un harnais sont rattachées au
modèle de l’activation qui les a déclenchées. Le journal ne permet pas
d’identifier séparément le modèle réel de chaque appel interne.

## Interpréter la couverture

Les compteurs sont des chaînes décimales exactes. Chaque entrée de
`metrics` donne une `value` et sa `coverage`. Ces trois exemples
distinguent un zéro déclaré, un sous-total et une mesure inconnue.

```json
{
  "cacheReadTokens": {"value": "0", "coverage": "complete"},
  "inputTokens": {"value": "930", "coverage": "partial"},
  "costNanoUsd": {"value": null, "coverage": "unknown"}
}
```

La couverture s’évalue séparément pour chaque compteur parmi les
activations auxquelles il s’applique. Ainsi, l’absence d’un prix chez
Codex rend un coût global partiel si Claude Code a déclaré un montant.
Les tentatives réseau et le budget propres à Argentic restent évalués sur
les seules activations Argentic.

La couverture décrit ce que le harnais a pu observer. Certains adaptateurs
de fournisseur résument un détail de cache absent par zéro. Une valeur
de cache nulle dans ces flux ne prouve donc pas à elle seule une absence
de mise en cache chez le fournisseur.

Chaque total contient le nombre d’admissions dans `activations` et trois
décomptes disjoints. Le champ `status` du détail reprend les mêmes états.

| État | Interprétation |
|---|---|
| `missing` | Aucune mesure conservée. Cela peut arriver en cours de travail ou sur une ancienne base. |
| `partial` | Le journal comporte un trou, une fin absente ou des jetons d’entrée ou de sortie manquants. |
| `inconsistent` | Une ligne est invalide, étrangère à la tentative admise ou contradictoire. Les valeurs utilisables restent signalées comme partielles. |
| `complete` | Le journal est clos et continu pour les jetons d’entrée et de sortie. Un coût ou un détail facultatif peut encore être inconnu. |

Une erreur d’exécution et une erreur de mesure ont des significations
distinctes. Consultez `inspect` pour le verdict du workflow.

## Éviter les doubles comptes

Les jetons lus ou écrits en cache (`cacheReadTokens`,
`cacheCreationTokens`) sont déjà inclus dans `inputTokens`. Les jetons
de raisonnement (`reasoningTokens`) sont déjà inclus dans `outputTokens`.

| Harnais | Origine des données |
|---|---|
| Argentic | Une ligne `argentic.providerUsage` par flux fournisseur. Le bilan `argentic.workUsage` confirme le budget de travail et les tentatives réseau. |
| Codex | Variations des compteurs cumulés du fil pour le tour courant. Les répétitions sont écartées. Après une lacune, seul le dernier appel attribuable peut être retenu avec une couverture partielle. |
| Claude Code | Jetons du tour et variation du montant cumulé `total_cost_usd` de la session, y compris les tours de correction. |
| OpenCode | Compteurs et montant `cost` de chaque étape terminée et reconnue. Une tentative relancée sans bilan rend la couverture partielle. |

Pour Argentic, `chargedTokens` indique le débit du budget de travail.
Quand un flux déclare sa consommation, son débit doit correspondre à la
somme des jetons d’entrée et de sortie, plafonnée à la valeur maximale
d’un entier non signé de 64 bits. Si ces valeurs se contredisent,
l’hôte écarte la ligne du flux et marque l’activation `inconsistent`.
Les mesures des autres flux et les compteurs confirmés par le bilan
restent disponibles avec une couverture partielle.
Si le fournisseur ne donne pas sa consommation, le débit peut comporter
une estimation. Les compteurs de jetons déclarés restent alors incomplets.
Le bilan final est utilisé une seule fois après contrôle des appels
conservés. Un trou peut laisser le bilan exploitable sans permettre de
reconstituer les appels perdus. En l’absence du bilan, le débit connu des
appels reste partiel. Les totaux cumulés du workflow tels que
`runChargedTokens` ne sont jamais additionnés.

Les trois harnais externes conservent une ligne `harness.workUsage` par
tentative. `costNanoUsd` additionne uniquement les montants déclarés par
les harnais. Chaque montant en dollars est arrondi au milliardième de
dollar le plus proche, avec arrondi supérieur à mi-chemin. Par exemple,
`"1250000"` représente 0,00125 USD. Aucun tarif n’est appliqué par
Argentic. Ces mesures ne garantissent pas le montant facturé. Le coût
reste inconnu pour Argentic et Codex.

Claude Code et OpenCode peuvent remplacer un compteur principal absent
par zéro. Pour ces deux harnais, si toutes les observations d’entrée ou
de sortie d’une activation valent zéro, ce compteur reste inconnu.
Les autres mesures sont conservées. Si une seule étape présente cette
lacune, le sous-total connu garde une couverture partielle. Cette règle
prudente s’applique aussi à un tour réellement silencieux.
Une mesure intermédiaire de Claude Code peut signaler une lacune dans
le bilan global. Ces mesures ne sont jamais ajoutées une seconde fois.
Pour Codex, une estimation locale de la taille du contexte ne constitue
pas une observation de la consommation du modèle. En cas de pause ou
d’arrêt, l’hôte retient aussi les compteurs du tour en cours reçus pendant
l’interruption, jusqu’à la fin du tour ou à l’expiration du délai d’arrêt.
La reprise utilise le dernier total connu du fil pour calculer la différence.
OpenCode peut aussi produire un coût nul en l’absence de tarif connu.
Argentic traite ce montant comme inconnu. Pour Claude Code, une lacune
ou une baisse du montant cumulé impose de retrouver une référence avant
de calculer une nouvelle différence. Pour les deux harnais, un résultat
d’échec reconnu peut contribuer à un sous-total sans valider la réponse.

## Lire les temps et les tentatives

- `samples` compte les flux fournisseur d’Argentic ou les observations
  traitées par le harnais externe. Ces unités diffèrent selon le harnais.
- `wireAttempts` compte les tentatives réseau d’Argentic, reprises
  comprises. `retries` en isole les reprises au sein de chaque flux.
- `providerLatencyMs` additionne les durées des flux fournisseur d’Argentic.
- `elapsedMs` additionne les durées mesurées par l’hôte pendant
  l’exécution des harnais externes.

Des activations et des appels peuvent s’exécuter en parallèle. La somme
de leurs durées peut dépasser la durée écoulée du workflow.
Lors d’un arrêt, l’hôte laisse jusqu’à 100 ms à l’écriture finale d’un
harnais externe. Si la base reste occupée, la mesure peut manquer.
Le rapport exclut les messages, les arguments d’outils, les réponses et
les identifiants externes de tentative ou de conversation.
