# Exploiter les attentes AgSDL dans Argentic

Le [guide AgSDL 0.7.0](agsdl-070.md) donne un document de départ. Pour
l’exécuter avec `argentic-host`, activez `--resume-after-restart` dès la
première ouverture. En Rust, utilisez `Host::open_resuming`. Conservez le
même répertoire privé, le même document, le même espace de travail et la
même politique approuvée lors de la réouverture.

Le contrôle préalable (`preflight`) renvoie `HOST_CAPABILITY` si l’hôte ne
peut pas restaurer le graphe ou représenter les échéances. Le profil
autonome sait reprendre les approbations et les conversations Argentic
partagées ou nommées. Il refuse les appels directs et les conversations
importées d’une autre exécution. Les paramètres
d’agent des compositions sont résolus à chaque appel. Plusieurs appels
peuvent donc partager une même conversation
si leurs liaisons et leurs sélecteurs d’instance désignent le même agent et
la même instance à la compilation et à la reprise.

## Conserver le budget de plusieurs missions Argentic

Chaque conversation continue reprend son dernier historique vérifié. Deux
instances nommées du même agent peuvent terminer dans un ordre différent
de leur démarrage. Chacune retrouve ses propres tours. Avec
`"instance": "new"`, la mission est isolée et ne fournit aucun historique
à une autre instance. Le graphe peut toujours transmettre sa sortie.

Toutes les missions Argentic de l’exécution partagent le même plafond
`maxRunProviderRequests`. Si le plan résolu emploie plusieurs conversations
ou une instance isolée, l’hôte enregistre un reçu privé par mission réussie
sous le verrou d’écriture. L’ordre de ces reçus détermine le dernier solde.
Une réservation active peut empêcher de lire un solde intermédiaire.
Le dernier reçu doit porter le solde disponible et le cumul des jetons
débités. L’hôte vérifie sa correspondance avec les admissions et les fins
physiques avant de restaurer le budget une seule fois.

Par exemple, deux missions parallèles consommant chacune un appel sous
un plafond de deux ne laissent aucun appel après une coupure. Rouvrir
l’hôte une deuxième fois ne renouvelle pas ce plafond. Un reçu manquant,
un solde final indisponible ou une configuration Argentic différente
interrompt la reprise. Les compteurs de [consommation](usage.md) servent
à l’observation. Le budget provient des reçus privés. Pour une seule
conversation continue, l’hôte conserve le format antérieur qui associe
directement le budget au dernier historique.

L’hôte contrôle aussi les données d’accès au fournisseur avant de restaurer
un historique. Si les missions terminées étaient toutes isolées, il n’y a
aucun historique à transmettre. Les données d’accès sont alors vérifiées
lors de la prochaine mission. Son démarrage peut échouer même si l’hôte
a pu reprendre le graphe.

## Utiliser plusieurs harnais

Avec AgSDL 0.7.0, un graphe comportant une attente peut utiliser plusieurs
agents Codex, Claude Code ou OpenCode. Déclarez `"instance": "new"` sur
chaque étape de ces agents, y compris dans les compositions. Par exemple,
`{"type":"agent","agent":"auteur","instance":"new","next":"delai"}`
crée une instance pour cette seule mission. Transmettez le résultat à
l’étape suivante par le graphe. Les sessions externes partagées ou nommées
ne sont pas restaurables. Les missions Argentic peuvent coexister avec ces
agents externes.

Utilisez les adaptateurs intégrés et les mêmes options d’autorisation
à chaque ouverture. Dans le SDK, Codex provient de
`HarnessRegistry030::with_codex`, les profils Claude Code et OpenCode
de `Host::with_cli` et le harnais Argentic de `Host::with_argentic`.
L’inscription d’une extension par `HarnessRegistry030::register` ne confère
pas ce droit de reprise, même si les noms et capacités annoncés coïncident.

Avant le transfert, l’hôte vérifie le profil local, la version capturée
et l’empreinte de l’exécutable. Il contrôle les permissions de chaque
mission, son résultat validé, la fin de ses descendants, les preuves des
routes empruntées, les horloges et les décisions humaines. L’hôte refuse
la reprise si un travail externe reste actif, si une preuve est incomplète
ou si le résultat d’un effet est incertain.

Une coupure peut survenir entre la fin physique d’une mission et la
préparation de sa route. Pour une instance isolée comme pour une
conversation Argentic, l’hôte peut terminer ce calcul local si le reçu
désigne cette opération précise, si elle est encore en file et si aucune
lecture de contenu n’a commencé. Cette règle couvre aussi la sortie de
compositions imbriquées et les résultats différés par une pause.

Au réveil, la sortie provient toujours de la mission qui a alimenté
l’attente. L’hôte vérifie les attestations des routes en file et des
routes déjà empruntées, même si la conversation a avancé depuis ou si
plusieurs redémarrages ont eu lieu. Il ne soumet pas la mission une
seconde fois.

Pour chaque édition, l’hôte reconstitue les approbations à partir du
plan et du message d’origine. Il vérifie le titre, la description, les
choix, l’étape, l’échéance et le travail, y compris pour les décisions
passées. L’événement d’ouverture lie la demande à sa visite. L’événement
de réponse lie le reçu à cette demande et à la réponse déposée.
En cas de désaccord, l’hôte refuse la reprise. Une décision dont la
preuve est incohérente porte le statut `unavailable` et son contenu reste
masqué. Une approbation d’entrée encore en file doit être restée sans
remise.

L’hôte peut terminer le dernier calcul de l’horloge lors de l’ouverture
d’une demande ou de l’enregistrement d’une réponse. La réservation doit
correspondre exactement à cette demande et, pour une réponse, au reçu
de la personne. Une décision déjà enregistrée peut être remise une seule
fois tant que sa livraison reste en attente (`pending`). Si le processus
a déjà réservé la livraison (`reserved`), la reprise est refusée.

La réouverture ne lance aucune commande de fournisseur et ne reproduit
aucune mission terminée. Pour Codex, l’hôte conserve une empreinte privée
de chaque conversation et vérifie son lien avec la mission. Une nouvelle
instance doit obtenir un identifiant distinct. Claude Code et OpenCode
isolent chaque instance dans son propre répertoire. Les données
d’authentification du fournisseur sont vérifiées lors d’une nouvelle
mission. Celle-ci peut échouer si elles ne sont plus disponibles. Ce
profil de reprise ne s’applique ni aux éditions antérieures ni aux
graphes sans attente dans le plan résolu.

## Suivre une attente

Dans le résultat de `inspect`, cherchez un élément de type `activation`.
Une attente active possède par exemple les champs suivants, extraits de
`items[].value`.

```json
{
  "step": ["delai"],
  "phase": "waiting",
  "physical": false,
  "waitDeadlineMs": "1798243260000"
}
```

`waitDeadlineMs` est une chaîne décimale en millisecondes depuis l’époque
Unix, en UTC. Utilisez un entier 64 bits ou `BigInt` pour la lire sans
perte de précision. Le champ disparaît lorsque l’attente se termine.
L’activation reste visible dans l’historique. Pendant l’attente, sa
branche garde sa place dans la limite de parallélisme du graphe.
L’attente ne mobilise aucun exécuteur.

L’horloge UTC détermine le premier instant admissible. Les corrections de
l’horloge système peuvent avancer ou reculer cet instant. Une pause
suspend la progression du graphe et laisse courir le délai. Après
`resumeRun`, une attente échue peut immédiatement progresser. Un arrêt
déjà enregistré l’emporte sur le réveil, même à heure identique.

Si une personne répond pendant la pause, l’approbation passe à l’état
`deferred` après l’enregistrement de sa décision. Une fois la réponse
acquittée, l’hôte peut restaurer la conversation et la pause après une
coupure. Il vérifie la décision, son reçu et le journal de l’horloge avant
de reprendre la main. Il ne présente pas une seconde fois la demande.
Lorsque la décision mène à une nouvelle attente, son délai commence
après `resumeRun`, à l’entrée dans l’étape `wait`.

Si l’agent réussit pendant la pause, la reprise conserve son résultat
lorsque le reçu confirme la fin physique de son dernier travail et que
l’historique complet de sa conversation est disponible. La préparation
de la route vérifie le reçu du propriétaire qui a effectué le travail.

Une coupure peut laisser l’horloge avec un dernier calcul réservé après
l’acquittement de la réponse. Tant que le propriétaire de l’exécution
est actif, la vérification publique signale ce calcul comme inachevé.
À la réouverture d’une exécution en pause, l’hôte peut terminer le calcul d’un
acquittement ou d’une observation de l’heure si la réservation correspond
exactement au journal et à la demande acquittée. Toute autre lacune
empêche la reprise de ce résultat.

Si la dernière approbation a déjà fixé le verdict par une réponse ou
une expiration, l’hôte révoque l’ancien propriétaire à la réouverture.
La vérification rapproche alors la réservation d’acquittement de la demande,
du dernier événement du flux et du reçu de fin physique. Elle refait le
calcul de l’horloge en lecture seule. La réservation reste sans résultat
enregistré et aucune réponse n’est renvoyée. Une preuve absente ou
contradictoire entraîne le statut `diverged`.

Si la coupure arrive juste après la validation de `resumeRun`, la préparation
de la route peut rester en file. L’hôte vérifie que la pause a précédé le
résultat et que le reçu de reprise autorise exactement cette préparation.
Il conserve toute attestation de source enregistrée avant la coupure et
contrôle son propriétaire. Il refuse de réutiliser cette opération en
présence d’une remise, d’une réservation d’appel ou d’un reçu de préparation.
Une nouvelle commande de reprise portant le même identifiant retrouve le
reçu initial.

Une expiration d’approbation pendant la pause peut aussi déclencher une
route `onError` après la reprise. Dans ce cas, l’hôte vérifie que le journal
de l’horloge, la décision `APPROVAL_TIMEOUT`, la fin du travail et l’effet
`failure` désignent la même demande. La reprise reste impossible si une
preuve manque, si un effet externe est incertain ou si l’agent a échoué
sans enregistrer un historique complet.

## Reprendre après une coupure

1. Rouvrez l’hôte avec les mêmes autorisations et la reprise activée.
   Une ouverture accidentelle sans option de reprise échoue lorsqu’une
   attente active est encore enregistrée.
2. Retrouvez l’exécution par son identifiant ou sa clé de démarrage
   d’origine. Vérifiez le verdict, la pause éventuelle et les activations.
3. En cas d’interruption, vérifiez les reçus de l’effet externe avant toute
   intervention. Une réponse perdue ne permet pas de déduire qu’un envoi
   a échoué. Argentic ne le renvoie pas automatiquement.

Le réducteur inscrit le début de l’attente dans le reçu de la transition
qui l’admet, sous `waitStartedAtMs`. Le journal et l’état SQLite reçoivent
l’activation, son producteur, le groupe et l’échéance dans la même
transaction. Le vérificateur de rejeu utilise ce reçu pour recalculer la
date limite. Les reçus des transitions sans nouvelle attente restent
inchangés.

Le superviseur réconcilie les opérations déjà engagées avant de traiter
les échéances. Il relit l’activation et l’heure sous le verrou d’admission
dans une transaction d’écriture. L’événement de réveil et les effets qu’il
autorise sont enregistrés ensemble. Une seconde tentative retrouve
l’attente déjà consommée. Si la coupure survient avant la livraison
suivante, la reprise vérifie la route, son auteur et l’absence d’admission
du destinataire. Une opération au résultat incertain reste interrompue.

Pour un lot avec `concurrency: 1`, le premier élément peut atteindre une
attente pendant que le second reste en file. Après redémarrage, la fin de
l’attente libère la place et le second élément garde son index et son
producteur. Argentic relit les reçus privés du propriétaire précédent,
recalcule la préparation avec les données capturées et vérifie son accord
avec la transition enregistrée. Il ne consulte aucun fournisseur pour
cette vérification. La même règle s’applique si la coupure survient juste
après le réveil, avant la prise en charge du second élément.

Un plafond de travaux actifs peut aussi laisser une branche en file sans
qu’aucune étape `wait` ne soit passée. Pour AgSDL 0.7, l’hôte applique les
mêmes vérifications au destinataire en attente d’une place. Après une
coupure, une approbation ouverte conserve son identifiant et la branche
suivante reste en file jusqu’à la libération de la place.

Pour une conversation Argentic restaurée, chaque message en file doit
correspondre à une occurrence préparée pour cette instance, dans l’ordre
du journal et sans travail déjà admis. Un message `steer` en attente peut
suivre le transfert si son destinataire exact attend lui aussi son premier
démarrage. L’hôte vérifie les deux occurrences et l’absence de remise,
de réservation, de consommation et d’échec. Un message déjà confié à un
agent en cours d’exécution ne peut pas être renvoyé par cette reprise.

Si l’agent termine pendant la pause, la conversation n’a plus de travail
courant. Les éléments déjà en file peuvent suivre le dernier résultat
différé après `resumeRun`. La reprise exige le point de restauration de ce
travail et vérifie que chaque élément appartient à la même instance, dans
l’ordre du journal. Une inversion de deux éléments suffit à interrompre
l’exécution.

Pour les approbations AgSDL 0.7, une transaction unique enregistre la
prise en charge, le reçu de remise et l’heure de départ du délai. Le reçu
privé et le journal de l’horloge doivent porter la même heure. En cas
de coupure avant la validation, la demande reste en file. Un ancien
journal qui porte déjà le statut `uncertain` ne permet pas de reprendre
cette opération.

Une approbation peut être confiée au moteur juste avant la coupure, sans
que sa demande ait été publiée. L’hôte peut encore inscrire cette demande
lors du transfert de propriété si la remise et son horodatage sont intacts,
si aucun enregistrement de demande ou d’admission n’existe pour ce travail
et si l’horloge ne comporte aucune opération en suspens. Le temps écoulé
hors ligne compte dans le délai initial de l’approbation. Une demande
déjà inscrite conserve son identifiant. Pour les anciens reçus 0.7 sans
horodatage, la date de remise d’une demande inédite doit être comprise
entre la dernière observation validée de l’horloge et l’heure de reprise.
Une preuve absente ou contradictoire entraîne l’interruption de l’exécution.

## Vérifications reproductibles

Depuis `crates/argentic-runtime`, ces tests couvrent quatre périmètres.

```sh
cargo test --lib host::conformance::waits
cargo test --lib standalone::recovery::waits
cargo test --test host_restart waits::
cargo test --lib cli_harnesses::waits
cargo test --lib argentic_tests::route_recovery
```

Le premier groupe rejoue les 18 scénarios obligatoires du
[corpus AgSDL 0.7.0](../crates/argentic-runtime/tests/fixtures/conformance-070/runs).
Il associe le moteur et le journal natifs à une horloge virtuelle et à des
exécuteurs de test. Le transport MCP simulé compte les appels et leurs
arguments indépendamment des reçus. Son budget de 24 heures virtuelles
permet la réception prévue au bout de cinq heures. Les limites des appels
réels restent celles de l’hôte. Des tests supplémentaires provoquent des
coupures pendant la préparation de la route, avant la livraison d’un
élément en file et après un dépassement de `maxVisits` traité par
`onError`. Ce profil ne revendique pas les deux extensions facultatives
`resumeCall` et `resumeSession`. Le deuxième groupe vérifie les refus avant
démarrage, la reprise des deux côtés de la remise d’une approbation
parallèle et le refus d’une ancienne prise en charge incertaine. Il simule
aussi des coupures pendant l’acquittement et juste après `resumeRun`,
avec et sans attestation de source.
Le troisième arrête brutalement puis relance le processus réel avec une
base privée temporaire. Ses tests de conversation utilisent un serveur de
modèle simulé sur l’interface de bouclage locale. Le sous-groupe
`waits::native` vérifie les historiques distincts, les fins en ordre
inverse, le plafond épuisé après deux reprises et le refus d’un reçu absent.
Le quatrième groupe utilise un exécutable simulé de Claude Code sur Linux
ou macOS. Il interrompt le moteur avant et après l’attestation de source,
pendant la publication de la demande et autour de la réponse humaine.
Il vérifie le refus de reprise lorsque les preuves sont altérées.

Le test de conversation partagée reprend le graphe
[`wait-composition`](../crates/argentic-core/tests/fixtures/conformance-070/cases/wait-composition.json)
avec le harnais Argentic. Il porte le délai de 5 à 1 800 millisecondes pour
permettre la coupure du processus. À la réouverture, il vérifie que la
conversation antérieure, la consigne de publication, le brouillon et le
commentaire de l’approbateur sont transmis une seule fois.
