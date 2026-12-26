# Sessions et réponses des agents AgSDL

Une activation correspond à une demande de travail. L’instance détermine
quelle conversation l’agent peut continuer. Deux agents qui utilisent le
même modèle et le même nom d’instance conservent des historiques distincts.

## Consulter les capacités

La commande `capabilities` d’`argentic-host` distingue les adaptateurs
enregistrés dans `harnesses` des autorisations explicites dans
`allowedHarnesses`. En Rust, `Host::session_capabilities()` renvoie les
profils déclarés sans lancer de programme externe. Le préflight vérifie
l’installation et les capacités demandées par le document.

| Opération | Argentic | Codex | Claude Code | OpenCode |
|---|---|---|---|---|
| Créer une instance isolée | Oui | Oui | Oui | Oui |
| Continuer une instance partagée ou nommée pendant l’exécution | Oui | Oui | Oui | Oui |
| Mettre un message en file avec `queue` | Oui | Oui | Oui | Oui |
| Envoyer un message au tour en cours avec `steer` | Oui | Oui | Non | Non |
| Interrompre temporairement et reprendre avec `controlRun` | Sous conditions | Sous conditions | Non | Non |
| Arrêter le travail local et attendre la fin de ses processus | Oui | Oui | Oui | Oui |
| Importer un historique vérifié après redémarrage | Sous conditions | Non | Non | Non |
| Changer le modèle de l’instance pendant l’exécution | Non | Non | Non | Non |
| Relire le tour accepté | Oui | Oui | Oui | Oui |

Le modèle et son effort sont fixés au démarrage. Pour les changer, il faut
une nouvelle exécution. Le contrôle temporaire d’un travail exige le cycle
de vie AgSDL 0.4 ou ultérieur et la prise en charge par tous les exécuteurs
de l’exécution. Un agent équipé de serveurs MCP désactive ce contrôle.
Un arrêt local ne prouve pas l’annulation d’un effet distant déjà envoyé.

Avec Argentic, la commande passe de `holding` à `held` dès que l’agent peut
suspendre son travail. Il peut terminer une opération déjà engagée.
L’agent attend la reprise avant le prochain outil, contrôle de fin ou envoi
HTTP. Il peut confirmer la pause pendant le délai d’une nouvelle tentative.
Ce délai continue à s’écouler, tout comme celui d’une décision humaine.
Un plan en attente reste visible et on peut y répondre pendant la pause.
L’agent applique la décision à la reprise.

Si une réponse finale arrive pendant `pauseRun` et ne demande plus de
contrôle, le moteur peut la conserver et différer la suite du workflow.
Une interruption individuelle antérieure bloque aussi cette réponse
jusqu’à la reprise.

Avec Codex, la pause devient effective quand le tour en cours se termine.
Si Codex demande encore le chargement d’une compétence pendant
l’interruption, l’hôte refuse la demande sans transmettre le contenu de
la compétence. La reprise ouvre un nouveau tour dans la même conversation.
Jusqu’à la fin du tour interrompu, l’hôte enregistre les dernières mesures
et applique le délai de groupe configuré si Codex signale un nouvel essai.

Le préflight retient les capacités communes à l’adaptateur et à
l’installation. Une étape qui demande `steer` à Claude Code ou à OpenCode
échoue à la validation avec `HARNESS_UNSUPPORTED`. Après le démarrage,
`deliver` refuse la même demande avec `HARNESS_CAPABILITY` sans consommer
l’identifiant de livraison. Sur un harnais compatible, le moteur peut mettre le
message en file si le tour est indisponible. `steeredInto` désigne la cible
seulement après confirmation de réception.

Si une erreur survient avant le lancement de Claude Code ou d’OpenCode,
la conversation précédente reste disponible. Après un lancement sans
confirmation du résultat et de la fin du processus, une branche `onError`
qui redemande la même instance échoue pour éviter de perdre l’historique
en silence. Utilisez `"instance":"new"` pour demander explicitement un
nouveau départ.

## Examiner une activation

Utilisez le `systemStartId` du reçu de démarrage. Dans la liste `items`
d’`inspect`, choisissez une entrée de type `activation` dont `value.agent`
est renseigné. Utilisez `value.id` comme `activationId`. Chaque ligne
représente une commande JSON indépendante.

```jsonl
{"op":"capabilities"}
{"op":"session","systemStartId":"run-id","activationId":"activation-id"}
{"op":"response","systemStartId":"run-id","activationId":"activation-id"}
```

`Host::session(run, activation).await` renvoie une `ActivationSession`.
`instanceId` est local à l’exécution. Une activation `new` reçoit un
identifiant distinct. `previousActivationId` relie les demandes de la même
instance ayant déjà reçu un ordre de démarrage.

Le champ `physical` indique que le moteur attend encore la fin physique
du travail. Le champ `admitted` passe à `true` quand l’hôte enregistre la
remise de cette activation à son exécuteur. Une activation `running` avec
`physical: true` et `admitted: false` peut encore attendre un créneau.
Une consigne `steer` absorbée par un autre travail reste à `admitted: false`
et indique sa cible dans `steeredInto`.

Après une coupure, utilisez [`lookupDelivery`](../crates/argentic-runtime/HOST.md#looking-up-a-message)
avec le périmètre de l’exécution et la clé exacte de l’envoi. Le reçu permet
de retrouver l’activation sans relire le message ni le renvoyer. Si le guidage
revient en file, `targetActivationId` conserve la cible tentée et
`steeredInto` reste vide. La session et le reçu signalent aussi un échec
dans `steerFailure`, même si la confirmation de cet échec arrive après l’arrêt.

L’admission reste visible après la fin du travail et après réouverture.
Elle ne garantit ni l’envoi au fournisseur ni la possibilité d’interrompre
le travail. Après une coupure, consultez aussi `runVerdict`, `operator`
et la projection `inspect`.

Le champ `capabilities` décrit le profil retenu au démarrage. Il vaut
`null` pour une ancienne capture ou un adaptateur qui ne déclare pas de
profil. Réouvrir la base avec une autre installation ne remplace jamais
cette observation. La lecture vérifie la source, l’espace de travail, la
politique approuvée et l’historique de l’exécution dans un instantané
SQLite. Elle n’ouvre aucune session de fournisseur.

Après un échec, `failureCode` contient le code du protocole AgSDL.
L’hôte autonome peut aussi renvoyer `executorFailureCode` pour préciser la
cause. Par exemple, `AGENT_FAILED` peut s’accompagner de `CLI_HARNESS_FAILED`.
Un événement `diagnostic` portant l’identifiant d’activation signale
l’enregistrement de cette catégorie. Relisez la session après la fin du
travail. Le champ reste absent si l’hôte ne dispose pas de la mesure.
Le journal conserve une valeur issue d’une liste fermée. Il ne contient
ni texte d’erreur brut ni identifiant de session du fournisseur.

## Récupérer la réponse acceptée

`Host::read_response(run, activation).await` et `response` isolent le
tour accepté, y compris si un contrôle de fin l’a validé ultérieurement.
L’historique visible du flux peut inclure des messages de progression et
des propositions refusées. Pour Codex, la relecture fait correspondre le
tour natif, la phase `final_answer` et l’identifiant du message retenu.
Un message partiel ou sans phase suivi d’une fin de tour sans réponse
finale ne permet pas de confirmer un succès silencieux.
Les résultats nommés sont les fragments JSON validés par le contrôleur,
avec leurs guillemets et la précision d’origine des nombres.

| Champ `response` de la session | Comportement de la lecture |
|---|---|
| `notAccepted` | Réponse absente pour un travail en cours, annulé, échoué ou absorbé par un autre tour. |
| `available` | Réponse avec `finishedBy`, `results` et `text`. Le champ `text` vaut `null` en cas de succès silencieux. |
| `incomplete` | Le succès est établi mais le journal ne permet pas d’isoler la réponse. La lecture renvoie `ARGENTIC_RESPONSE_INCOMPLETE`. |
| `unsupported` | Aucun lecteur compatible n’est disponible pour cet adaptateur. |

Un ancien journal Codex avec du texte sans attribution peut être ambigu.
Une preuve de succès manquante ou incohérente peut invalider les deux
lectures. La méthode historique `Host::read_argentic_response` garde son
périmètre Argentic, Claude Code et OpenCode.

## Réutiliser un historique Argentic

Activez la conservation avant le démarrage avec `--retain-checkpoints`
ou `Host::with_argentic_session_checkpoints()`. Les options de reprise
automatique `--resume-after-restart` et `Host::open_resuming` l’activent aussi.
Le champ `checkpoint` indique `unsupported` pour les harnais externes,
`unavailable` en l’absence de point admissible ou `retained` si
l’historique est lisible et candidat à un nouvel import. Seul le dernier
travail démarré d’une instance continue peut convenir. Il doit avoir réussi,
l’exécution doit être terminée ou interrompue sans travail physique restant
et l’instance ne doit avoir aucune publication ni requête MCP en suspens.

La méthode Rust `Host::start_with_argentic_session_checkpoint` prend
un `ArgenticSessionCheckpoint` formé des deux identifiants. Il exige la
même source, les mêmes octets du fichier de politique approuvé, les mêmes
autorisations, le même périmètre et le même catalogue. L’hôte contrôle
les journaux du workflow et des agents avant le démarrage puis à la
lecture de l’historique. Une décision humaine ne se transfère pas à la
nouvelle exécution. L’exécuteur vérifie encore l’identité du fournisseur avant
d’envoyer l’historique. Une lecture de session ne réexécute aucun outil.
Les transcriptions et réponses peuvent contenir des données privées de
l’espace de travail.

En ligne de commande, utilisez les identifiants de l’exécution précédente
et choisissez de nouveaux identifiants pour la demande et son entrée.

```json
{"op":"startFromCheckpoint","requestId":"suite-1","entry":{"deliveryId":"entree-2","messageJson":"{\"prompt\":\"Relis la nouvelle version.\"}"},"checkpoint":{"systemStartId":"run-id","activationId":"activation-id"}}
```

Le workflow repart de son entrée. La première activation de la même
instance continue reçoit l’historique. Répétez la commande à l’identique
en cas de perte de connexion pour retrouver le même reçu. L’import ne
convient pas aux workflows contenant une attente durable.

Pour contrôler les journaux d’une exécution, envoyez `verify` avec la même
`query` que pour `inspect`. Le résultat contient le verdict du workflow
et un état de cohérence distinct. Si `status` vaut `unsettled`, relancez
la vérification après la dernière confirmation du superviseur. Une
divergence persistante indique la première catégorie concernée sans
révéler les valeurs comparées. Cette commande ne rejoue aucun effet
externe et ne donne aucune autorisation de reprendre l’exécution.
