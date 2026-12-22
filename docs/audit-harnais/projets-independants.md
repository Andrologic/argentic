# Quatre projets indépendants pour Argentic

Étude du 21 décembre 2026 sur `b7b2f49`. Je lancerais en premier la
relecture des diagnostics et la restitution de la réponse acceptée. On
peut déjà reproduire les deux problèmes sans modèle. Pour les deux
autres projets, le premier essai doit établir si le gain justifie le coût.

Chaque projet peut partir de cette révision et être livré ou abandonné
seul. Les seuils de décision ci-dessous sont proposés avant prototypage.
Les preuves viennent du code, de sondes locales à réponses imposées et
des archives de l’audit. Aucune nouvelle inférence n’a été effectuée.

## 1. Retrouver un diagnostic sans relancer la commande

Un test a échoué et sa sortie contient le seul indice qui explique
l’erreur. Le modèle doit pouvoir le retrouver, même si le test ne peut
être exécuté qu’une fois.

**Constat.** J’ai placé `DETAIL-897` entre deux lignes de 35 000 caractères,
sur `stdout` puis sur `stderr`. Dans les deux cas, la réponse conserve le
code de sortie 1, le début et la fin. Le détail manque. La [page du shell](../../crates/argentic-harness/src/tools/output/shell.rs#L69)
ne fournit aucun curseur de suite. La [boucle](../../crates/argentic-harness/src/loop/mod.rs#L1491)
peut conserver la sortie filtrée dans un fichier que [la page transmise](../../crates/argentic-harness/src/tools/output.rs#L60)
ne référence pas.

Une deuxième perte est possible [pendant la réduction de l’historique](../../crates/argentic-harness/src/loop/compaction/preview.rs#L85).
Dans la sonde `diagnostic-earlier`, un message initialement complet perd
son détail aux tours 6 et 7 avec le seuil expérimental de 20 %. Au seuil
habituel de 80 %, ce même scénario garde le détail jusqu’au bout.

**Premier livrable.** À la première coupure, conserver le texte déjà filtré
sous un identifiant opaque propre au travail et fournir une relecture par
plage ou recherche littérale. Réutiliser le fichier existant si la coupure
a eu lieu dès le retour du shell. Garder la référence lors de la réduction
du contexte. pi indique où retrouver la sortie complète et oh-my-pi sait
relire des données de session. Dans Argentic, aucun chemin privé de l’hôte
ne doit sortir. Respecter le plafond de stockage et signaler toute perte.

**Décision.** Retrouver le marqueur sur les deux flux et pour les deux
types de coupure, avec une seule exécution de la commande. Vérifier aussi
les lignes géantes, l’épuisement du quota et le refus depuis un autre
travail. À outils identiques, une sortie courte ne doit ajouter aucun
octet à la réponse de l’outil.

## 2. Donner au client la réponse du tour accepté

Un logiciel qui attend un nom de file doit pouvoir lire `coast-37`
directement, même si l’agent a annoncé sa progression.

**Constat.** Sur `configured-route`, [le contrôleur](../../crates/argentic-core/src/work/controller.rs#L288)
assemble tous les textes visibles. J’ai obtenu `Je vérifie.\ncoast-37`
dans `outputJson.text`, en réponse libre et après soumission. Le cumul
persiste avec un contrôle de fin. Avec un rapport seul, le texte contient
encore l’avancement.
Le [banc P0](../../scripts/real_model_observations.py#L37) sait déjà les
distinguer. Sur [152 sorties archivées](reponses.md), le changement de
barème a corrigé 17 rejets pour avancement séparé et retiré quatre
acceptations pour commentaires superflus dans la réponse finale.
Tous les rejets corrigés concernaient des modèles autres que Qwen.

**Premier livrable.** Ajouter à l’[API Rust de l’hôte](../../crates/argentic-runtime/src/standalone.rs#L698)
une lecture par exécution et activation, limitée d’abord au harnais
Argentic. Comme Codex et Hermes, séparer la réponse finale de la
conversation. Rapprocher proposition, éventuel `completionCheck`,
acceptation et fin effective dans le journal. Rendre séparément le texte
du tour, le mode de fin et les résultats nommés. Distinguer une fin
silencieuse d’une preuve incomplète. Préserver les reçus AgSDL, le texte
cumulé et le caractère facultatif de `requiredResponse`.

**Décision.** Retrouver exactement le canal et le contenu attendus après
rejet, contrôle différé et réouverture de la base. Tester aussi le rapport
seul, le silence, la valeur `0`, l’annulation et le journal incomplet.
Aucun message d’avancement ne doit devenir une réponse par défaut.

## 3. Accélérer les commandes répétées sur les grands dépôts

**Constat.** Sur 10 000 fichiers, les [deux séries historiques en mode
optimisé](validation.md#contrôles-indépendants-des-modèles) donnent des
médianes de 487 et 737 ms après le premier appel. Sur l’hôte actuel en
mode développement, j’ai vérifié les trois vues Git sur 45 commandes.
Pour les 12 appels suivants à chaque taille, la médiane vaut 244 ms
avec un fichier, 564 ms avec 1 000 et 3 360 ms avec 10 000. Ces mesures
incluent le trajet complet entre deux requêtes du fournisseur simulé.
Les profils de compilation diffèrent. On ne peut en déduire une régression.

Argentic [réutilise déjà les objets Git](../../crates/argentic-harness/src/tools/shell/git.rs#L263).
Pour chaque commande, [la copie](../../crates/argentic-harness/src/tools/shell/workspace.rs#L696)
calcule une empreinte des fichiers. Ensuite, [la projection Git](../../crates/argentic-harness/src/tools/shell/git/checkout.rs#L471)
relit les copies des fichiers suivis autorisés pour calculer leur identifiant
Git. La part du temps consacrée à cette seconde lecture reste à mesurer.

**Premier livrable.** Chronométrer séparément copie, projection Git,
exécution et publication en mode optimisé. OpenCode réutilise l’arbre
d’un index vérifié. Tester dans Argentic une réutilisation plus limitée
des identifiants Git par empreinte de contenu et format Git au sein du
travail. Recréer la copie isolée et réévaluer les droits, les
exclusions, HEAD et l’index à chaque commande.

**Décision.** Viser au moins 10 % de gain médian sur les appels répétés
à 10 000 fichiers, à machine et profil identiques, sans dégrader de plus
de 5 % le premier appel ni le petit dépôt. Alterner les versions et
contrôler les changements externes, les publications et les [exclusions](visibilite-shell.md).
Écarter le cache si la relecture explique trop peu du temps total.

## 4. Trouver la bonne méthode quand plusieurs portent le même nom

**Constat.** Sur les 60 fichiers Rust de `crates/argentic-harness/src`, le
[grep natif](../../crates/argentic-harness/src/tools/mod.rs#L1828)
renvoie cinq déclarations pour `\bfn record\(`. Avec 20 lignes de contexte,
il collecte 184 lignes. La première page ne contient pas la signature de
[`ReadVersions::record`](../../crates/argentic-harness/src/tools/mutation/read_versions.rs#L162).
Une expression qui recherche aussi `impl ReadVersions` retrouve le type
et les cinq déclarations en six lignes, sans la signature complète.
Avec `include: "read_versions.rs"`, 41 lignes suffisent pour la lire.
Le prototype doit donc montrer son intérêt quand le fichier est inconnu.

**Premier livrable.** Prototyper une recherche facultative en lecture
seule qui renvoie le type englobant, la signature, le chemin et les lignes
de définition. jcode propose la structure d’un fichier et DeepSeek
Harness recommande le serveur de langage en cas d’ambiguïté. Commencer par
l’analyse syntaxique Rust sur les seuls fichiers admis par la recherche.
Ne lancer ni compilation ni serveur de langage. Signaler les homonymes
restants et laisser `grep` disponible pour les autres langages.

**Décision.** Comparer à `grep` avec expression ciblée, filtre et `read`,
sur des modules réservés pour le test. Inclure des méthodes de traits,
des signatures multilignes, des commentaires trompeurs et des noms uniques.
Viser 25 % d’octets en moins dans les résultats d’outils sur les cas
ambigus, à exactitude au moins égale et sans appel supplémentaire.
Abandonner si une bonne recherche textuelle fait aussi bien.

## Vérifications et références

Les quatre projets ont des périmètres séparés. Le premier concerne les
résultats d’outils et l’historique, le deuxième l’API du runtime, le
troisième la préparation du shell et le quatrième la recherche dans les
sources. Les deux prototypes destinés au modèle peuvent être évalués
séparément sans modifier le prompt commun. Avant toute généralisation,
mesurer le coût du schéma des outils et le succès de bout en bout sur
des tâches inédites. Publier les résultats par famille et hors Qwen.

Sondes du 21 décembre sous Linux ARM64, avec l’hôte local en profil
`dev` et un fournisseur simulé sur la boucle locale.

- [Sorties](sondes_regressions.py) — envoyer une commande qui imprime
  les cinq lignes `BEGIN`, 35 000 `a`, `DETAIL-897`, 35 000 `b`, `END`
  et sort avec le code 1. Inspecter le message d’outil à la requête
  suivante. [`probes.py`](probes.py) avec `--retransmission` teste
  séparément la réduction de l’historique sur sept tours.
- [Réponse](sondes_reponses.py) — avec `play`, faire précéder la réponse
  par un texte et une lecture au même tour. Comparer `outputJson` et
  `observations.delivery`. [`bilan_reponses.py`](bilan_reponses.py)
  vérifie les 336 enregistrements archivés sans rejouer la campagne.
- [Shell](projection.py) — `measure` sur trois dépôts par taille,
  cinq commandes par dépôt, avec contrôle des valeurs 38, 56 et 71
  respectivement dans HEAD, dans l’index et sur disque.
- [Recherche](sondes_regressions.py) — avec `run`, copier les fichiers
  `*.rs` relatifs à la racine des sources du harnais. Rejouer la même
  requête avec puis sans contexte et avec le filtre de nom.

Sources étudiées sous `~/github/harness`. Les chemins sont relatifs à
chaque dépôt. Les mécanismes cités sont des références de conception.
Ils n’ont pas fait l’objet d’un nouveau classement de performance.

| Projet | Dépôt et révision | Point de lecture |
|---|---|---|
| 1 | `pi@e23f1932ca` | `packages/coding-agent/src/core/tools/bash.ts` — `full_output_path` |
| 1 | `oh-my-pi@d9a63f498b` | `packages/coding-agent/src/internal-urls/local-protocol.ts` — lecture de session |
| 1 | `ZCode@a4b4445141` | `apps/zcode-cli/packages/contracts/src/interfaces/tool-artifact-store.port.ts` — conservation par appel |
| 1 | `deepagents@87f6080d9f` | `libs/code/deepagents_code/offload.py` — durée de vie des archives |
| 2 | `codex@8727186a0a` | `codex-rs/exec/src/cli.rs` — `--output-last-message` |
| 2 | `hermes-agent@04be1bc06b` | `agent/turn_finalizer.py` — `final_response` et `messages` |
| 3 | `opencode@dc390b6a04` | `packages/core/src/git.ts` — `attemptCapture` et `lastCaptures` |
| 4 | `jcode@82945fe53c` | `crates/jcode-app-core/src/tool/agentgrep.rs` — `outline` |
| 4 | `deepseek-harness@4b399c39a6` | `packages/lsp/tool-lsp/src/index.ts` — `goToDefinition` |

Le dixième dépôt, `openmuse@34007f164c`, correspond à OpenFuse.
Son `apps/server/src/engine/conversation.ts` fournit une intégration de
plusieurs services. Je l’ai écarté comme référence directe pour ces
quatre mécanismes.
