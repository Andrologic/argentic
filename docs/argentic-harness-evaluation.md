# Évaluation locale du harnais Argentic

Sur Linux, avec Rust 1.97.1, GNU time et les dépendances Cargo en cache, lancer
`RUSTUP_TOOLCHAIN=1.97.1 python3 scripts/evaluate-harness.py`. Le script
compile hors ligne puis lance chaque scénario seul. Il mesure le temps du
processus de test hors compilation et son pic de mémoire résidente. Les
serveurs HTTP et MCP de ces scénarios écoutent uniquement sur la boucle
locale. Les réponses et identifiants sont synthétiques.

## Relevé de référence

Le relevé porte sur le moteur au commit `e10bf9c` et les fixtures de ce
document, en profil de test Rust sur Linux ARM64. Les cinq scénarios
vérifient chacun leur résultat dans le runtime. Un verdict de refus attendu
compte comme un scénario réussi.

| Scénario | Résultat vérifié | Durée | Pic de RSS |
| --- | --- | ---: | ---: |
| Lecture et soumission | Résultat conforme au schéma AgSDL | 2,10 s | 67 176 Kio |
| Session longue | Résumé, plan et association des appels conservés sur le fil fournisseur | 1,51 s | 67 984 Kio |
| Approbation d’écriture | Approbation à usage unique et annulation de la demande suivante au Stop | 1,08 s | 67 656 Kio |
| Gros catalogue MCP admis | Appel MCP exécuté, résultat reçu au tour suivant puis soumis au moteur | 1,33 s | 78 288 Kio |
| Catalogue MCP surdimensionné | Refus avant exposition du catalogue au modèle | 1,22 s | 71 144 Kio |

Le tour scripté prend 83,6 µs en médiane sur 256 tours. La préparation du
shell prend 384,9 ms en médiane sur un arbre synthétique de 20 000 fichiers
de 10 000 octets, et 32,2 ms sur le dépôt de travail. Ces mesures n’incluent
ni l’inférence ni l’exécution du shell. Le pic de RSS mesure le processus de
test entier. Il inclut le serveur de test et SQLite dans les scénarios du
runtime.

La suite vérifie séparément le décompte de l’usage simulé et les limites de
sortie. Cette campagne n’a mesuré ni jetons facturés, ni qualité du résumé,
ni taux de succès avec un modèle réel. Le scénario de refus MCP est complété
par un scénario de catalogue admis. Le tableau d’outils sérialisé représente
903 942 octets par requête sur deux tours consécutifs.

Les tests fournisseur rejouent des trames HTTP et SSE construites dans le
dépôt. Le worktree ne contient pas de captures réelles expurgées et cette
campagne ne disposait pas d’un fournisseur autorisé pour la mesure.

## Vérification des modifications

- `cargo fmt --all --check` et
  `cargo clippy --offline --locked --all-targets -- -D warnings` sur
  `argentic-harness` et `argentic-runtime`.
- `cargo test --offline --locked --all-targets` sur `argentic-harness`.
  128 tests passent, dont ceux de contexte, de transport, de permissions et
  de publication injectée. Les douze tests qui exigent un namespace
  Bubblewrap n’ont pas franchi l’initialisation sur cet hôte.
- Les tests du runtime sous `standalone::tests::argentic_tests::` incluent
  quatre cas dépendants de Bubblewrap, écartés de la relance locale.
  Les 47 autres tests passent.

Bubblewrap a renvoyé `Resource temporarily unavailable` en créant le
namespace. Une commande `true` sous Bubblewrap a reproduit l’échec avec la
même limite de 1 024 processus par utilisateur que le harnais. Le même
lancement a réussi sans cette limite, alors que le compte exécutait déjà
1 322 tâches. Le rapport de publication après annulation a été vérifié en
injectant le Stop à la frontière entre deux fichiers. Les tests shell de
bout en bout restent à relancer sur un runner compatible.

## Décisions pour la suite

- **Reprise après redémarrage.** Prioritaire si un workflow doit traverser un
  redémarrage de l’hôte. Le test de continuité actuel prouve la compaction
  dans un run. Une reprise durable devra comparer le contexte reconstruit
  avec le contexte en mémoire et vérifier séparément l’absence de rejeu des
  effets engagés.
- **Pause avec MCP.** Garder le refus actuel tant que le runtime ne sait pas
  établir l’état des appels déjà transmis. Les trois cas à vérifier sont la
  découverte, l’appel local et l’appel distant à la terminaison incertaine.
- **Catalogue MCP.** Évaluer l’exposition différée en priorité pour les
  grands catalogues. Le scénario admis vérifie que le même tableau d’outils
  est renvoyé sur deux tours. Une comparaison avec un modèle fixe devra
  mesurer la sélection d’outil et la réussite, en plus du coût de l’entrée.
- **Shell Windows.** Qualifier un backend dédié si les workflows Windows
  doivent lancer des commandes. Le corpus Linux ne renseigne ni sur les
  garanties de confinement ni sur la fin physique des processus Windows.

## Campagne 3 avec LM Studio

Le binaire de référence correspond à `b08cfa6`, qui réunit `main` à
`db45f16` et la PR #77. Le binaire corrigé correspond à `f5be4fa`.
Le banc et les vérificateurs sont ceux de la PR #72 à `cb593f6`.
[PR #77](https://github.com/Andrologic/argentic/pull/77) ·
[PR #72](https://github.com/Andrologic/argentic/pull/72)

Les deux binaires tournent sur le même hôte Linux ARM64, avec LM Studio sur
la boucle locale. GPT OSS 20B utilise Responses avec un effort `medium` et
Qwen3-Coder 30B utilise Chat Completions. Chaque essai dispose de 180 s,
20 requêtes comptées, 32 768 jetons de contexte et jusqu’à 4 096 jetons de
sortie par réponse. Le banc alterne le premier binaire d’une répétition à
l’autre et répète cinq fois les tâches `shell-build`, `module-rename`, `new-module`
et `json-config`, ainsi que les tâches témoins `project-instructions` et
`readme-from-code`.

Une réussite exige une fin acceptée par le harnais et un vérificateur au vert.
Les intervalles de Wilson à 95 % décrivent les taux observés sur ce corpus.
L’appariement compare les deux binaires pour la même tâche et la même
répétition.

| Modèle | Avant, IC 95 % | Après, IC 95 % | Avant seul | Après seul | Égalités |
| --- | --- | --- | ---: | ---: | ---: |
| GPT OSS 20B | 15/30 [33,2 % à 66,8 %] | 22/30 [55,6 % à 85,8 %] | 5 | 12 | 13 |
| Qwen3-Coder 30B | 23/30 [59,1 % à 88,2 %] | 29/30 [83,3 % à 99,4 %] | 1 | 7 | 22 |

Chaque cellule ci-dessous donne les nombres de paires où seul le binaire de
référence réussit, où seul le binaire corrigé réussit et où les deux verdicts
sont identiques, dans cet ordre.

| Tâche | GPT OSS 20B | Qwen3-Coder 30B |
| --- | ---: | ---: |
| `shell-build` | 0 / 5 / 0 | 1 / 0 / 4 |
| `module-rename` | 1 / 3 / 1 | 0 / 1 / 4 |
| `new-module` | 1 / 2 / 2 | 0 / 0 / 5 |
| `json-config` | 1 / 0 / 4 | 0 / 4 / 1 |
| `project-instructions` | 1 / 2 / 2 | 0 / 2 / 3 |
| `readme-from-code` | 1 / 0 / 4 | 0 / 0 / 5 |

GPT OSS termine les cinq essais `shell-build` avec le binaire corrigé,
contre zéro avec la référence. Le nombre d’essais où le vérificateur passe
sans fin acceptée descend de sept à deux. Le nombre médian de requêtes
passe de 18,5 à 9. Les résultats incluent quatre erreurs du moteur LM Studio
avec le binaire corrigé et un échec de stockage à l’ouverture du binaire de
référence.

Qwen3-Coder passe de 1/5 à 5/5 sur `json-config` et de 5/5 à 4/5 sur
`shell-build`. Sa médiane reste à 13,5 requêtes. Les essais comparent les
quatre changements ensemble, ce qui empêche d’isoler l’effet de chacun.

Le surcoût médian sur la première requête, mesuré par paire, est de 30 jetons
d’entrée pour les deux modèles. Les écarts vont de 23 à 34 jetons sur les
29 paires GPT OSS et les 30 paires Qwen3-Coder qui ont un décompte dans les
deux versions. Cette mesure inclut l’aperçu du dépôt et l’indication `python3`.
