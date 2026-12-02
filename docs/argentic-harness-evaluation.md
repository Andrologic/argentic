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
