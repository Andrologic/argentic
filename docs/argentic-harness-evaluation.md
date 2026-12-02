# Évaluation locale du harnais Argentic

Sur Linux, avec Rust 1.97.1, GNU time et les dépendances Cargo en cache, lancer
`RUSTUP_TOOLCHAIN=1.97.1 python3 scripts/evaluate-harness.py`. Le script
compile hors ligne puis lance chaque scénario seul. Il mesure le temps du
processus de test hors compilation et son pic de mémoire résidente. Les
serveurs HTTP et MCP de ces scénarios écoutent uniquement sur la boucle
locale. Les réponses et identifiants sont synthétiques.

## Relevé de référence

Le relevé porte sur le moteur au commit `6c2e777`, en profil de test Rust
sur Linux ARM64. Les quatre scénarios vérifient chacun leur résultat dans
le runtime. Un verdict de refus attendu compte comme un scénario réussi.

| Scénario | Résultat vérifié | Durée | Pic de RSS |
| --- | --- | ---: | ---: |
| Lecture et soumission | Résultat conforme au schéma AgSDL | 2,08 s | 66 124 Kio |
| Session longue | Résumé, plan et association des appels conservés sur le fil fournisseur | 1,36 s | 68 220 Kio |
| Approbation d’écriture | Approbation à usage unique et annulation de la demande suivante au Stop | 1,02 s | 67 568 Kio |
| Catalogue MCP surdimensionné | Refus avant exposition du catalogue au modèle | 1,13 s | 71 552 Kio |

Le tour scripté prend 83,2 µs en médiane sur 256 tours. La préparation du
shell prend 377,4 ms en médiane sur un arbre synthétique de 20 000 fichiers
de 10 000 octets, et 29,4 ms sur le dépôt de travail. Ces mesures n’incluent
ni l’inférence ni l’exécution du shell. Le pic de RSS mesure le processus de
test entier. Il inclut le serveur de test et SQLite dans les scénarios du
runtime.

La suite vérifie séparément le décompte de l’usage simulé et les limites de
sortie. Cette campagne n’a mesuré ni jetons facturés, ni qualité du résumé,
ni taux de succès avec un modèle réel. Le scénario MCP mesure le chemin de
refus. Le coût d’un gros catalogue admis sur une session complète reste à
mesurer.

## Décisions pour la suite

- **Reprise après redémarrage.** Prioritaire si un workflow doit traverser un
  redémarrage de l’hôte. Le test de continuité actuel prouve la compaction
  dans un run. Une reprise durable devra comparer le contexte reconstruit
  avec le contexte en mémoire et vérifier séparément l’absence de rejeu des
  effets engagés.
- **Pause avec MCP.** Garder le refus actuel tant que le runtime ne sait pas
  établir l’état des appels déjà transmis. Les trois cas à vérifier sont la
  découverte, l’appel local et l’appel distant à la terminaison incertaine.
- **Catalogue MCP.** Mesurer un catalogue admis proche du plafond avant de
  changer son exposition. Une comparaison directe et différée devra juger
  la sélection d’outil et la réussite, en plus du coût de l’entrée.
- **Shell Windows.** Qualifier un backend dédié si les workflows Windows
  doivent lancer des commandes. Le corpus Linux ne renseigne ni sur les
  garanties de confinement ni sur la fin physique des processus Windows.
