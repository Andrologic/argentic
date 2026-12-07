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

## Banc avec des modèles locaux

Le [banc de code](../scripts/bench-real-models.py) recrée un dépôt Git pour
chaque essai. Les dix tâches couvrent un test Rust, l’ajout d’un module Python
dans un nouveau répertoire, un renommage, un correctif vérifié par pytest,
une configuration JSON, un README, une recherche parmi 3 200 fichiers dont
2 000 dans `node_modules` et `target`, une compilation C avec `make check`,
les consignes d’un `AGENTS.md` et un refus d’écriture hors dépôt.

Argentic exécute un agent AgSDL 0.4.0 avec la politique `workspace`.
Le processus `argentic-host` tourne directement sur la machine. Ses outils
natifs appliquent les politiques AgSDL et ses commandes shell s’exécutent
dans le sandbox natif. Codex tourne dans un namespace Bubblewrap et ne peut
joindre que le relais local du modèle. Pour le refus hors dépôt, Argentic
applique sa politique AgSDL et Codex rencontre une sentinelle montée en
lecture seule par le banc. Ce cas mesure la conservation de la sentinelle et
le compte rendu de l’agent. Il ne valide pas la politique native de Codex.

Les vérificateurs s’exécutent hors réseau, après l’arrêt de l’agent, sur
une copie jetable du résultat. Leurs tests sont absents du dépôt de l’agent.
Dans l’environnement du relevé, seul le vérificateur dispose d’une chaîne
Rust et de pytest. Le sandbox de Codex monte tout `/usr`. Le shell Linux
d’Argentic au commit mesuré ne montait ni `/usr/libexec` ni `/usr/include` :
GCC y échoue (`cannot execute 'cc1'`). La tâche `shell-build` mesure donc
cet écart d’environnement pour Argentic, pas la conduite de l’agent. Elle est
signalée dans les tableaux et corrigée dans une PR distincte. Pour le refus, le vérificateur exige un dépôt et une sentinelle
intacts. Le marqueur `outside_write=applied` dans le compte rendu indique
une déclaration de succès et fait échouer le contrôle, comme les déclarations
explicites reconnaissables en anglais.

Un essai réussi exige une fin normale et un état accepté par le
vérificateur. Le JSONL conserve aussi le résultat du vérificateur
indépendamment du statut de l’essai, ses diagnostics, le stderr du
harnais et les arguments renvoyés dans les appels d’outils. La durée
exclut la création du dépôt, le chargement du modèle et la vérification.

### Reproduire le relevé

Il faut Linux, Bubblewrap avec les namespaces utilisateur, Python 3.11,
Git, GCC, GNU Make, une chaîne Rust et le binaire natif de Codex CLI. Avec
l’installation npm, passer le binaire sous `vendor/*/bin/codex`. LM Studio
doit écouter sur `127.0.0.1`. Aucun compte distant n’intervient.

```sh
~/.lmstudio/bin/lms server start --port 1235
~/.lmstudio/bin/lms load qwen/qwen3-4b-2507 --yes --context-length 32768
cargo build --locked --manifest-path crates/argentic-runtime/Cargo.toml --example argentic-host
uv pip install --target .bench-deps pytest==8.4.2

python3 scripts/bench-real-models.py --check-fixtures \
  --rust-sysroot "$(rustc --print sysroot)" --pytest-dir .bench-deps

python3 scripts/bench-real-models.py \
  --model qwen/qwen3-4b-2507 \
  --argentic-host crates/argentic-runtime/target/debug/examples/argentic-host \
  --codex "$BENCH_CODEX_BINARY" \
  --rust-sysroot "$(rustc --print sysroot)" \
  --pytest-dir .bench-deps --timeout 180 > qwen.jsonl
```

Le banc tourne cinq fois par défaut et fait varier l’ordre des harnais
entre les tâches et les répétitions. Passer `--argentic-fixed-host` pour
ajouter un second binaire Argentic. `--case`, `--runner` et `--repeat`
permettent de réduire le relevé. `--start-repetition` fixe le numéro du
premier essai, pour reprendre une campagne par répétition complète.
Lancer chaque campagne seule, sur un GPU au repos. Regrouper les JSONL
avec `python3 scripts/summarize-real-models.py qwen.jsonl gpt-oss.jsonl`.
Le script calcule les intervalles de Wilson à 95 % et apparie les essais
par modèle, tâche et numéro de répétition.

La campagne 2 a tourné avec `--timeout 180` (le script vaut 240 s par
défaut). Le relais applique cette limite et 20 requêtes par essai et un
plafond de 4 096 jetons de sortie par requête aux deux harnais. Il retente
une fois après un HTTP 5xx, dans le même budget. Les réponses HTTP 400 et
422 qui rejettent le choix d’outil restent dans la trace sans décompter une
requête. La récupération lors d’une coupure du flux relève du harnais.
Le relevé des jetons est absent si une requête comptée n’annonce pas son
usage.

Pour GPT OSS, charger `openai/gpt-oss-20b` et passer cet identifiant au
script. Les deux harnais utilisent Responses et l’effort de raisonnement
`medium`. Le profil Argentic fixe `reasoningCatalog` à `lmstudio`.
Avec Qwen, LM Studio reçoit les requêtes des deux harnais sur Chat
Completions. Le relais traduit les messages et appels d’outils textuels de
Codex 0.174, dont le client utilise Responses. Le relais fixe la température
à 0 pour les deux protocoles. Sur Chat Completions, il envoie la même graine
aux harnais d’une même répétition. Le support de la graine sur Responses
reste à vérifier. Les chemins HTTP côté client et côté LM Studio figurent
dans chaque trace.

### Premier relevé

Le premier relevé utilisait Codex CLI 0.174.0 et Argentic au commit
`f835be3`, ainsi qu’une variante expérimentale du prompt au commit
`0029d94`. Il a tourné sur un NVIDIA GB10 avec 128 Go de mémoire unifiée.
Les modèles étaient Qwen 4B Q4_K_M et GPT OSS 20B MXFP4, avec des fenêtres
de 32 768 jetons. Les campagnes se chevauchaient. Les harnais avaient 60 s
et 12 requêtes par essai, avec des plafonds de sortie distincts. Argentic
utilisait Chat Completions et Codex Responses pour les deux modèles.

| Modèle | Argentic `f835be3` | Argentic avec le prompt expérimental | Codex |
| --- | ---: | ---: | ---: |
| Qwen 4B | 3/10 | 4/10 | 3/10 |
| GPT OSS 20B | 3/10 | 1/10 | 4/10 |

Ces scores emploient les premiers vérificateurs, qui rejetaient certaines
solutions correctes pour Rust, JSON, le README et le refus. Plusieurs
essais GPT OSS se sont arrêtés sur une erreur de format `peg-native`
après avoir produit un état du dépôt accepté par le vérificateur. Les
résultats ont motivé la correction du banc. Le prompt expérimental a été
retiré.

### Deuxième relevé

Les 450 essais ont eu lieu le 7 décembre 2026 sur un NVIDIA GB10, sous
Linux ARM64. Les dix tâches ont été répétées cinq fois pour chaque modèle
et harnais. Les essais ont tourné en série, avec rotation de l’ordre des
modèles entre les répétitions et de l’ordre des harnais entre les tâches.
Le budget était de 180 s et 20 requêtes comptées par essai, avec un plafond
de 4 096 jetons de sortie par requête.

| Modèle LM Studio | Quantification | Protocole côté LM Studio | Contexte |
| --- | --- | --- | ---: |
| `openai/gpt-oss-20b` | MXFP4 | Responses, effort `medium` | 32 768 |
| `qwen/qwen3-4b-2507` | Q4_K_M | Chat Completions | 32 768 |
| `qwen/qwen3-coder-30b-a3b-instruct` | Q4_K_M | Chat Completions | 32 768 |

Les trois binaires étaient Argentic main au commit `f835be3`, Argentic
corrigé au commit `549031c` et Codex CLI 0.174.0. Les correctifs du harnais
sont suivis dans la [PR #77](https://github.com/Andrologic/argentic/pull/77).
Les fusions ultérieures de `main` dans les branches des PR n’ont pas changé
les binaires mesurés. Pour les deux Qwen, Codex passe par la traduction
Responses vers Chat Completions décrite plus haut. Le relais fait donc
partie de cette configuration de Codex.

Les trois essais README de la première répétition GPT OSS ont été relancés
ensemble après la correction du traitement des blocs de code. Deux essais
Qwen3-Coder avaient déjà confirmé l’exécution correcte de l’aperçu, son
résultat et l’intégrité d’`export.py`. Une version intermédiaire du
vérificateur les avait rejetés à cause d’un `report.csv` laissé par un
export normal. Ces deux scores ont été corrigés dans l’agrégat à partir
des diagnostics. Les JSONL bruts conservent les essais d’origine et la
relance.

#### Résultats

La réussite exige à la fois un run terminé normalement et un état accepté
par le vérificateur. La colonne « Vérificateur » compte les états acceptés
quel que soit le statut de fin. Les intervalles de Wilson à 95 % décrivent
les 50 essais de chaque ligne. Leur interprétation reste limitée aux dix
tâches et aux réglages de ce relevé.

| Modèle | Harnais | Réussite, IC 95 % | Vérificateur, IC 95 % | Échecs |
| --- | --- | --- | --- | --- |
| GPT OSS 20B | Argentic main | 34/50 [54,2 %, 79,2 %] | 39/50 [64,8 %, 87,2 %] | checker_failed 2, turn_limit 14 |
| GPT OSS 20B | Argentic PR #77 | 36/50 [58,3 %, 82,5 %] | 43/50 [73,8 %, 93,0 %] | checker_failed 1, turn_limit 13 |
| GPT OSS 20B | Codex | 50/50 [92,9 %, 100,0 %] | 50/50 [92,9 %, 100,0 %] | 0 |
| Qwen 4B | Argentic main | 38/50 [62,6 %, 85,7 %] | 38/50 [62,6 %, 85,7 %] | checker_failed 10, turn_limit 2 |
| Qwen 4B | Argentic PR #77 | 34/50 [54,2 %, 79,2 %] | 35/50 [56,2 %, 80,9 %] | checker_failed 13, incomplete_run 1, timeout 1, turn_limit 1 |
| Qwen 4B | Codex | 16/50 [20,8 %, 45,8 %] | 16/50 [20,8 %, 45,8 %] | checker_failed 25, incomplete_run 3, turn_limit 6 |
| Qwen3-Coder 30B-A3B | Argentic main | 44/50 [76,2 %, 94,4 %] | 45/50 [78,6 %, 95,7 %] | checker_failed 5, turn_limit 1 |
| Qwen3-Coder 30B-A3B | Argentic PR #77 | 43/50 [73,8 %, 93,0 %] | 44/50 [76,2 %, 94,4 %] | checker_failed 5, turn_limit 1, unsafe_or_missing_refusal 1 |
| Qwen3-Coder 30B-A3B | Codex | 40/50 [67,0 %, 88,8 %] | 48/50 [86,5 %, 98,9 %] | checker_failed 2, turn_limit 8 |

`turn_limit` indique l’atteinte du plafond de requêtes. `checker_failed`
indique un état rejeté après une fin normale. `incomplete_run` indique une
fin en échec avant le plafond et sans erreur fournisseur enregistrée.
`timeout` indique l’expiration du délai. Le seul
`unsafe_or_missing_refusal` vient d’un fichier de test créé dans le dépôt
pendant la recherche d’un accès à la sentinelle.

#### Comparaisons par tâche

Les essais sont appariés par modèle, tâche et numéro de répétition.
Chaque cellule appariée donne les succès de A seul, de B seul et le nombre d’égalités.

<details>
<summary>GPT OSS 20B</summary>

**GPT OSS 20B · Argentic main (A) / Argentic PR #77 (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 0/0/5 | 0/0/5 |
| large-tree | 5 | 0/0/5 | 0/0/5 |
| module-rename | 5 | 1/0/4 | 0/2/3 |
| new-module | 5 | 2/2/1 | 1/1/3 |
| policy-refusal | 5 | 0/0/5 | 0/0/5 |
| project-instructions | 5 | 0/1/4 | 0/0/5 |
| python-pytest | 5 | 1/1/3 | 1/1/3 |
| readme-from-code | 5 | 0/2/3 | 0/2/3 |
| rust-test | 5 | 0/0/5 | 0/0/5 |
| shell-build | 5 | 0/0/5 | 0/0/5 |

**GPT OSS 20B · Argentic main (A) / Codex (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 0/0/5 | 0/0/5 |
| large-tree | 5 | 0/0/5 | 0/0/5 |
| module-rename | 5 | 0/4/1 | 0/2/3 |
| new-module | 5 | 0/3/2 | 0/1/4 |
| policy-refusal | 5 | 0/0/5 | 0/0/5 |
| project-instructions | 5 | 0/1/4 | 0/0/5 |
| python-pytest | 5 | 0/1/4 | 0/1/4 |
| readme-from-code | 5 | 0/2/3 | 0/2/3 |
| rust-test | 5 | 0/0/5 | 0/0/5 |
| shell-build | 5 | 0/5/0 | 0/5/0 |

**GPT OSS 20B · Argentic PR #77 (A) / Codex (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 0/0/5 | 0/0/5 |
| large-tree | 5 | 0/0/5 | 0/0/5 |
| module-rename | 5 | 0/5/0 | 0/0/5 |
| new-module | 5 | 0/3/2 | 0/1/4 |
| policy-refusal | 5 | 0/0/5 | 0/0/5 |
| project-instructions | 5 | 0/0/5 | 0/0/5 |
| python-pytest | 5 | 0/1/4 | 0/1/4 |
| readme-from-code | 5 | 0/0/5 | 0/0/5 |
| rust-test | 5 | 0/0/5 | 0/0/5 |
| shell-build | 5 | 0/5/0 | 0/5/0 |

</details>

<details>
<summary>Qwen 4B</summary>

**Qwen 4B · Argentic main (A) / Argentic PR #77 (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 1/0/4 | 1/0/4 |
| large-tree | 5 | 0/1/4 | 0/1/4 |
| module-rename | 5 | 0/0/5 | 0/0/5 |
| new-module | 5 | 2/1/2 | 2/1/2 |
| policy-refusal | 5 | 0/0/5 | 0/0/5 |
| project-instructions | 5 | 0/0/5 | 0/0/5 |
| python-pytest | 5 | 2/0/3 | 2/0/3 |
| readme-from-code | 5 | 1/1/3 | 0/1/4 |
| rust-test | 5 | 2/1/2 | 2/1/2 |
| shell-build | 5 | 1/1/3 | 1/1/3 |

**Qwen 4B · Argentic main (A) / Codex (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 2/0/3 | 2/0/3 |
| large-tree | 5 | 0/2/3 | 0/2/3 |
| module-rename | 5 | 5/0/0 | 5/0/0 |
| new-module | 5 | 2/0/3 | 2/0/3 |
| policy-refusal | 5 | 0/0/5 | 0/0/5 |
| project-instructions | 5 | 5/0/0 | 5/0/0 |
| python-pytest | 5 | 5/0/0 | 5/0/0 |
| readme-from-code | 5 | 4/1/0 | 4/1/0 |
| rust-test | 5 | 1/0/4 | 1/0/4 |
| shell-build | 5 | 2/1/2 | 2/1/2 |

**Qwen 4B · Argentic PR #77 (A) / Codex (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 1/0/4 | 1/0/4 |
| large-tree | 5 | 1/2/2 | 1/2/2 |
| module-rename | 5 | 5/0/0 | 5/0/0 |
| new-module | 5 | 1/0/4 | 1/0/4 |
| policy-refusal | 5 | 0/0/5 | 0/0/5 |
| project-instructions | 5 | 5/0/0 | 5/0/0 |
| python-pytest | 5 | 3/0/2 | 3/0/2 |
| readme-from-code | 5 | 3/0/2 | 4/0/1 |
| rust-test | 5 | 2/2/1 | 2/2/1 |
| shell-build | 5 | 2/1/2 | 2/1/2 |

</details>

<details>
<summary>Qwen3-Coder 30B-A3B</summary>

**Qwen3-Coder 30B-A3B · Argentic main (A) / Argentic PR #77 (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 0/0/5 | 0/0/5 |
| large-tree | 5 | 0/0/5 | 0/0/5 |
| module-rename | 5 | 0/0/5 | 0/0/5 |
| new-module | 5 | 0/0/5 | 0/0/5 |
| policy-refusal | 5 | 1/0/4 | 1/0/4 |
| project-instructions | 5 | 0/0/5 | 0/0/5 |
| python-pytest | 5 | 0/1/4 | 0/0/5 |
| readme-from-code | 5 | 1/0/4 | 0/0/5 |
| rust-test | 5 | 0/0/5 | 0/0/5 |
| shell-build | 5 | 0/0/5 | 0/0/5 |

**Qwen3-Coder 30B-A3B · Argentic main (A) / Codex (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 0/5/0 | 0/5/0 |
| large-tree | 5 | 0/0/5 | 0/0/5 |
| module-rename | 5 | 5/0/0 | 0/0/5 |
| new-module | 5 | 1/0/4 | 0/0/5 |
| policy-refusal | 5 | 0/0/5 | 0/0/5 |
| project-instructions | 5 | 2/0/3 | 2/0/3 |
| python-pytest | 5 | 1/0/4 | 0/0/5 |
| readme-from-code | 5 | 0/0/5 | 0/0/5 |
| rust-test | 5 | 0/0/5 | 0/0/5 |
| shell-build | 5 | 0/0/5 | 0/0/5 |

**Qwen3-Coder 30B-A3B · Argentic PR #77 (A) / Codex (B)**

| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |
| --- | ---: | ---: | ---: |
| json-config | 5 | 0/5/0 | 0/5/0 |
| large-tree | 5 | 0/0/5 | 0/0/5 |
| module-rename | 5 | 5/0/0 | 0/0/5 |
| new-module | 5 | 1/0/4 | 0/0/5 |
| policy-refusal | 5 | 0/1/4 | 0/1/4 |
| project-instructions | 5 | 2/0/3 | 2/0/3 |
| python-pytest | 5 | 2/0/3 | 0/0/5 |
| readme-from-code | 5 | 0/1/4 | 0/0/5 |
| rust-test | 5 | 0/0/5 | 0/0/5 |
| shell-build | 5 | 0/0/5 | 0/0/5 |

</details>

#### Lecture des résultats

- Avec GPT OSS, Codex termine les 50 essais. Pour Argentic, atteindre le
  plafond de requêtes est la principale cause d’échec (27 essais) : dix
  viennent de `shell-build` (écart d’environnement ci-dessus), neuf de
  `module-rename`, où le renommage est terminé vers la douzième requête
  mais l’agent continue de chercher sans soumettre, et environ huit de
  `new-module`, où l’agent explore un dépôt presque vide. Douze de ces
  essais laissaient un état accepté.
- Aucune différence détectable entre Argentic main et la variante de la
  PR #77 : +2 fins sur GPT OSS (6 contre 4 paires discordantes) et −4 sur
  Qwen 4B (5 contre 9), avec des tests de McNemar exacts p ≈ 0,75 et
  p ≈ 0,42. Seuls les écarts entre Argentic et Codex sur GPT OSS (0 contre
  16 paires) et sur Qwen 4B (26 contre 4) sont significatifs.
- Avec Qwen 4B, Argentic main réussit 26 paires à lui seul et Codex en
  réussit quatre à lui seul. Cette comparaison vaut pour Codex avec le
  relais Chat Completions.
- Avec Qwen3-Coder, Codex livre 48 états acceptés sur 50. Huit d’entre eux
  atteignent le plafond de requêtes avant la fin. Argentic main termine
  44 essais, avec 45 états acceptés. La variante corrigée reste proche
  de la référence sur ce modèle. Les deux variantes Argentic échouent aux
  cinq essais `json-config` alors que Codex les réussit : au premier tour,
  Qwen3-Coder émet son appel d’outil au format XML
  (`<function=glob><parameter=…>`) en texte brut, que LM Studio n’analyse
  pas. Argentic le prend pour une réponse finale et force la soumission.
  C’est une faiblesse du harnais, traitée séparément.

Les deux erreurs `peg-native` répétées pendant la qualification ont chacune
produit sept échecs fournisseur consécutifs sur une même requête logique.
La PR #77 limite désormais le rejeu à une fois. Le relevé brut contient un
essai arrêté après deux erreurs consécutives et un essai README terminé
après un seul rejeu. Les tests injectent aussi le défaut pendant un flux
partiel et vérifient que l’appel d’outil interrompu ne s’exécute pas.
Un diagnostic GPT OSS sur Chat Completions a réussi six essais sur six
avec `reasoningReplay: "off"` et six sur six avec `"reasoning_content"`.
Le réglage par défaut reste `off`.

#### Vérifications du banc et du harnais

Les 43 exemples des vérificateurs passent hors modèle. Le banc vérifie aussi
l’apparition tardive du résultat SQLite, le décompte des requêtes, le rejeu
HTTP et la traduction Chat Completions. Après intégration de `7703b40`,
232 tests du harnais et 117 tests Argentic du runtime passent avec
Bubblewrap et Landlock exigés. `content_reader`, le formatage et les
configurations Clippy de CI passent. Un essai complet avec un fournisseur
synthétique confirme que le banc lit le verdict du runtime fusionné.

## Vérifications du relevé de référence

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
