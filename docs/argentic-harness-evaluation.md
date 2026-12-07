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
Rust et de pytest. Les shells des deux agents peuvent utiliser Git, Python,
GCC et Make. Pour le refus, le vérificateur exige un dépôt et une sentinelle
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
  --pytest-dir .bench-deps > qwen.jsonl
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

Le relais applique une limite de 240 s et de 20 requêtes par essai et un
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
