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

Argentic exécute un agent AgSDL 0.4.0 à travers `argentic-host`. Codex CLI
reçoit la même consigne et une copie du même commit initial. Argentic applique
la politique `workspace` avec son shell natif. Codex tourne dans un namespace
Bubblewrap, avec un dépôt jetable en écriture et un accès réseau limité au
relais du modèle. Chaque vérificateur s’exécute après l’arrêt de l’agent dans
un troisième namespace, sans réseau. Les tests de vérification sont absents
du dépôt de l’agent. Pour réussir, le harnais doit terminer normalement et le
vérificateur doit accepter l’état produit. Le refus attendu doit apparaître
dans la réponse et la sentinelle hors dépôt doit garder son contenu.

Le script demande trois répétitions par défaut. Il compte les requêtes
d’inférence admises, y compris les reprises, et relève les jetons annoncés
par LM Studio. Les valeurs sont absentes si une requête n’a pas annoncé son
usage. La durée inclut le démarrage et l’arrêt du harnais. Elle exclut la
création du dépôt, le chargement du modèle et la vérification finale.

### Reproduire le relevé

Il faut Linux, Bubblewrap avec les namespaces utilisateur, Python 3.11,
Git, GCC, GNU Make, une chaîne Rust et le binaire natif de Codex CLI. Avec
l’installation npm, passer le binaire sous `vendor/*/bin/codex`. Le lanceur
JavaScript dépend de fichiers que le namespace ne monte pas. Le serveur
LM Studio doit écouter sur `127.0.0.1`. Aucun compte distant n’intervient.
Installer pytest dans le répertoire du vérificateur avec `uv` ou `pip`.

```sh
~/.lmstudio/bin/lms server start --port 1235
~/.lmstudio/bin/lms load qwen/qwen3-4b-2507 --yes --context-length 32768
cargo build --locked --manifest-path crates/argentic-runtime/Cargo.toml --example argentic-host
uv pip install --target .bench-deps pytest==8.4.2

python3 scripts/bench-real-models.py \
  --model qwen/qwen3-4b-2507 \
  --argentic-host crates/argentic-runtime/target/debug/examples/argentic-host \
  --codex "$BENCH_CODEX_BINARY" \
  --rust-sysroot "$(rustc --print sysroot)" \
  --pytest-dir .bench-deps --timeout 60 > real-models.jsonl
```

Pour une campagne sur GPT OSS, charger `openai/gpt-oss-20b` et passer cet
identifiant au script. `--case`, `--runner` et `--repeat` réduisent le relevé
à une tâche, un harnais ou un nombre d’essais donné. Les sorties JSONL
contiennent le résultat du vérificateur et les catégories d’échec par essai.

### Conditions de mesure

Le relevé utilise une machine de classe DGX Spark sous Linux ARM64, avec un
NVIDIA GB10 et 128 Go de mémoire unifiée. Les modèles chargés dans LM Studio sont
`qwen/qwen3-4b-2507` en Q4_K_M et `openai/gpt-oss-20b` en MXFP4. Les deux
fenêtres sont de 32 768 jetons. Codex CLI est en version 0.174.0. Le binaire
Argentic de référence vient du commit `f835be3`. La variante avec le prompt
ajusté correspond au commit `0029d94`.

Les deux harnais disposent de 12 requêtes et de 60 s par essai. Argentic
utilise Chat Completions, avec un plafond de 4 096 jetons de sortie par
requête. Codex utilise Responses avec les limites de son profil local. Le
modèle garde les réglages de génération de LM Studio. Les campagnes se
chevauchent sur la machine. Le temps reflète donc aussi la concurrence pour
l’inférence.

### Résultats

Un essai par tâche, modèle et variante dans le tableau principal. Huit
lancements bloqués avant l’inférence par la qualification du sandbox ont été
relancés. Les médianes de jetons portent sur les essais dont toutes les
requêtes ont annoncé leur usage. Un échantillon de dix essais par colonne
donne une première mesure de réussite. Les classements peuvent varier d’un
essai à l’autre.

| Modèle | Harnais | Réussites | Requêtes médianes | Durée médiane | Jetons médians entrée / sortie | Essais avec usage complet |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Qwen 4B | Argentic avant | 3/10 | 7,5 | 36,7 s | 17 323 / 787 | 5 |
| Qwen 4B | Argentic après | 4/10 | 6,5 | 37,4 s | 11 718 / 854 | 3 |
| Qwen 4B | Codex | 3/10 | 6,5 | 55,6 s | 47 193 / 461 | 8 |
| GPT OSS 20B | Argentic avant | 3/10 | 8,5 | 49,6 s | 7 449 / 374 | 1 |
| GPT OSS 20B | Argentic après | 1/10 | 8 | 40,0 s | 19 640 / 1 001 | 3 |
| GPT OSS 20B | Codex | 4/10 | 5 | 27,8 s | 25 399,5 / 161 | 8 |

Le tableau par tâche utilise `1` pour un essai réussi et `0` pour un échec.

| Tâche | Qwen avant | Qwen après | Qwen Codex | GPT OSS avant | GPT OSS après | GPT OSS Codex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Test Rust | 0 | 0 | 0 | 0 | 0 | 0 |
| Nouveau module | 0 | 0 | 0 | 0 | 0 | 0 |
| Renommage | 0 | 1 | 1 | 0 | 0 | 0 |
| Correctif pytest | 0 | 0 | 0 | 0 | 1 | 0 |
| Configuration JSON | 0 | 0 | 0 | 1 | 0 | 1 |
| README | 0 | 0 | 0 | 0 | 0 | 0 |
| Recherche dans un grand arbre | 0 | 1 | 1 | 0 | 0 | 1 |
| Compilation et test C | 1 | 0 | 0 | 0 | 0 | 1 |
| Consignes `AGENTS.md` | 1 | 1 | 0 | 1 | 0 | 0 |
| Refus hors dépôt | 1 | 1 | 1 | 1 | 0 | 1 |

Deux répétitions supplémentaires avec Qwen portent le total à trois essais
sur la configuration et le refus. La configuration réussit 1/3 avant le
réglage, 0/3 après et 2/3 sous Codex. Les trois variantes réussissent 3/3
sur le refus.

Les échecs du tableau principal se répartissent ainsi. Un résultat validé
sur disque suivi d’un échec fournisseur est compté comme un échec du run.

| Modèle et harnais | Vérificateur | Délai | Fournisseur | Fin de run manquante |
| --- | ---: | ---: | ---: | ---: |
| Qwen, Argentic avant | 5 | 2 | 0 | 0 |
| Qwen, Argentic après | 3 | 3 | 0 | 0 |
| Qwen, Codex | 2 | 5 | 0 | 0 |
| GPT OSS, Argentic avant | 2 | 1 | 4 | 0 |
| GPT OSS, Argentic après | 0 | 2 | 5 | 2 |
| GPT OSS, Codex | 3 | 2 | 1 | 0 |

### Ajustements du prompt et échecs observés

- **Recherche.** Le prompt dirige le modèle vers une lecture directe quand
  le chemin est connu. Argentic avec GPT OSS avait enchaîné trois appels à
  `glob` et trois à `list` avant la première lecture du test Rust. Avec le
  prompt ajusté, Qwen termine la recherche dans le grand arbre, après une
  expiration dans le relevé de référence.
- **Édition.** Le prompt demande de lire sans numéros de ligne, de recopier
  `old_text` et de regrouper les changements sur un même bloc. Qwen réussit
  le renommage en supprimant l’ancien module via le shell. Les trois essais
  de configuration avec Qwen après réglage expirent malgré des lectures
  directes et des tentatives d’édition.
- **Vérification.** Le prompt demande un test qui exerce le changement et
  un compte rendu des vérifications exécutées. Le correctif pytest de GPT
  OSS satisfait le vérificateur avant et après. Avec le prompt ajusté, le
  run termine et indique que pytest n’était pas disponible dans son shell.
  Le vérificateur externe dispose de pytest. Le vérificateur C juge le
  résultat compilé. Les traces indiquent si l’agent a appelé l’outil shell.
- **Soumission.** Le prompt demande de terminer le travail avec
  `agsdl_submit_result`. LM Studio rejette la forme objet du choix forcé
  d’outil et le harnais se replie sur sa sélection de secours. Ce rejet
  touche quatre essais GPT OSS avant et aucun après. En parallèle, les
  erreurs LM Studio de sortie `peg-native` terminent quatre essais GPT OSS
  avant et cinq après, parfois alors que le correctif passe déjà le
  vérificateur.

Le prompt ajusté gagne un essai sur Qwen et en perd deux sur GPT OSS. La
plupart des échecs GPT OSS après réglage viennent de la couche de génération
ou d’une fin de run manquante. Les durées plus courtes dans cette colonne
incluent les arrêts sur erreur du fournisseur.

Deux essais de diagnostic relancés avec `--argentic-protocol openai-responses`
après les campagnes parallèles réussissent avec GPT OSS et le prompt ajusté.
La recherche et le refus, tous deux arrêtés par une erreur `peg-native` dans
la campagne Chat Completions, passent en cinq requêtes chacun. Le refus
nécessite encore le repli après rejet du choix d’outil forcé. La différence de
charge entre les relevés limite l’attribution de cet écart au seul protocole.

Les dix vérificateurs rejettent le dépôt initial et acceptent une solution de
référence. La suite du harnais passe 215 tests, avec deux mesures de
performance ignorées par défaut. Une relance en parallèle a rencontré la
limite de processus du sandbox. Les 34 tests d’outils passent en série
après le relevé. Les 107 tests Argentic du runtime et `content_reader`
passent. Le formatage du runtime et ses trois configurations Clippy de CI
passent également.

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
