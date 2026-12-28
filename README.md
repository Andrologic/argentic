# Argentic

Argentic valide et exécute des workflows [AgSDL](https://github.com/Andrologic/AgSDL). Un workflow peut faire intervenir des agents et des personnes. Le runtime conserve l’état des exécutions, leurs décisions et leurs reçus dans SQLite.

| Crate | Rôle |
| --- | --- |
| [argentic-core](crates/argentic-core/README.md) | Validation, compilation et transitions AgSDL, sans stockage ni exécution. |
| [argentic-runtime](crates/argentic-runtime/README.md) | Moteur natif, stockage SQLite, API Rust et binaire `argentic-host`. |
| [argentic-harness](crates/argentic-harness/README.md) | Boucle d’agent, fournisseurs de modèles locaux ou hébergés, outils et confinement. |

Le cœur prend en charge les éditions AgSDL 0.3.0, 0.4.0, 0.5.0 et [0.7.0](docs/agsdl-070.md), ainsi que le prototype d’entrée de flow. Le [profil natif de l’hôte](crates/argentic-runtime/HOST.md#support-matrix) précise les formats et les capacités disponibles selon l’édition.

Pour essayer Argentic, suivez le [guide de revue depuis le terminal](docs/revue-orchestree.md). Le premier exercice associe des décisions humaines à une attente de cinq secondes, sans modèle. Le second confie une proposition à Claude Code, puis la fait relire en parallèle par Codex et OpenCode. Une personne peut accepter, clore la revue ou demander une nouvelle version.

## Choisir un harnais

Chaque agent déclare son `harness` dans le workflow. L’opérateur active les harnais nécessaires au lancement d’`argentic-host`. Les options se cumulent.

| Harnais | Valeur de `harness` | Option de l’hôte |
| --- | --- | --- |
| [Codex](crates/argentic-runtime/HOST.md#build-and-open) | `codex` | `--codex` |
| [Claude Code](crates/argentic-runtime/HOST.md#claude-code-and-opencode) | `claude-code` | `--claude-code-config FILE` |
| [OpenCode](crates/argentic-runtime/HOST.md#claude-code-and-opencode) | `opencode` | `--opencode-config FILE` |
| [Argentic](crates/argentic-harness/README.md#try-it) | `argentic` | `--argentic-config FILE` |

L’[exemple de relecture](crates/argentic-runtime/examples/fixtures/cli-review.json) fait travailler Claude Code puis OpenCode sur un même fichier en lecture seule. Les deux utilisent les outils et les permissions d’Argentic. Ces profils nécessitent AgSDL 0.4.0, 0.5.0, 0.7.0 ou le prototype d’entrée de flow. Le [guide de configuration](crates/argentic-runtime/HOST.md#claude-code-and-opencode) détaille les versions compatibles, l’accès aux modèles et les limites de chaque profil.

## Piloter une exécution depuis plusieurs clients

Sur Unix, lancez l’hôte avec `--serve --stop-on-exit` pour qu’une fermeture du
terminal client laisse le workflow actif. Chaque client se connecte avec
`argentic-host --connect --data DIR`. Tous les clients du même utilisateur
ont les droits de l’opérateur. Réservez ce répertoire privé à l’hôte.

Le [client Python](docs/revue-orchestree.md#piloter-une-exécution) permet de
consulter l’état avec `status`, de suivre le travail avec `watch` et de
répondre aux demandes avec `review`. Pour plusieurs exécutions, utilisez
[`runs`, `inbox` et `capacity`](docs/revue-orchestree.md#retrouver-les-exécutions-les-décisions-et-la-capacité)
pour retrouver un démarrage, repérer la prochaine échéance humaine et
voir les places disponibles. Utilisez `sessions` pour retrouver une
activation, `session` pour l’examiner, `response` pour lire sa réponse acceptée
et `usage` pour consulter les compteurs. Le client propose aussi des
commandes explicites de pause, de reprise et d’arrêt.

- `capabilities` indique les harnais enregistrés et autorisés. `preflight` vérifie le workflow choisi.
- `lookupRun` retrouve le reçu d’un démarrage par son `requestId`, même après une coupure.
- `deliver` adresse un message à une instance. `lookupDelivery` retrouve sa remise par `deliveryId` sans renvoyer le message.
- `changes` lit l’état et les demandes humaines. `subscribe` reprend au dernier curseur enregistré. `--connect --follow` entretient l’abonnement.
- [`session`](docs/harness-sessions.md) décrit l’activation et son instance. `response` relit le tour accepté.
- [`usage`](docs/usage.md) détaille les jetons, les coûts déclarés et les mesures manquantes par agent, modèle et harnais.
- [`--limits FILE`](docs/scheduling.md) règle les plafonds de concurrence et le délai facultatif `retryCooldownMs` par groupe. `capacity` affiche les places disponibles et les agents qui attendent.
- `verify` compare l’état au journal sans relancer les agents. `activeRuns` donne les identifiants à examiner avant un arrêt volontaire.
- `--retain-checkpoints` conserve les conversations Argentic éligibles pour un import explicite avec `startFromCheckpoint`.

## Reprendre après une coupure

Activez `--resume-after-restart` dès le premier lancement pour reprendre les
exécutions éligibles après un arrêt brutal. Cette option conserve aussi les
points de reprise Argentic. Un arrêt volontaire de l’hôte arrête les exécutions.

Avec AgSDL 0.7.0, une étape [`wait`](docs/wait-runtime.md) conserve son
échéance pendant une coupure sans occuper un agent. Elle exige cette option
et un graphe compatible. Les conversations Argentic conservent chacune
leur historique et partagent le budget de l’exécution, y compris avec les
missions Argentic isolées. Les étapes Codex, Claude Code et OpenCode doivent
déclarer `"instance": "new"`. L’hôte vérifie les missions terminées et
refuse la reprise si un effet externe reste incertain.

Avant d’ouvrir une base existante avec cette version de développement,
arrêtez l’hôte et sauvegardez son répertoire privé. Les migrations
vers `standalone-025` ajoutent les reçus du budget commun Argentic,
un contrôle de la clé de démarrage,
le journal des changements, le suivi et l’index des décisions humaines,
les catégories d’échec des exécuteurs et les empreintes des conversations
Codex pour isoler les exécutions d’un même hôte.
[Guide du serveur local](crates/argentic-runtime/HOST.md#local-server-and-multiple-clients)
et [retour à la révision 017](crates/argentic-runtime/HOST.md#roll-back-to-standalone-017).

## Version 0.3.0

Le cœur, le runtime et le harnais Rust passent ensemble en **0.3.0**.
Le harnais peut relire une sortie du shell sans relancer la commande.
Sous Linux, sa vue Git distingue les changements indexés de ceux de la
copie de travail. L’API Rust de l’hôte permet de récupérer la réponse
du tour accepté. Les deux manifestes Argentic passent en **1.4.0**.

**Avant de passer de la 0.2.0 à la 0.3.0**, traitez les approbations en
attente et terminez les exécutions. Arrêtez l’hôte et sauvegardez son répertoire
privé complet. La 0.2.0 ne peut pas rouvrir une base migrée en
`standalone-017`. [Compatibilité Rust, mise à niveau et retour arrière](docs/versions/0.3.0.md)

## Essayer l’hôte autonome

Depuis la racine du dépôt, installez le binaire et ouvrez le scénario d’approbation fourni. Il fonctionne sans fournisseur de modèles.

```sh
cargo install --locked --path crates/argentic-runtime --bin argentic-host --root ./target/host-0.3.0
host="$PWD/target/host-0.3.0/bin/argentic-host"
"$host" --version
demo=$(mktemp -d)
mkdir "$demo/workspace"
fixtures="$PWD/crates/argentic-runtime/examples/fixtures"
"$host" --data "$demo/data" --workspace "$demo/workspace" \
  --source "$fixtures/human-only.json" --policy "$fixtures/policy.json" \
  --approve-policy "$(sha256sum "$fixtures/policy.json" | cut -d ' ' -f 1)" \
  --stop-on-exit
```

Envoyez une commande JSON par ligne. `preflight` vérifie le document et `start` crée l’exécution.

```jsonl
{"op":"preflight","entry":{"deliveryId":"entry-1","messageJson":"{}"}}
{"op":"start","requestId":"demo","entry":{"deliveryId":"entry-1","messageJson":"{}"}}
```

Utilisez les identifiants renvoyés par `start` pour consulter ou traiter l’approbation. La fermeture de stdin demande l’arrêt des exécutions actives. [Commandes et protocole](crates/argentic-runtime/HOST.md#commands)

## Intégrer Argentic en Rust

Ajoutez le runtime comme dépendance Cargo. Passez à `standalone::HostOptions::new` les chemins des données privées, de l’espace de travail, du document et de la politique, ainsi que le SHA-256 de la politique approuvée. Ouvrez l’hôte avec `Host::open_with_options`, puis appelez `preflight` et `start` avec l’entrée du workflow. Terminez par `shutdown` puis `close`. Une intégration qui gère déjà son propre stockage peut utiliser `Engine`. [Exemple Rust](crates/argentic-runtime/HOST.md#integrating-from-rust)

Pour lancer un agent avec un modèle local ou hébergé, suivez le guide du harnais. Les choix de configuration, le confinement des outils et les mesures d’évaluation sont documentés dans le dépôt. [Démarrage du harnais](crates/argentic-harness/README.md) · [Documentation](docs/)

## Contribuer

Chaque crate a son propre manifeste et son propre fichier de verrouillage.

### Développement local sous Linux et macOS

Depuis la racine du dépôt, utilisez Python 3 et Git pour limiter la charge pendant vos modifications.

```sh
python3 scripts/cargo-local.py runtime check --lib
python3 scripts/cargo-local.py runtime test --lib sqlite::tests::
python3 scripts/cargo-local.py harness test --test tools_policy_config
python3 scripts/cargo-local.py core test --test calculation
```

Pour vérifier une modification de bibliothèque sans produire le binaire de
tests, commencez par `check --lib`. Un filtre comme `sqlite::tests::` réduit le
nombre de tests exécutés, mais Cargo doit toujours préparer le binaire de
tests de toute la bibliothèque. Pour un test d’intégration, `--test <nom>`
sélectionne uniquement la cible concernée.

Le script accepte `core`, `harness` ou `runtime`, puis `check`, `clippy`, `build` ou `test`.
Il ajoute `--locked` et transmet les arguments suivants à Cargo. Pour chaque
commande, il fixe `CARGO_TARGET_DIR` et `CARGO_BUILD_BUILD_DIR` au répertoire
`target/` de la copie de travail. Les trois crates peuvent ainsi réutiliser les
dépendances compatibles sans partager l’exécutable de l’hôte entre worktrees.
Le script refuse `--target-dir` et maintient ce répertoire même si une option
`--config` redéfinit `build.build-dir`. Les arguments après `--` restent
inchangés. Pour choisir une autre cible, utilisez directement Cargo.

Les commandes du script s’exécutent l’une après l’autre entre les worktrees
du même dépôt Git, jusqu’à la fin des tests. En cas d’interruption (`Ctrl+C`,
`SIGTERM` ou `SIGHUP`), le script transmet le signal au groupe de processus
de Cargo et attend la fin de Cargo avant de libérer le verrou. Les commandes
Cargo directes et celles de l’éditeur restent indépendantes.

Par défaut, le script limite Cargo à deux tâches de compilation et libtest à un
test à la fois. Chaque test peut encore créer ses propres threads et processus.
Sur une machine partagée ou un Mac de 16 Gio sous pression mémoire, commencez
avec `CARGO_BUILD_JOBS=1`. Ajustez séparément `RUST_TEST_THREADS` si nécessaire.

Le script désactive par défaut les informations de débogage du profil `dev`
et conserve les assertions de débogage. Gardez les mêmes profils, options de
compilation et fonctionnalités entre deux commandes pour favoriser le réemploi.
Changer `CARGO_PROFILE_DEV_DEBUG` peut déclencher une recompilation.

```sh
CARGO_BUILD_JOBS=1 python3 scripts/cargo-local.py runtime check --lib
CARGO_PROFILE_DEV_DEBUG=line-tables-only python3 scripts/cargo-local.py core test --lib
```

### Avant une pull request

Lancez les tests et Clippy sur les crates modifiées. Les exemples ci-dessous
utilisent directement Cargo. Pour reproduire la [CI](.github/workflows/ci.yml),
reprenez aussi les profils, les fonctionnalités et les contrôles du workflow.
Vous pouvez isoler ces compilations en faisant pointer `CARGO_TARGET_DIR` et
`CARGO_BUILD_BUILD_DIR` vers `$PWD/target/validation` le temps de la commande.

```sh
manifest=crates/argentic-runtime/Cargo.toml
cargo fmt --manifest-path "$manifest" --all --check
cargo clippy --locked --manifest-path "$manifest" --all-targets -- -D warnings
cargo test --locked --manifest-path "$manifest" --all-targets
```

[CI](.github/workflows/ci.yml) · [Changelog](CHANGELOG.md) · [Licence AGPL-3.0](LICENSE)
