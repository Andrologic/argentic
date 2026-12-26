# Argentic

Argentic valide et exécute des workflows [AgSDL](https://github.com/Andrologic/AgSDL). Un workflow peut faire intervenir des agents et des personnes. Le runtime conserve l’état des exécutions, leurs décisions et leurs reçus dans SQLite.

| Crate | Rôle |
| --- | --- |
| [argentic-core](crates/argentic-core/README.md) | Validation, compilation et transitions AgSDL, sans stockage ni exécution. |
| [argentic-runtime](crates/argentic-runtime/README.md) | Moteur natif, stockage SQLite, API Rust et binaire `argentic-host`. |
| [argentic-harness](crates/argentic-harness/README.md) | Boucle d’agent, fournisseurs de modèles locaux ou hébergés, outils et confinement. |

Le cœur prend en charge les éditions AgSDL 0.3.0, 0.4.0 et 0.5.0, ainsi que le prototype d’entrée de flow. Consultez le profil natif de l’hôte pour les capacités disponibles selon l’édition et le fournisseur. [Profil natif](crates/argentic-runtime/HOST.md#support-matrix)

## Choisir un harnais

Chaque agent déclare son `harness` dans le workflow. L’opérateur active les harnais nécessaires au lancement d’`argentic-host`. Les options se cumulent.

| Harnais | Valeur de `harness` | Option de l’hôte |
| --- | --- | --- |
| [Codex](crates/argentic-runtime/HOST.md#build-and-open) | `codex` | `--codex` |
| [Claude Code](crates/argentic-runtime/HOST.md#claude-code-and-opencode) | `claude-code` | `--claude-code-config FILE` |
| [OpenCode](crates/argentic-runtime/HOST.md#claude-code-and-opencode) | `opencode` | `--opencode-config FILE` |
| [Argentic](crates/argentic-harness/README.md#try-it) | `argentic` | `--argentic-config FILE` |

L’[exemple de relecture](crates/argentic-runtime/examples/fixtures/cli-review.json) fait travailler Claude Code puis OpenCode sur un même fichier en lecture seule. Les deux utilisent les outils et les permissions d’Argentic. Ces profils nécessitent AgSDL 0.4.0, 0.5.0 ou le prototype d’entrée de flow. Le [guide de configuration](crates/argentic-runtime/HOST.md#claude-code-and-opencode) détaille les versions compatibles, l’accès aux modèles et les limites de chaque profil.

## Piloter une exécution depuis plusieurs clients

Sur Unix, lancez l’hôte avec `--serve --stop-on-exit` pour qu’une fermeture du
terminal client laisse le workflow actif. Chaque client se connecte avec
`argentic-host --connect --data DIR`. Tous les clients du même utilisateur
ont les droits de l’opérateur. Réservez ce répertoire privé à l’hôte.

- `capabilities` indique les harnais enregistrés et autorisés. `preflight` vérifie le workflow choisi.
- `changes` lit l’état et les demandes humaines. `subscribe` reprend au dernier curseur enregistré.
- [`session`](docs/harness-sessions.md) décrit l’activation et son instance. `response` relit le tour accepté.
- [`usage`](docs/usage.md) détaille les jetons, les coûts déclarés et les mesures manquantes par agent, modèle et harnais.
- [`--limits FILE`](docs/scheduling.md) règle les plafonds de concurrence. `capacity` affiche les places disponibles et les agents qui attendent.
- `--resume-after-restart` active la reprise des exécutions éligibles après un arrêt brutal de l’hôte.

Avant d’ouvrir une base existante avec cette version de développement,
arrêtez l’hôte et sauvegardez son répertoire privé. Les migrations
vers `standalone-022` ajoutent le journal des changements, le suivi de
l’horloge des demandes humaines, les catégories d’échec des exécuteurs
et les empreintes des conversations Codex pour isoler les exécutions d’un même hôte.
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

Chaque crate a son propre manifeste et son propre fichier de verrouillage. Lancez les tests et Clippy sur les crates modifiées avant d’ouvrir une pull request.

```sh
manifest=crates/argentic-runtime/Cargo.toml
cargo fmt --manifest-path "$manifest" --all --check
cargo clippy --locked --manifest-path "$manifest" --all-targets -- -D warnings
cargo test --locked --manifest-path "$manifest" --all-targets
```

[CI](.github/workflows/ci.yml) · [Changelog](CHANGELOG.md) · [Licence AGPL-3.0](LICENSE)
