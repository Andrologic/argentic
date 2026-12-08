# Argentic

Argentic valide et exécute des workflows [AgSDL](https://github.com/Andrologic/AgSDL). Un workflow peut faire intervenir des agents et des personnes. Le runtime conserve l’état des exécutions, leurs décisions et leurs reçus dans SQLite.

| Crate | Rôle |
| --- | --- |
| [argentic-core](crates/argentic-core/README.md) | Validation, compilation et transitions AgSDL, sans stockage ni exécution. |
| [argentic-runtime](crates/argentic-runtime/README.md) | Moteur natif, stockage SQLite, API Rust et binaire `argentic-host`. |
| [argentic-harness](crates/argentic-harness/README.md) | Boucle d’agent, fournisseurs de modèles locaux ou hébergés, outils et confinement. |

Le cœur prend en charge les éditions AgSDL 0.3.0, 0.4.0 et 0.5.0, ainsi que le prototype d’entrée de flow. Consultez le profil natif de l’hôte pour les capacités disponibles selon l’édition et le fournisseur. [Profil natif](crates/argentic-runtime/HOST.md#support-matrix)

## Essayer l’hôte autonome

Depuis la racine du dépôt, installez le binaire et ouvrez le scénario d’approbation fourni. Il fonctionne sans fournisseur de modèles.

```sh
cargo install --locked --path crates/argentic-runtime
demo=$(mktemp -d)
mkdir "$demo/workspace"
fixtures="$PWD/crates/argentic-runtime/examples/fixtures"
argentic-host --data "$demo/data" --workspace "$demo/workspace" \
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

Pour lancer un agent avec un modèle local ou hébergé, suivez le guide du harness. Les choix de configuration, le confinement des outils et les mesures d’évaluation sont documentés dans le dépôt. [Démarrage du harness](crates/argentic-harness/README.md) · [Documentation](docs/)

## Contribuer

Chaque crate a son propre manifeste et son propre fichier de verrouillage. Lancez les tests et Clippy sur les crates modifiées avant d’ouvrir une pull request.

```sh
manifest=crates/argentic-runtime/Cargo.toml
cargo fmt --manifest-path "$manifest" --all --check
cargo clippy --locked --manifest-path "$manifest" --all-targets -- -D warnings
cargo test --locked --manifest-path "$manifest" --all-targets
```

[CI](.github/workflows/ci.yml) · [Changelog](CHANGELOG.md) · [Licence AGPL-3.0](LICENSE)
