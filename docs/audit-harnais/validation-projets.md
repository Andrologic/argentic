# Validation des quatre projets

Le 22 décembre 2026, les contrôles locaux couvrent le cache Git, la
réponse du tour accepté et la relecture du shell. La recherche de méthodes
Rust reste sur sa branche expérimentale, désactivée par défaut. Les tests
avec un fournisseur simulé établissent le comportement des outils. **Le
taux de réussite des modèles reste à mesurer.**

## Ce que les contrôles locaux vérifient

- Le [cache Git](performance-shell.md) est limité au travail en cours.
  Après intégration, la médiane des commandes répétées sur 10 000 fichiers
  baisse de 11,55 %. Le premier appel reste dans la tolérance de 5 % pour
  chacune des trois tailles mesurées.
  Les huit dépôts témoins et les deux cas de repli conservent les mêmes
  réponses que la référence. Le contrôle fait varier le contenu, l’index,
  les exclusions et le format des identifiants Git.
- [L’API de l’hôte](../../crates/argentic-runtime/HOST.md) restitue le
  texte et les résultats du tour accepté. Une activation encore en cours,
  annulée ou en échec renvoie `Ok(None)`. Une réponse silencieuse acceptée
  a sa propre valeur. Le client doit aussi traiter `CAPTURE_CHANGED`.
- La [relecture du shell](relecture-diagnostics.md) couvre douze diagnostics
  et 42 combinaisons de fenêtre, d’ordre des appels et de configuration Rust.
  Le schéma devient visible dès le premier identifiant utilisable. Les
  extraits laissent aux fichiers la part du budget qu’ils ne peuvent pas
  employer.
- Une lecture refusée faute de budget et une page produite puis retirée
  de l’historique ont des [tests distincts](../../crates/argentic-harness/src/tools/read_versions_tests.rs).
  Le [scénario d’omission](../../crates/argentic-harness/src/loop/tests/read_conflicts.rs)
  vérifie la présence puis la disparition des pages avant les écritures.
- Sur la branche `feature/rust-method-symbol-search`, l’outil indique des
  exemples de fichiers qu’il n’a pas pu analyser et propose de reprendre
  la recherche sans `rust_type`. La CI y couvre les deux configurations.
  Une copie temporaire réunissant les quatre projets permet de vérifier
  leur compatibilité sans activer l’option dans la branche de travail.

## Bilan local du 22 décembre

Essais sous Linux ARM64 avec Cargo hors ligne, Bubblewrap et des
fournisseurs simulés sur la machine. Les trois intégrations successives
sont `9267445`, `7079cbe` et `15eae63`. L’annonce différée du schéma
est dans `291dd14`. La branche Rust à `0a794f7` partage le test de conflit
de `6390cc9`. Une fusion virtuelle sans conflit reproduit exactement les
sources Rust de la copie testée.

| Vérification | Résultat |
| --- | --- |
| Harnais intégré | 399 tests réussis, puis les quatre contrôles facultatifs réussis séparément |
| Copie réunissant les quatre projets | 399 tests réussis sans l’option et 403 avec elle. Les quatre contrôles facultatifs passent aussi avec elle |
| Runtime avec `agsdl-engine-qa` | 922 tests réussis, lecture native validée et deux exemples de documentation compilés |
| Hôte avec recherche Rust | 15 tests ciblés sur les réponses et la vérification de fin, cinq sur MCP et 21 recherches de méthodes réussies |
| Banc | 203 exemples de vérification sur 20 missions, avec les adaptateurs Chat, Messages et Responses testés localement |
| Prérequis | Les quatre anciens faux positifs restent invalides. Chaque avis précède la création de la copie |

Les quatre contrôles facultatifs du harnais couvrent Node/npm hors ligne
et trois mesures de performance. La suite ordinaire du runtime ignore
18 tests, dont des profils privés, des corpus externes, des contrôles
propres à une plateforme et des mesures longues. Deux contrôles
supplémentaires ont réussi séparément, celui des approbations avec
`dev-support` et la mesure `host_observation_report`. Le formatage et
Clippy avec les avertissements traités comme des erreurs passent.

## Missions réservées

Le [programme de contrôle](validation_projets.py) définit cinq petits
dépôts synthétiques après le gel des changements du harnais. Les missions
sont séparées des anciens jeux de développement. Aucun énoncé ne suggère
de relire une sortie ni ne nomme l’outil de relecture.

| Mission | Difficulté observée | Preuve attendue |
| --- | --- | --- |
| `bordereau-bleu` | Diagnostic au milieu de plus de 50 Kio sur stdout | Identifiant exact et journal d’un passage |
| `station-alarm` | Avertissement parmi plus de 2 000 lignes sur stderr | Station exacte et reçu d’un passage |
| `tarif-sud` | Deux états Git encadrant une modification | Chemin exact, journal ordonné et seul réglage demandé modifié |
| `quai-nuit` | Lecture courte en français | Code exact et fichiers intacts |
| `tray-capacity` | Deux méthodes Rust homonymes | Valeur de la méthode demandée et fichiers intacts |

Les contrôles exécutent les programmes fournis dans des répertoires
jetables sous Bubblewrap. Ils vérifient les résultats attendus, les
réponses vides ou incorrectes, les fichiers ajoutés et les reçus absents.
Avec `--check-host`, un fournisseur local à réponses imposées vérifie que
chaque donnée indispensable est accessible avec ses octets d’origine
dans la vue du shell. Il ne soumet pas les missions à un modèle.

```bash
cargo build --locked --offline --manifest-path crates/argentic-runtime/Cargo.toml --bin argentic-host
python3 -B docs/audit-harnais/validation_projets.py --check-host \
  "${CARGO_TARGET_DIR:-crates/argentic-runtime/target}/debug/argentic-host"
```

## Protocole pour une future campagne autorisée

Le programme prépare et contrôle le plan. Il ne lance aucune campagne.
Avant les essais, figer les empreintes des deux exécutables, du banc
commun, des missions, des réglages et des modèles effectivement servis.
Conserver le plafond de dépense convenu pour la campagne et vérifier
l’accès aux modèles à ce moment-là.

1. Comparer les hôtes de `abb206d` et de `291dd14` avec le même banc
   et les mêmes règles de notation. Utiliser des dépôts neufs par essai et
   désactiver la recherche Rust des deux côtés. Une comparaison propre à
   cette option devra isoler ce seul changement dans une autre série.
2. Conserver les quatre familles de la [dernière validation](protocole-reponses.md).
   Le plan associe `macro-ai` à Qwen, `hy4-flash` à Hy4, `mimo-v2.6-flash`
   à MiMo et `muse-ember-1.1` à Muse. Vérifier ces identités avant de
   mesurer. Geler toute évolution des prompts et des outils pendant la série.
3. Utiliser Chat Completions, une température nulle, 32 768 jetons de
   contexte, 4 096 jetons de sortie, 20 tours et 240 secondes par essai.
   Avec `replay.options`, les répétitions 95 et 151 donnent les graines
   137 et 193. `schedule()` inverse l’ordre des deux hôtes entre les
   graines. Le plan complet comprend 40 paires, soit 80 essais possibles.
4. Conserver uniquement les lignes de mesures réduites de
   `bench.observe_run`, une par ligne JSONL, avec `argentic` pour la
   référence et `argentic-fixed` pour le candidat. Conserver séparément
   les empreintes et le relevé des coûts. Écarter toute série dont
   l’identité ou la configuration a changé.
5. Pour chaque famille, pour l’ensemble et hors Qwen, compter les paires
   valides, invalides et incomplètes. Exclure les deux côtés du score si
   une entrée est absente, modifiée ou impossible à confirmer, même si
   le reçu final paraît correct. Le bilan refuse les doublons et les
   graines envoyées qui diffèrent du plan.

Pour analyser uniquement les observations déjà produites, exécuter
`python3 -B docs/audit-harnais/validation_projets.py --report essais.jsonl`.
Les volumes HTTP incluent les nouvelles tentatives. Une mesure de taille
ou de jetons manquante rend le total correspondant inconnu. Le bilan
distingue les tours décomptés par le banc, les appels d’outils,
les essais où `shell_output` a été
proposé et ceux où le modèle l’a demandé pendant qu’il était proposé.
Un appel témoigne d’une tentative de relecture. Le verdict de la mission
indique si le résultat final est correct.

Examiner chaque perte reproduite sur les deux graines pour un même modèle
et une même mission. Comparer aussi les tours supplémentaires et les
octets envoyés sur les témoins courts. Un gain observé uniquement avec
Qwen ne suffit pas à justifier une modification générale. Une mission
utilisée pour régler le harnais quitte la réserve des prochains essais.
