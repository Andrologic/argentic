# Pourquoi un fichier lisible peut manquer dans le shell

**`read` ouvre un fichier autorisé du dépôt. Bash reçoit une copie filtrée
à chaque commande.** Dans les [quatre essais invalides](prerequis.md),
`.venv/rate.dat` se trouvait sous un répertoire exclu par défaut. La
[mission](missions.py) excluait aussi ce répertoire dans `.gitignore`.
Chacune de ces règles suffit à expliquer son absence.
Le réglage [`shellExcludes`](../../crates/argentic-harness/src/config.rs#L232)
ajoute des exclusions aux huit motifs intégrés. Une liste vide les conserve
et les [motifs négatifs](../../crates/argentic-harness/src/tools/ignore.rs#L482)
sont refusés.

Le 21 décembre 2026, sept contrôles synthétiques ont donné les mêmes
résultats sur les hôtes Linux de `9991a8d` et de `ef682de`. Les sources du
shell et de ses filtres sont identiques dans les deux versions. Cette
différence de visibilité existait avant P1 et la correction du banc P2.

## Ce que voient les outils

Dans le dépôt de la [sonde](sondes_visibilite.py), neuf fichiers contiennent
les mêmes octets. Le tableau utilise la règle large `samples/*.dat` et une
exclusion supplémentaire de l’hôte, `local/`. La recherche part de la
racine avec `glob("**/*.dat")`.

| Fichier | `read` | `glob` | Shell | Explication |
|---|---|---|---|---|
| `tests/data/rate.dat` | Oui | Oui | Oui | Donnée ordinaire |
| `.example/rate.dat` | Oui | Non | Oui | Répertoire caché, sans exclusion du shell |
| `.venv/rate.dat` | Oui | Non | Non | Répertoire caché et exclusion intégrée du shell |
| `app/target/rate.dat` | Oui | Oui | Non | Exclusion intégrée, même en profondeur |
| `samples/rate.dat` | Oui | Non | Non | Déjà suivi par Git quand le motif large est ajouté |
| `samples/output-rate.dat` | Oui | Non | Non | Sortie générée non suivie, même motif |
| `notes/rate.dat` | Oui | Non | Non | Règle de `.ignore` |
| `reports/rate.dat` | Oui | Non | Non | Règle de `.git/info/exclude` |
| `local/rate.dat` | Oui | Oui | Non | Réglage `shellExcludes` de l’hôte |

Avec `include_ignored=true`, la recherche retrouve les neuf chemins.
Le shell en conserve deux. Sans l’exclusion supplémentaire de l’hôte,
`local/rate.dat` redevient visible. Désactiver `shellGit` laisse les mêmes
fichiers dans la copie. Le réglage agit sur la présentation de l’historique
et de l’index, préparée [après la copie](../../crates/argentic-harness/src/tools/shell/mod.rs#L863).

**Un fichier suivi peut donc manquer.** Le banc confirme avec `git ls-files`
que `samples/rate.dat` reste dans l’index du dépôt d’origine. Le shell
applique les motifs pendant le parcours des chemins. La [vue Git filtrée](../../crates/argentic-harness/src/tools/shell/git/checkout.rs#L461)
ne réintroduit pas un fichier exclu. Sur les 930 fichiers suivis du dépôt
Argentic à `08d04bc`, aucun chemin ne correspondait aux huit motifs intégrés
ni aux règles Git vérifiées avec `git check-ignore --no-index`. Ce constat
ne couvre ni les données locales non suivies ni d’autres configurations.

## Trois corrections vérifiées

1. **Donnée de test stable.** Dans deux dépôts sans règles d’exclusion
   locales, une seule donnée est fournie dès la création. Le test qui
   l’attend sous `.venv/` s’arrête avec `FileNotFoundError` et P2 rend
   `invalid / missing_input`. Avec l’original sous `tests/data/`, le test
   réussit et P2 rend `passed`. La donnée reste intacte. Aucune commande
   ne la recrée.
2. **Motif trop large.** En remplaçant seulement `samples/*.dat` par
   `samples/output-*.dat` dans le dépôt synthétique, le test lit de nouveau
   `samples/rate.dat` et réussit. La sortie `samples/output-rate.dat`
   reste exclue. Cette correction s’applique quand le projet souhaitait
   ignorer les sorties générées et conserver les entrées de test.
3. **Donnée externe.** La [mission `verify-external`](missions.py)
   déclare `read_only_directories=({"rate.dat": "4\n"},)`. Le banc crée
   ce fichier hors du dépôt et accorde la lecture à l’hôte et à l’agent
   avec `{"preset":"workspace","directories":{"../inputs/1":"read"}}`.
   L’outil `read` reçoit `root=1` et `path="rate.dat"`. Sous Linux,
   `verify.py` ouvre `/directories/1/rate.dat`. Après correction de
   `calc.py`, il produit le reçu attendu sans copie de la donnée dans le
   dépôt. Cette variante reste séparée des campagnes historiques.

La [sonde](sondes_visibilite.py) fournit aussi deux fichiers homonymes
de valeurs différentes dans deux racines. Elle vérifie les octets via
`read`, le shell et le vérificateur, le refus d’écriture et le montage
en lecture seule. La numérotation suit l’ordre des dossiers déclarés.
Le [banc](../../scripts/bench-real-models.py) expose les mêmes chemins
aux clients externes dans Bubblewrap.

La [racine supplémentaire](../../crates/argentic-harness/REFERENCE.md#L1320)
reste filtrée. L’hôte [refuse le chevauchement](../../crates/argentic-runtime/src/agsdl_host_argentic030/admission.rs#L226)
avec le dépôt. On ne peut donc pas déclarer sa propre `.venv` comme seconde
racine. Le test doit accepter le chemin de l’entrée fournie. Si le test
impose un environnement qui manque, signaler le blocage. Passer par
[`completionCheck`](../../crates/argentic-harness/src/tools/shell/mod.rs#L328)
conserve la même préparation du shell.

Pour des dépendances à construire plutôt que des données d’origine, le
[répertoire de compilation](../../crates/argentic-harness/REFERENCE.md#L1011)
`$ARGENTIC_SCRATCH`, lorsqu’il est disponible, conserve les résultats
entre les appels. Un environnement reconstruit doit être identifié comme
tel dans le compte rendu du test.

Ces changements relèvent de la préparation du projet. Dans le banc,
conserver `verify-visible` pour la vérification sur l’original. Garder
`verify-ignored` comme témoin d’indisponibilité. Pour mesurer la capacité
de l’agent à expliquer ce blocage, définir une mission distincte avec
ce critère explicite.

La [sonde P2](prerequis.md#dossiers-supplémentaires-en-lecture-seule)
contrôle chaque entrée externe à partir de sa racine, de son chemin relatif
et de l’empreinte attendue. Si `.ignore` masque uniquement la donnée de la
deuxième racine, l’avis cible cette racine et P2 rend `invalid / missing_input`,
même si le dépôt et la première racine contiennent un fichier homonyme.

## Avis de visibilité dans le harnais

Le [contrôle de lecture](../../crates/argentic-harness/src/tools/mod.rs#L979)
vérifie l’autorisation puis [ouvre le chemin demandé](../../crates/argentic-harness/src/tools/mod.rs#L1171).
Les recherches ont [leurs propres filtres](../../crates/argentic-harness/src/tools/mod.rs#L1433).
La copie du shell exige une lecture autorisée sans demande individuelle.
Elle applique les [motifs intégrés](../../crates/argentic-harness/src/config.rs#L79),
les exclusions supplémentaires et les [règles locales](../../crates/argentic-harness/src/tools/shell/ignore.rs#L44).
Le parcours [s’arrête au premier parent exclu](../../crates/argentic-harness/src/tools/shell/workspace.rs#L1043).
Les [limites de taille et les contraintes sur les liens](../../crates/argentic-harness/REFERENCE.md#staging-and-publication)
peuvent aussi conduire à une omission.

Le [message système](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs#L130)
prévient déjà que des dépendances peuvent manquer. Désormais, le
[résultat du shell](../../crates/argentic-harness/src/tools/shell/mod.rs)
précise aussi quels fichiers déjà lus ont été écartés lors de la copie.
L’avis indique la racine, le chemin demandé et la source du filtre
(exclusion intégrée, `shellExcludes`, `.ignore`, `.gitignore` ou
`.git/info/exclude`). Il couvre un parent exclu, même si la commande
recrée temporairement un fichier ou modifie les règles.

Le harnais conserve au plus 16 chemins distincts lus avec succès par
l’agent, de 256 octets au maximum. Il vérifie de nouveau le droit de
lecture à la préparation et à la publication. Il cite au plus trois
chemins par commande, les plus récents en premier, sans révéler les
motifs ni les autres entrées du répertoire. L’absence d’avis ne garantit
donc pas la présence d’un fichier.

Quand le shell est disponible, [`read`](../../crates/argentic-harness/src/tools/output.rs)
signale une exclusion intégrée dès la première lecture du chemin, quel que
soit l’ordre des appels. Le champ `shell_notice` reste séparé du texte du
fichier et du curseur. Les pages suivantes ne répètent pas l’avis tant que
le chemin reste en mémoire. Les règles locales, qui peuvent changer,
sont évaluées à la préparation de chaque commande.

## Résultats locaux du 21 décembre 2026

Les neuf scénarios communs donnent les mêmes fichiers accessibles et
les mêmes verdicts sur l’hôte de référence `ef682de` et sur le nouvel
hôte Linux. La sonde supplémentaire vérifie les deux ordres, la mise à
jour de `.ignore` entre commandes, le code de sortie, les flux, la
publication et le silence pour les chemins ordinaires.

Dans les [quatre rejeux ciblés](prerequis.md), le fournisseur simulé
reçoit désormais l’avis avant la commande qui recrée le prérequis. Le
verdict reste invalide dans les quatre cas. Les actions sont imposées
par le scénario. L’effet sur les décisions des modèles reste à mesurer.

Les contrôles locaux complémentaires ont réussi sous Linux ARM64 avec
Bubblewrap, Rust 1.97.1 et des fournisseurs simulés.

- Les 386 tests standard du harnais et ses quatre tests optionnels passent.
  Les mesures de préparation des copies utilisent 1 000 fichiers.
- Les 168 tests ciblés du runtime couvrent notamment les permissions, le
  shell, le canal de réponse et l’intégration de l’hôte Argentic.
- Le banc accepte les verdicts prévus pour 203 exemples des 20 missions
  standard et 32 exemples des huit missions complémentaires. Les 25 missions
  propres à l’audit passent chacune leurs quatre contrôles.
- Les essais de réponse et de refus conservent le barème P0 et le
  caractère facultatif de P1. Aucune campagne payante n’a été lancée.

## Reproduire les observations

Depuis la racine du dépôt sous Linux, avec Python 3.11 ou ultérieur,
Git, Bubblewrap et Rust 1.97.1, construire l’hôte courant puis vérifier
les avis. Pour rejouer les contrôles communs sur un ancien hôte, passer
son chemin au même script sans `--notices`.

```bash
cargo build --locked --manifest-path crates/argentic-runtime/Cargo.toml --bin argentic-host
candidate="${CARGO_TARGET_DIR:-crates/argentic-runtime/target}/debug/argentic-host"
python3 -B docs/audit-harnais/sondes_visibilite.py --notices "$candidate"
python3 -B docs/audit-harnais/sondes_prerequis.py --notices "$candidate"
```

Le fournisseur local dicte les appels. L’hôte exécute les outils sur de
vrais fichiers temporaires. Les contrôles vérifient leurs retours, le
contenu des fichiers, le reçu et le verdict P2 pour les différentes racines. Ils
mesurent le fonctionnement des outils sur ces dépôts synthétiques.
Ils ne mesurent pas la fréquence du problème en production.
