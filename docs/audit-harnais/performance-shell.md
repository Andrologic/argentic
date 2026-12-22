# Coût du shell isolé sous Linux

**Sur la version intégrée, le temps médian des appels répétés à
10 000 fichiers baisse de 11,55 %, de 715,0 à 632,4 ms.** La version
isolée du cache avait donné un gain de 13,45 % lors de la première
mesure. Les deux séries utilisent des dépôts neufs et leur propre
passage de référence.

## Après intégration, le 22 décembre 2026

La [validation des projets](validation-projets.md) reprend le binaire
de référence de `abb206d` après contrôle de son empreinte. Le candidat
contient le code du harnais et du runtime de `291dd14`, compilé en
`release` sans instrumentation et sans l’option Rust. Le témoin exécute
une seconde fois la référence sur un autre dépôt neuf. Un gain positif
indique un temps plus court. Les temps sont des médianes en millisecondes.

| Fichiers | Appels | Référence | Intégration | Témoin | Gain de l’intégration | Blocs gagnés |
|---:|:---|---:|---:|---:|---:|---:|
| 1 | Premier | 75,59 | 76,01 | 76,18 | −0,55 % | 14/32 |
| 1 | Suivants | 57,82 | 57,34 | 57,74 | +0,83 % | 18/32 |
| 1 000 | Premier | 213,69 | 215,04 | 212,67 | −0,63 % | 14/32 |
| 1 000 | Suivants | 117,13 | 110,58 | 114,54 | +5,59 % | 29/32 |
| 10 000 | Premier | 1 473,22 | 1 441,25 | 1 457,97 | +2,17 % | 7/8 |
| 10 000 | Suivants | 714,96 | 632,37 | 725,67 | +11,55 % | 8/8 |

Les [huit blocs initiaux](mesures-shell/integration.jsonl) couvrent les
trois tailles. Le protocole ajoute [24 blocs à un fichier](mesures-shell/integration-petit.jsonl).
À 1 000 fichiers, les huit premiers blocs indiquaient un ralentissement
de 7,55 % au démarrage. Le témoin ralentissait de 4,68 %. Ce dépassement
de la tolérance a motivé [24 blocs supplémentaires](mesures-shell/integration-moyen.jsonl).
Ces blocs seuls indiquent un gain de 2,27 % au premier appel. Le tableau
conserve tous les blocs, y compris les huit premiers.

Au total, 216 dépôts et 1 080 commandes ont été mesurés. La charge
moyenne sur une minute variait de 3,1 à 7,6. À 10 000 fichiers, le
gain sur les appels répétés reste entre 11,44 et 12,36 %
en retirant successivement chacun des huit blocs. Le gain face au
témoin atteint 12,86 %. Les [seuils du cadrage](projets-independants.md)
sont respectés sur cette machine. Chaque bloc alterne l’ordre des
versions et mesure un premier appel puis quatre appels répétés.

## Mesure de bout en bout du 21 décembre 2026

La version `d17b740` réunit le cache d’identifiants Git limité au travail
et la recherche par table de hachage dans les chemins admis pour l’appel.
La référence est `abb206d`.

Médianes en millisecondes sur [huit blocs sans instrumentation](mesures-shell/total.jsonl)
en mode `release`. Chaque colonne regroupe huit premiers appels ou
32 appels suivants par taille. Le témoin exécute une seconde fois la
référence sur un dépôt neuf. Un gain positif indique un temps plus court.

| Fichiers | Appels | Référence | Candidat | Témoin | Gain du candidat |
|---:|:---|---:|---:|---:|---:|
| 1 | Premier | 76,4 | 77,0 | 78,0 | −0,72 % |
| 1 | Suivants | 58,7 | 58,8 | 59,6 | −0,05 % |
| 1 000 | Premier | 222,6 | 211,9 | 223,7 | +4,79 % |
| 1 000 | Suivants | 117,2 | 112,1 | 117,5 | +4,35 % |
| 10 000 | Premier | 1 433,7 | 1 399,9 | 1 394,7 | +2,35 % |
| 10 000 | Suivants | 711,8 | 616,1 | 703,7 | +13,45 % |

**Charge concurrente.** À 10 000 fichiers, le candidat gagne dans les huit
blocs sur les appels répétés, face aux deux passages de référence. Le gain
face au témoin vaut 12,45 %. La charge moyenne sur une minute a varié de
4,1 à 6,0. Certaines compilations se déroulaient en parallèle, limitées
pour ce projet à deux tâches sur les cœurs 15 et 16 pendant cette série.
Le premier bloc comprend un premier appel de référence à 2 923 ms. Toutes
les valeurs sont conservées. En retirant tour à tour chacun des huit blocs
pour tester la sensibilité du résultat, le gain sur les appels répétés
reste entre 12,67 et 13,60 %.

**Petit dépôt.** La [série complémentaire de 24 blocs](mesures-shell/petit.jsonl)
à un fichier donne 76,26 puis 75,50 ms au premier appel et 57,62 puis
57,54 ms aux suivants. Sur l’ensemble des 32 blocs, le premier appel passe
de 76,35 à 75,60 ms. Les appels suivants passent de 57,92 à 57,99 ms,
soit 0,12 % de temps en plus.

## Coût des quatre phases

Sur [quatre blocs instrumentés](mesures-shell/phases.jsonl), les temps
sont des médianes en millisecondes, dans l’ordre référence puis candidat.
Le [correctif de mesure](prototypes/temps-shell.patch) chronomètre la
copie, la préparation des objets et de la vue Git, l’exécution sous
Bubblewrap avec contrôles de budget, puis la publication. Cette dernière
inclut la nouvelle vérification des droits, la recherche des changements
et le nettoyage.

| Fichiers | Appels | Copie | Projection Git | Exécution | Publication |
|---:|:---|---:|---:|---:|---:|
| 1 | Premier | 0,8 → 0,9 | 47,5 → 46,3 | 22,3 → 22,4 | 1,7 → 1,6 |
| 1 | Suivants | 0,6 → 0,6 | 29,4 → 28,8 | 22,3 → 22,3 | 1,7 → 1,5 |
| 1 000 | Premier | 25,7 → 25,9 | 135,4 → 130,7 | 30,2 → 28,9 | 23,8 → 22,6 |
| 1 000 | Suivants | 11,9 → 12,4 | 49,6 → 40,0 | 27,5 → 28,0 | 21,8 → 23,2 |
| 10 000 | Premier | 128,5 → 128,1 | 909,4 → 898,0 | 89,7 → 88,3 | 232,3 → 233,3 |
| 10 000 | Suivants | 112,7 → 114,5 | 243,9 → 142,6 | 88,8 → 88,3 | 233,6 → 249,4 |

Sur les appels répétés à 10 000 fichiers, la projection Git baisse de
41,5 %. **La publication prend 15,8 ms de plus** dans cette série.
Le nettoyage reste voisin de 115 ms. L’origine du surcoût de publication
n’est pas établie. La médiane totale passe de 684,4 à 602,8 ms (−11,92 %).
Les médianes ne s’additionnent pas et le trajet complet inclut aussi le
retour à l’hôte. Seul le binaire instrumenté de `abb206d` comporte les
[chronomètres de relecture](prototypes/relecture-shell.patch) par fichier.
Ces lectures d’horloge peuvent majorer le coût de référence de la
projection. La décision repose sur les mesures sans instrumentation.

## Pourquoi ces deux changements

Le [profil initial](mesures-shell/relecture.jsonl) de `abb206d` isole la
seconde lecture des fichiers suivis et le calcul des identifiants Git.
Pour 10 000 fichiers, la médiane des seize appels répétés atteint
764,7 ms. La projection Git prend 277,5 ms, dont 89,9 ms de relecture et
de calcul. La part médiane de cette opération, calculée appel par appel,
est de 11,5 %. À 1 000 fichiers, elle est de 6,8 % (8,7 ms).

**Cache seul (`d7ef6b6`).** Sur [huit blocs sans instrumentation](mesures-shell/cache-total.jsonl),
les appels répétés à 10 000 fichiers passent de 740,2 à 654,3 ms
(−11,6 % de temps). Le candidat gagne dans les huit paires et le premier
appel varie de −0,3 %. À un fichier, le premier appel ralentit de
6,5 %, au-delà de la tolérance. Ce constat a motivé [24 blocs supplémentaires](mesures-shell/cache-petit.jsonl).
Sur ces seuls blocs, le ralentissement est de 0,9 % au premier appel et
de 0,1 % aux suivants. Les 32 blocs réunis donnent +2,3 % et +0,2 %.

**Recherche des chemins admis.** Avec le cache seul, la
[série instrumentée](mesures-shell/cache-phases.jsonl) montre une baisse
du temps de projection Git de 248,1 à 165,2 ms sur les appels répétés à
10 000 fichiers.
Sous cette charge plus faible, le gain total varie de 9,25 % à 11,65 %
selon le passage de référence. J’ai donc testé une autre économie dans
la même boucle. Le filtre vérifie l’appartenance de chaque chemin de
HEAD puis de l’index à l’ensemble admis. Un `HashSet` remplace le
`BTreeSet` pour ces recherches. L’ensemble est reconstruit à chaque
appel. L’ordre de vérification des chemins, les limites et l’ordre des
vues produites restent inchangés. Chaque variante est comparée à
`abb206d`. Soustraire les gains de deux séries soumises à des charges
différentes ne permet pas de mesurer l’effet propre de ce changement.

Dans une [comparaison directe sur quatre blocs](mesures-shell/chemins.jsonl),
A et W utilisent le cache seul, B ajoute le `HashSet`. Sur les appels répétés à
10 000 fichiers, la projection Git passe de 164,4 à 141,3 ms. Elle est
plus rapide dans les quatre blocs. Le total passe de 618,4 à 596,2 ms,
soit 3,58 % de gain. Il baisse dans trois blocs sur quatre et le témoin
est à 619,0 ms.

## Ce qui reste en mémoire

La [copie](../../crates/argentic-harness/src/tools/shell/workspace.rs)
recrée des fichiers isolés et recalcule leur empreinte SHA-256 à chaque
commande. La [projection](../../crates/argentic-harness/src/tools/shell/git/checkout.rs#L250)
consulte le cache seulement pour un fichier admis dans cette copie, après
filtrage du chemin et des modes Git. La clé associe l’empreinte au format
Git du dépôt, distingué par la longueur de l’identifiant SHA-1 ou SHA-256.
La valeur est l’identifiant du blob. Avant insertion, la projection
vérifie l’empreinte sur les octets qui ont servi au calcul du blob.

Le [cache du travail](../../crates/argentic-harness/src/tools/shell/git.rs#L131)
partage un plafond de 16 384 entrées entre toutes ses racines. Ce plafond
couvre le cas mesuré et limite la mémoire si les contenus changent
souvent. Une fois plein, il conserve les entrées acquises et relit les
copies qui lui sont inconnues. Il ne contient aucun chemin, octet de fichier
ou droit d’accès. Les permissions, les exclusions, HEAD, l’index et le
choix des objets à exposer sont réévalués. Les contrôles de publication
restent inchangés.

Le gain concerne surtout les fichiers suivis dont le contenu se répète.
Le cas chronométré utilise des commandes de lecture et inclut le contrôle
de publication d’une copie accessible en écriture. Les dépôts qui
dépassent la capacité, les gros fichiers, les changements massifs et
les autres systèmes de fichiers n’ont pas fait l’objet de cette mesure.

## Comment reproduire la mesure

Le [banc](performance_shell.py) réutilise [la sonde Git](projection.py).
Chaque passage démarre un hôte et un dépôt jetable. Le fournisseur simulé
sur la boucle locale impose cinq appels. Chacun exécute `git status` sur
`job.ini`, puis lit HEAD, l’index et le fichier de travail. Le banc exige
le statut `MM`, les valeurs 38, 56 et 71 dans cet ordre, une vue filtrée
et le code de sortie zéro. Les fichiers supplémentaires sont suivis,
distincts et répartis entre vingt répertoires. Chacun occupe 1 Kio.

Le temps total va d’une requête au fournisseur simulé à la suivante. Il
inclut la préparation, Bubblewrap, Git, la publication et le retour de
l’outil. La création du dépôt et le démarrage de l’hôte précèdent le
premier intervalle. Le cache de pages du noyau reste actif.

Chaque bloc de comparaison contient trois passages par taille. A désigne
la référence, B le candidat et W un second passage du binaire A sur un
autre dépôt. Les ordres successifs sont `ABW`, `BAW`, `WAB` et `WBA`. Le témoin
suit la paire dans les deux premiers blocs et la précède dans les deux
suivants. La charge moyenne sur une minute est relevée avant chaque
passage. Elle inclut les travaux concurrents sur l’hôte et ne permet
pas de les attribuer à un agent.

La médiane des premiers appels prend une valeur par dépôt. La médiane
des suivants regroupe les appels 2 à 5. Le gain publié est
`100 × (1 − médiane B / médiane A)`. La colonne `gain_W%` du script
compare W à A pour estimer les variations de la référence. Le gain du
candidat face au témoin vaut `100 × (1 − médiane B / médiane W)`.
Une victoire par bloc compare les médianes de chaque dépôt. Les quatre
répétitions sur un même dépôt ne sont pas indépendantes.

### Compilation

Linux ARM64, noyau `7.0.0-1025-nvidia`, ext4, Git 2.43.0, Bubblewrap
0.9.0, Rust 1.97.0 et Python 3.12. Affinité des mesures sur les cœurs
5 à 9 de cet hôte. Adapter cette liste à la machine. Lancer les
commandes à la racine du dépôt avec un répertoire temporaire sur le
même système de fichiers que celui des essais. Les correctifs de
chronométrage s’appliquent uniquement aux copies de compilation.
Les chemins de compilation peuvent modifier les empreintes des binaires.

```bash
set -eu
audit=$PWD/docs/audit-harnais
tmp=$(mktemp -d)
export CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$tmp/target"
build_host() {
    cargo build --locked --release --bin argentic-host \
        --manifest-path "$tmp/$1/crates/argentic-runtime/Cargo.toml"
    cp "$CARGO_TARGET_DIR/release/argentic-host" "$tmp/$2"
}
for side in A cache B; do
    case "$side" in
        A) rev=abb206d ;;
        cache) rev=d7ef6b6 ;;
        B) rev=d17b740 ;;
    esac
    mkdir "$tmp/$side"
    git archive "$rev" crates | tar -xm -C "$tmp/$side"
    build_host "$side" "$side-host"
    (cd "$tmp/$side" && git apply "$audit/prototypes/temps-shell.patch")
    if [ "$side" = A ]; then
        (cd "$tmp/A" && git apply "$audit/prototypes/relecture-shell.patch")
    fi
    build_host "$side" "$side-profile"
done
```

### Mesure et recalcul

```bash
measure_shell() {
    taskset --cpu-list 5-9 python3 -B "$audit/performance_shell.py" "$@"
}
measure_shell "$tmp/A-profile" --profile checkout --rounds 4 > "$tmp/relecture.jsonl"
for side in cache B; do
    prefix=
    if [ "$side" = cache ]; then prefix=cache-; fi
    measure_shell "$tmp/A-host" "$tmp/$side-host" --rounds 8 > "$tmp/${prefix}total.jsonl"
    measure_shell "$tmp/A-host" "$tmp/$side-host" --rounds 24 --sizes 1 > "$tmp/${prefix}petit.jsonl"
    measure_shell "$tmp/A-profile" "$tmp/$side-profile" --profile shell --rounds 4 > "$tmp/${prefix}phases.jsonl"
done
measure_shell "$tmp/cache-profile" "$tmp/B-profile" --profile shell --sizes 10000 --rounds 4 > "$tmp/chemins.jsonl"
```

Pour recalculer les résultats archivés sans compiler ni lancer le shell,
exécuter les commandes suivantes à la racine du dépôt. Remplacer
`runs` par le répertoire temporaire pour analyser un nouveau relevé.

```bash
audit=docs/audit-harnais
runs=$audit/mesures-shell
for file in "$runs"/*.jsonl; do
    printf '%s\n' "$file"
    python3 -B "$audit/performance_shell.py" --summary "$file"
done
python3 -B "$audit/performance_shell.py" --summary "$runs/total.jsonl" "$runs/petit.jsonl"
python3 -B "$audit/performance_shell.py" --summary "$runs/cache-total.jsonl" "$runs/cache-petit.jsonl"
python3 -B "$audit/performance_shell.py" --summary "$runs/integration.jsonl" \
    "$runs/integration-petit.jsonl" "$runs/integration-moyen.jsonl"
```

Pour refaire la vérification d’intégration, compiler aussi l’hôte de
`291dd14` avec `build_host` et lancer les trois séries sans instrumentation.

```bash
mkdir "$tmp/integre"
git archive 291dd14 crates | tar -xm -C "$tmp/integre"
build_host integre integre-host
measure_shell "$tmp/A-host" "$tmp/integre-host" --rounds 8 > "$tmp/integration.jsonl"
measure_shell "$tmp/A-host" "$tmp/integre-host" --rounds 24 --sizes 1 > "$tmp/integration-petit.jsonl"
measure_shell "$tmp/A-host" "$tmp/integre-host" --rounds 24 --sizes 1000 > "$tmp/integration-moyen.jsonl"
```

### Contrôles fonctionnels

Les 24 tests unitaires ciblés et les 13 tests d’intégration ont réussi.
Les deux chronométrages Rust marqués `ignore` restent facultatifs.
Le [test du cache](../../crates/argentic-harness/src/tools/shell/git/checkout.rs#L541)
couvre la séparation des formats, une lecture évitée, une empreinte
incohérente et la saturation. Le [scénario de changement de droits](../../crates/argentic-harness/tests/workspace_tools.rs#L2154)
remplace un fichier sur l’hôte en conservant taille et date, ajoute une
exclusion et retire un droit de lecture dans le même travail. Il vérifie
la disparition des chemins et des anciens objets, le refus d’écriture
puis la publication après rétablissement des droits. L’index de l’hôte
reste intact. Les autres tests couvrent notamment les changements de HEAD
et d’index entre deux commandes et les conflits de publication.

Les dix [scénarios de visibilité](sondes_visibilite.py) donnent les
résultats attendus. Les 160 comparaisons avec Git concordent sur huit
dépôts croisant format, objets libres ou regroupés et réapparition d’un
fichier supprimé de l’index. Les deux contrôles sans dépôt et sans
index réussissent aussi. Un dernier scénario compare à l’octet près le texte
des réponses du shell pendant une publication, des changements externes
de HEAD, d’index et d’exclusions, puis le passage au format SHA-256. Avec
1 025 blobs distincts, une confusion entre formats dépasserait la limite
de 1 024 extractions et provoquerait un repli observable. Les fournisseurs
sont simulés sur la boucle locale.

```bash
manifest=crates/argentic-harness/Cargo.toml
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0
cargo fmt --manifest-path "$manifest" -- --check
cargo clippy --locked --manifest-path "$manifest" --lib --tests -- -D warnings
ARGENTIC_REQUIRE_BWRAP=1 cargo test --locked --manifest-path "$manifest" \
    --lib --test workspace_tools -- --test-threads=1 \
    tools::shell::git:: tools::shell::workspace:: tools::shell::dispatch_tests:: \
    shell_git_ shell_ignores_aliased shell_builds_twice shell_publishes_regular \
    shell_stops_on_staging shell_skips_sensitive shell_keeps_allowed \
    shell_refuses_private shell_validates_additional shell_isolates_host
python3 -B "$audit/sondes_visibilite.py" --notices "$tmp/B-host"
python3 -B "$audit/performance_shell.py" "$tmp/A-host" "$tmp/B-host" --controls
```
