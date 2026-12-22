# Retrouver un diagnostic après une coupure

Projet 1 du [cadrage](projets-independants.md), base `abb206d`. Essais des
21 et 22 décembre 2026 sous Linux ARM64, profil Rust de test, avec
Bubblewrap et un fournisseur simulé.

**Les douze scénarios retrouvent la valeur attendue avec une seule exécution
de la commande.** Dans chaque cas, un deuxième travail qui reçoit le même
historique et réutilise le même registre ne peut pas résoudre la référence.
Le premier rapport reste en vie pendant ce contrôle.

## Ce que le fournisseur reçoit

La première coupure ajoute un `output_id` opaque au résultat shell si la
capture filtrée est disponible. La requête qui transmet le premier
identifiant utilisable annonce aussi `shell_output`. La définition reste
disponible pour la suite du travail. L’outil prend cet identifiant,
un flux (`stdout`, `stderr` ou `header`), une position facultative `offset`
en octets UTF-8 et un texte littéral facultatif `find` de 1 à 256 octets.
La recherche commence à la position demandée, zéro par défaut. L’extrait
commence à la première correspondance et contient au plus 512 octets de
texte, dans le budget de lecture du tour. Pour continuer, reprendre
`next_offset` sans `find`.

La [boucle](../../crates/argentic-harness/src/loop/shell_output.rs)
réutilise le descripteur du fichier temporaire de la première page.
La lecture du fichier est bornée à la taille de la capture. Les positions
des flux viennent du rendu filtré, même si le programme imprime les mêmes
libellés. Aucun chemin d’artefact ne figure dans les messages.

Une sortie encore complète dans l’historique ne consomme aucun octet du
quota. Lors de sa première réduction effective, la boucle en garde le
texte filtré en mémoire et débite le budget partagé de 64 Mio. Les
réductions suivantes réutilisent cette copie. L’index et les copies en
mémoire expirent à la fin du travail. Le rapport de l’hôte conserve les
fichiers initiaux pendant sa durée de vie habituelle.

Les aperçus conservent la référence. Un résumé ou un avis d’omission
reprend jusqu’à huit identifiants, du plus récent au plus ancien.
`previous_output_id` donne accès aux précédents du même groupe. Un test
retrouve quinze résultats après deux résumés et une omission.

## Mesures de bout en bout

La [sonde](../../crates/argentic-harness/tests/engine/shell_output.rs)
fournit au simulateur le préfixe du diagnostic. Le simulateur récupère
l’identifiant dans la requête reçue et construit sa réponse finale à
partir de l’extrait. Le test vérifie la valeur exacte, le nombre d’appels
et le contenu d’un fichier auquel la commande ajoute un octet à chaque
exécution. La commande termine avec le code 1. Les tailles des réponses
sont celles du JSON d’outil en octets UTF-8, métadonnées comprises.

| Coupure et valeur attendue | Flux | Source | Première réponse | Extrait |
| --- | --- | ---: | ---: | ---: |
| Première page, `DETAIL-897` | stdout | 70 022 | 50 251 | 636 |
| Première page, `DETAIL-897` | stderr | 70 022 | 50 248 | 636 |
| Historique, `missing option 872` | stdout | 12 820 | 12 935 | 634 |
| Historique, `missing option 872` | stderr | 12 820 | 12 932 | 634 |
| Ligne UTF-8 géante puis réduction, `écart[α]=492` | stdout | 72 042 | 50 248 | 632 |
| Ligne UTF-8 géante puis réduction, `écart[α]=492` | stderr | 72 042 | 50 245 | 632 |
| Plus de 2 000 lignes, `invalid=87` | stdout | 9 011 | 8 087 | 801 |
| Résumé sans identifiant fourni par le simulateur, `reason=583` | stderr | 12 038 | 12 131 | 633 |
| Omission de l’échange entier, `reason=583` | stdout | 12 038 | 12 134 | 633 |
| Nouvelle requête après réduction de la fenêtre, `reason=583` | stdout | 12 038 | 12 134 | 633 |
| Renouvellement du catalogue d’extensions, `invalid=87` | stdout | 9 011 | 8 087 | 801 |
| Limite de capture, `code=713` | stderr | 300 018 | 50 269 | 634 |

Les quatre premières lignes reprennent les diagnostics du cadrage.
Pour les deux essais sur l’historique
seul, quatre lectures séparent le shell de la relecture. Le détail reste
présent jusqu’au cinquième tour et disparaît au sixième. La fenêtre compte
22 000 jetons avec un seuil expérimental de 20 % et quatre tours protégés.
Le cas du résumé utilise 10 % et un seul tour protégé. Ces seuils servent
aux essais. Les réglages du harnais restent inchangés.

Lors de la reprise, le fournisseur annonce une fenêtre de 8 192 jetons
après avoir reçu une page complète. La réduction qui suit crée le premier
identifiant. La sonde vérifie que la requête réémise propose déjà l’outil.
Lors du renouvellement du catalogue, elle vérifie qu’il reste à la même
place, en un seul exemplaire, alors que le schéma d’une extension change.

## Partage entre fichier et extraits

La sonde utilise l’identifiant d’une vraie commande et envoie un appel
`read` avant ou après les extraits. Dans les deux ordres, elle vérifie
les positions UTF-8 et le curseur qui permet de poursuivre la lecture.
Un identifiant inconnu, ajouté à chaque lot, ne réserve aucun octet.

| Fenêtre en jetons | Budget partagé en octets | Extraits valides | Plafond par extrait | Octets du fichier |
| ---: | ---: | ---: | ---: | ---: |
| 32 768 | 9 216 | 0 | — | 9 216 |
| 32 768 | 9 216 | 3 | 512 | 7 680 |
| 16 384 | 1 024 | 7 | 109 | 261 |

Le simulateur fixe la consommation antérieure à 12 288 jetons et la
réserve de génération à 2 048. À budget constant, trois extraits coûtent
au plus 1 536 octets aux fichiers. Avant correction, le fichier n’obtenait
que 2 304 octets dans ce même essai. Pour les petits budgets, la boucle
cherche à conserver 256 octets par fichier et de quoi lire un caractère
UTF-8 par extrait. Une page trop petite pour l’avis de continuation et
du texte peut encore être refusée. Les arguments de chaque appel et les
métadonnées JSON ont un coût distinct.

En laissant cette fois le harnais estimer la requête entière, j’ai
rejoué les 42 essais de la revue sur une copie réunissant les quatre
projets. Chaque ligne couvre un fichier seul puis trois lots testés
dans les deux ordres. La commande émet 75 000 octets, le fichier en
contient 55 000 et les numéros de ligne sont activés. Les valeurs sont
les octets de `text` du résultat `read`, avant encodage JSON.

| Fenêtre | Recherche Rust | Fichier seul | 1 extrait | 3 extraits | 7 extraits |
| ---: | --- | ---: | ---: | ---: | ---: |
| 16 384 | inactive | 929 | 455 | 255 | 255 |
| 16 384 | active | 912 | 445 | 255 | 255 |
| 32 768 | inactive | 9 122 | 8 590 | 7 522 | 5 390 |
| 32 768 | active | 9 104 | 8 570 | 7 504 | 5 370 |
| 65 536 | inactive | 25 505 | 24 974 | 23 906 | 21 774 |
| 65 536 | active | 25 488 | 24 954 | 23 888 | 21 748 |

Les deux ordres donnent les mêmes tailles. Sans l’option Rust, à
32 768 jetons et trois extraits, le fichier passe de 2 259 à 7 522
octets. Les extraits apportent toujours 1 536 octets. Ensemble, les
quatre réponses ajoutent 1 026 octets d’encodage et de métadonnées.
À 16 384 jetons et sept extraits, la lecture auparavant refusée
redevient possible. Les extraits se partagent alors 525 octets contre
679 auparavant. La commande n’est exécutée qu’une fois par essai.

## Coût et limites

Les [tests de taille](../../crates/argentic-harness/src/loop/tests/shell_output.rs)
comparent les réponses courtes octet par octet à leur format antérieur,
avec et sans `stream_offsets`. Elles restent à **71 et 395 octets**, soit
**+0 octet** à schéma constant.

Avant le premier identifiant, la définition coûte **zéro octet**, même
si le shell est actif. Ensuite, elle coûte **507 octets**
dans l’estimateur, soit **169 jetons estimés** à trois octets par jeton.
Le catalogue testé passe de 4 817 à 5 324 octets avec les écritures
activées, sans plan ni délégation et avec le schéma de soumission `true`.
Les seuls paramètres occupent 253 octets. La sérialisation locale de la
définition dans les formats des adaptateurs, virgule comprise, ajoute
517 octets pour Chat Completions, 519 pour Responses et 488 pour Messages.

Sur l’hôte Chat avec ses réglages d’essai, le catalogue de `printf ok`
occupe 5 394 octets avant et après la commande, comme sur l’hôte sans
relecture. L’annonce permanente le portait à 5 911 dès le premier tour.
Avec une sortie de 75 000 octets, le catalogue passe de 5 394 à 5 911
au moment où la première page livre l’identifiant.

Lors de la mesure initiale sous Linux, la [sonde MCP](../../crates/argentic-runtime/src/standalone/tests/argentic_tests.rs)
utilisait trois serveurs locaux et une fenêtre de 24 576 jetons. Avec
trois descriptions de 2 950 octets, le catalogue restait direct et la
mission prenait quatre requêtes au fournisseur. L’annonce permanente
déclenchait une recherche supplémentaire. Avec 3 100 octets par
description, le passage par `mcp_search` restait actif.

Les consignes du shell et le chemin de travail font varier la taille du
prompt selon la machine. Le test de régression mesure donc le prompt
système et les définitions des outils dans une requête qui contient le
catalogue complet. Il vérifie ensuite que le catalogue reste direct dans
la plus petite fenêtre qui peut l’accueillir et que `mcp_search` apparaît
avec un jeton de moins.

Au-delà de 256 Kio par flux, la capture du processus garde les extrémités.
Dans le dernier essai, `capture_limited` signale la perte et la recherche
de `discarded` dans la partie supprimée échoue. Les
[tests de réduction](../../crates/argentic-harness/src/loop/compaction/preview.rs)
vérifient aussi la conservation aux plafonds de 4 096 et 512 octets,
l’absence de double débit, le refus de créer une référence à partir d’un
ancien message et le signalement du quota épuisé.

Bubblewrap était actif. L’hôte ne disposait ni d’un cgroup délégué ni d’un
volume de préparation dédié. Le harnais a donc utilisé ses contrôles de
taille par échantillonnage. Aucune inférence n’a été lancée. Ces résultats
mesurent la disponibilité du diagnostic avec une stratégie imposée.
L’usage spontané de l’outil par famille de modèles reste à mesurer.

## Reproduction

Depuis la racine du dépôt sous Linux avec Bubblewrap et les dépendances
Cargo déjà disponibles, exécuter les contrôles suivants.

```sh
cd crates/argentic-harness
cargo test --locked --offline --jobs 1 --lib shell_output -- --nocapture
cargo test --locked --offline --jobs 1 --lib compaction::preview
ARGENTIC_REQUIRE_BWRAP=1 cargo test --locked --offline --jobs 1 --test engine shell_output -- --nocapture --test-threads=1
cd ../argentic-runtime
ARGENTIC_REQUIRE_BWRAP=1 cargo test --locked --offline --lib unused_shell_output_keeps -- --nocapture
```
