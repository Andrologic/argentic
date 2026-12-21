# Retrouver un diagnostic après une coupure

Projet 1 du [cadrage](projets-independants.md), base `abb206d`. Essais du
21 décembre 2026 sous Linux ARM64, profil Rust de test, avec Bubblewrap et
un fournisseur simulé.

**Les dix scénarios retrouvent la valeur attendue avec une seule exécution
de la commande.** Dans les dix cas, un deuxième travail qui reçoit le même
historique et réutilise le même registre ne peut pas résoudre la référence.
Le premier rapport reste en vie pendant ce contrôle.

## Ce que le fournisseur reçoit

La première coupure ajoute un `output_id` opaque au résultat shell si la
capture filtrée est disponible. L’outil `shell_output` prend cet identifiant,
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
| Limite de capture, `code=713` | stderr | 300 018 | 50 269 | 634 |

Les quatre premières lignes reprennent les diagnostics du cadrage.
Les six autres cas sont nouveaux. Pour les deux essais sur l’historique
seul, quatre lectures séparent le shell de la relecture. Le détail reste
présent jusqu’au cinquième tour et disparaît au sixième. La fenêtre compte
22 000 jetons avec un seuil expérimental de 20 % et quatre tours protégés.
Le cas du résumé utilise 10 % et un seul tour protégé. Ces seuils servent
aux essais. Les réglages du harnais restent inchangés.

## Coût et limites

Les [tests de taille](../../crates/argentic-harness/src/loop/tests/shell_output.rs)
comparent les réponses courtes octet par octet à leur format antérieur,
avec et sans `stream_offsets`. Elles restent à **71 et 395 octets**, soit
**+0 octet** à schéma constant.

Avec le shell activé, la définition supplémentaire coûte **507 octets**
dans l’estimateur, soit **169 jetons estimés** à trois octets par jeton.
Le catalogue testé passe de 4 817 à 5 324 octets avec les écritures
activées, sans plan ni délégation et avec le schéma de soumission `true`.
Les seuls paramètres occupent 253 octets. La sérialisation locale de la
définition dans les formats des adaptateurs, virgule comprise, ajoute
517 octets pour Chat Completions, 519 pour Responses et 488 pour Messages.
Ce coût s’applique aussi aux requêtes qui n’utilisent jamais la relecture.
Sans shell, le surcoût est nul.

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
```
