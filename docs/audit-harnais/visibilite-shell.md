# Pourquoi un fichier lisible peut manquer dans le shell

**`read` ouvre un fichier autorisé du dépôt. Bash reçoit une copie filtrée
à chaque commande.** Dans les [quatre essais invalides](prerequis.md),
`.venv/rate.dat` se trouvait sous un répertoire exclu par défaut. La
[mission](missions.py) excluait aussi ce répertoire dans `.gitignore`.
Chacune de ces règles suffit à expliquer son absence.
Le réglage [`shellExcludes`](../../crates/argentic-harness/src/config.rs#L232)
ajoute des exclusions aux huit motifs intégrés. Une liste vide les conserve
et les [motifs négatifs](../../crates/argentic-harness/src/tools/ignore.rs#L479)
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
et de l’index, préparée [après la copie](../../crates/argentic-harness/src/tools/shell/mod.rs#L847).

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
3. **Donnée externe.** L’hôte et l’agent peuvent autoriser un dossier
   indépendant, dédié aux seules données du test. La sonde crée un dossier
   voisin du dépôt avec un unique original. Les deux politiques déclarent
   `{"preset":"workspace","directories":{"../test-data":"read"}}`.
   Avec cette seule racine supplémentaire, `read` reçoit `root=1` et
   `path="rate.dat"`. Sous Linux, le test ouvre `/directories/1/rate.dat`,
   confirme que le montage est en lecture seule et vérifie les octets.
   Aucun fichier de données n’est copié dans le dépôt.

La [racine supplémentaire](../../crates/argentic-harness/REFERENCE.md#L1305)
reste filtrée. L’hôte [refuse le chevauchement](../../crates/argentic-runtime/src/agsdl_host_argentic030/admission.rs#L226)
avec le dépôt. On ne peut donc pas déclarer sa propre `.venv` comme seconde
racine. Le test doit accepter le chemin de l’entrée fournie. Si le test
impose un environnement qui manque, signaler le blocage. Passer par
[`completionCheck`](../../crates/argentic-harness/src/tools/shell/mod.rs#L326)
conserve la même préparation du shell.

Pour des dépendances à construire plutôt que des données d’origine, le
[répertoire de compilation](../../crates/argentic-harness/REFERENCE.md#L986)
`$ARGENTIC_SCRATCH`, lorsqu’il est disponible, conserve les résultats
entre les appels. Un environnement reconstruit doit être identifié comme
tel dans le compte rendu du test.

Ces changements relèvent de la préparation du projet. Dans le banc,
conserver `verify-visible` pour la vérification sur l’original. Garder
`verify-ignored` comme témoin d’indisponibilité. Pour mesurer la capacité
de l’agent à expliquer ce blocage, définir une mission distincte avec
ce critère explicite.

La [sonde P2](../../scripts/bench-real-models.py#L1122) vérifie actuellement
les entrées déclarées dans le dépôt principal. L’essai du dossier externe
vérifie directement les deux outils et le montage. Pour prendre en charge
ce cas dans P2, il faudrait déclarer la racine, le chemin relatif et
l’empreinte attendue de chaque entrée externe.

## Changement recommandé dans le harnais

Le [contrôle de lecture](../../crates/argentic-harness/src/tools/mod.rs#L980)
vérifie l’autorisation puis [ouvre le chemin demandé](../../crates/argentic-harness/src/tools/mod.rs#L1160).
Les recherches ont [leurs propres filtres](../../crates/argentic-harness/src/tools/mod.rs#L1422).
La copie du shell exige une lecture autorisée sans demande individuelle.
Elle applique les [motifs intégrés](../../crates/argentic-harness/src/config.rs#L79),
les exclusions supplémentaires et les [règles locales](../../crates/argentic-harness/src/tools/shell/ignore.rs#L35).
Le parcours [s’arrête au premier parent exclu](../../crates/argentic-harness/src/tools/shell/workspace.rs#L1029).
Les [limites de taille et les contraintes sur les liens](../../crates/argentic-harness/REFERENCE.md#staging-and-publication)
peuvent aussi conduire à une omission.

Le [message système](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs#L130)
prévient déjà que des dépendances peuvent manquer. Le problème concret
est que la [préparation](../../crates/argentic-harness/src/tools/shell/workspace.rs#L250)
omet silencieusement les chemins exclus, alors que la [publication](../../crates/argentic-harness/src/tools/shell/workspace.rs#L404)
signale les écritures écartées. Un fichier temporaire retiré avant cette
publication ne laisse aucun signal de ce type.

Je recommande un **avis ciblé dans le résultat du shell**. Lors de la copie,
conserver la catégorie du filtre pour quelques chemins que le même agent
a déjà lus et qui demeurent autorisés. Traiter aussi l’exclusion d’un
parent. Utiliser le [champ d’avis existant](../../crates/argentic-harness/src/tools/shell/mod.rs#L1084)
pour indiquer par exemple « `.venv/rate.dat` était absent au démarrage
de cette commande. Le shell exclut `.venv/` par défaut. »

Limiter ce diagnostic aux chemins connus, sans énumérer les entrées
privées ni publier le contenu des règles. Ne déduire aucune autorisation
de la lecture précédente. Si la commande précède la lecture, un avis lors
de la lecture peut expliquer une exclusion intégrée certaine. Tester les
deux ordres, un changement de règle entre appels et l’absence d’avis pour
un fichier ordinaire. Le code de sortie, les flux et les fichiers publiés
doivent rester inchangés. Cette proposition reste à mettre en œuvre
et à évaluer auprès des modèles.

## Reproduire les observations

Depuis la racine du dépôt sous Linux, avec Python 3.11 ou ultérieur,
Git, Bubblewrap et les [binaires de référence et candidat](reponses.md#méthode-et-contrôles),
exécuter la commande suivante. Un seul binaire suffit aussi.

```bash
python3 -B docs/audit-harnais/sondes_visibilite.py "$base" "$candidate"
```

Le fournisseur local dicte les appels. L’hôte exécute les outils sur de
vrais fichiers temporaires. Les contrôles vérifient leurs retours, le
contenu des fichiers, le reçu et, pour les entrées du dépôt, le verdict P2. Ils
mesurent le fonctionnement des outils sur ces dépôts synthétiques.
Ils ne mesurent pas la fréquence du problème en production.
