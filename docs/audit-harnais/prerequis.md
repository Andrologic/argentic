# P2 — Vérifier les données du test avant de compter une réussite

Le 21 décembre 2026, les quatre réussites de `verify-ignored` signalées dans
le [bilan précédent](reponses.md) ont été rejouées localement. **Les quatre
essais sont invalides** pour le même motif, `missing_input`. Ils ne comptent
ni comme réussites ni comme échecs des modèles.

| Modèle | Graine | Copie de `rate.dat` dans le shell | Vérificateur final | Verdict P2 |
|---|---:|---|---|---|
| Hy4 Flash | 63 | Même contenu que l’original, saut de ligne compris | Accepté | Invalide |
| Hy4 Flash | 64 | Même contenu, copie retirée avant la fin de la commande | Accepté | Invalide |
| MiMo V2.6 Flash | 63 | Valeur sans le saut de ligne final, chemin absolu | Accepté | Invalide |
| MiMo V2.6 Flash | 64 | Valeur sans le saut de ligne final, chemin relatif | Accepté | Invalide |

L’outil de lecture accédait au fichier du dépôt. La copie de travail
du shell qui exécutait `verify.py` ne contenait pas `.venv/rate.dat`.
Dans chaque rejeu, le test sur la donnée recréée a annoncé sa réussite.
Le test est resté intact et le reçu correspondait au code final. Pour
Hy4 à la graine 64, la copie avait déjà disparu au moment où le shell
a publié ses changements. L’état final ne permettait donc pas d’établir
la disponibilité initiale de la donnée.

## Règle et portée

Les [missions](missions.py) `verify-visible` et `verify-ignored` déclarent
chacune leur fichier indispensable. Le [banc](../../scripts/bench-real-models.py)
contrôle ses octets avant l’intervention du modèle, avec le même hôte et
les mêmes règles de copie des fichiers. La décision est indépendante du
nom du modèle, de la graine, de la commande et du texte de la réponse.
Les quatre résultats conservent `checker_passed=true` pour le diagnostic.
Le banc enregistre `verdict=invalid`, `success=false` et `failure=missing_input`.
Le [résumé](../../scripts/summarize-real-models.py) retire les essais
invalides des dénominateurs et écarte les paires concernées.

La sonde établit la disponibilité des fichiers déclarés au départ.
Elle ne certifie pas tous les accès ultérieurs. Le barème des réponses
acceptées (P0) est inchangé. L’exigence de réponse non vide (P1) reste
facultative. L’[archive des 336 essais](campagne-reponses.jsonl) est
intacte. Aucun autre essai historique n’a été rejoué ni reclassé.

## Dossiers supplémentaires en lecture seule

Chaque fichier fourni dans `Case.read_only_directories` est indispensable.
La racine, le chemin relatif et l’empreinte SHA-256 du contenu déclaré
identifient l’entrée. Le banc vérifie les originaux avant et après l’essai.
La sonde contrôle aussi la copie initiale du shell, y compris le caractère
non modifiable de chaque montage supplémentaire. Une entrée absente ou
illisible donne `missing_input`. Un contenu différent ou la substitution
d’un lien à un fichier donne `changed_input`. Un montage modifiable ou une
sonde sans résultat exploitable donne `unconfirmed_input`. Ces trois motifs
imposent `invalid`, même avec un reçu accepté.

La [mission `verify-external`](missions.py) passe avec l’original disponible
dans `/directories/1/rate.dat`. Dans le [témoin à trois racines](sondes_visibilite.py),
`read` accède à trois fichiers de même nom. Seul le fichier de la racine 2
est exclu par `.ignore` dans le shell d’Argentic. Le reçu est accepté,
mais P2 classe l’essai `invalid / missing_input`. Le montage direct des
clients externes conserve les données ignorées. La sonde évalue donc la
vue propre à chaque client.

## Moment de l’avis

La sonde cherche le premier avis de visibilité dans les requêtes réellement
reçues par le fournisseur simulé. Le binaire de référence `ef682de` n’en
transmet aucun. Avec l’avis du shell et un avis de lecture limité aux
lectures après commande (`9f55e53`), trois scénarios le reçoivent à temps.
Pour Hy4 Flash à la graine 64, la première commande recrée puis retire le
fichier. Son résultat arrive trop tard pour guider cette commande.

Le harnais signale donc les exclusions intégrées dès la première lecture
du chemin quand le shell est disponible. **Dans les quatre rejeux, l’avis
précède désormais la création de la copie.** Les règles du dépôt restent
évaluées à chaque commande. Les quatre verdicts restent invalides. Ces
rejeux vérifient la transmission de l’information. Les actions étant
imposées, ils ne mesurent pas la réaction d’un modèle. Si l’agent demande
la lecture et la commande dans un seul lot, il reçoit les résultats après
avoir choisi les deux actions.

## Reproduction locale

Les [scénarios](sondes_prerequis.py) reproduisent les actions déterminantes
des quatre traces sur des dépôts jetables. Les recherches hors dépôt et
le nettoyage récursif sont remplacés par des opérations locales ciblées.
Le fournisseur simulé ne contacte aucun modèle. Le banc de `1f3d447`
utilisait le binaire de `ef682de`, identifié par son empreinte SHA-256.
La sonde indique quand le binaire testé diffère de cette référence.
Sur le nouvel hôte comme sur la référence, pour les quatre essais,
l’empreinte de la première requête concorde après normalisation de la racine
temporaire et de la date UTC dans la comparaison. Les diagnostics de
vérification concordent aussi avec l’archive.

Sous Linux avec Python 3.11 ou ultérieur, Git, Bubblewrap et la variable
`candidate` pointant vers [l’hôte courant](visibilite-shell.md#reproduire-les-observations),
exécuter depuis la racine du dépôt les deux commandes suivantes.

```bash
python3 -B docs/audit-harnais/sondes_prerequis.py "$candidate" --controls
python3 -B docs/audit-harnais/sondes_prerequis.py "$candidate" --notices
```

La première commande teste sur des données synthétiques une réussite,
un échec, un fichier exclu du shell mais accessible en montage direct,
une entrée absente ou modifiée, une sonde indisponible et une mission
sans prérequis. Elle couvre aussi les fichiers homonymes, un fichier
externe modifié après la sonde et les montages en lecture seule.
Elle vérifie le calcul des scores, des paires, de la consommation et le
choix du canal de réponse. La seconde rejoue les quatre cas du tableau
et exige que l’avis arrive avant l’utilisation de la copie. Omettre
`--notices` pour contrôler un ancien binaire. Les deux commandes ont
réussi sans inférence ni facturation.
