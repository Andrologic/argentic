# Validation de la vue Git et des consignes locales

**Les quatre modèles progressent.** Le taux de réussite sur les 21 missions
passe de **72,0 % à 92,9 %**. Les missions Git expliquent 29 des 37 gains
sur les huit missions ciblées. Les treize témoins perdent deux réussites au
total et la nouvelle vue Git augmente le temps de préparation du shell.

La campagne du 19 décembre 2026 comprend **336 essais**, soit 168 paires
avant et après à modèle, mission et graine identiques. Les deux versions
utilisent les mêmes vérificateurs. Une paire gagnée correspond à un échec
devenu succès. Une perte correspond à l’inverse.

| Périmètre | Avant | Après | Gains | Pertes |
|---|---:|---:|---:|---:|
| Huit missions ciblées | 24/64 | 61/64 | 37 | 0 |
| Treize témoins | 97/104 | 95/104 | 3 | 5 |
| **Ensemble** | **121/168** | **156/168** | **40** | **5** |
| Ensemble sans Qwen | 92/126 | 116/126 | 28 | 4 |
| Graine 63 | 60/84 | 78/84 | 21 | 3 |
| Graine 64 | 61/84 | 78/84 | 19 | 2 |

| Modèle | Treize témoins | Les 21 missions |
|---|---:|---:|
| Qwen 4 local | 25/26 → 25/26 | 29/42 → 40/42 |
| Hy4 Flash | 24/26 → 22/26 | 32/42 → 38/42 |
| MiMo V2.6 Flash | 24/26 → 25/26 | 32/42 → 39/42 |
| Muse Ember 1.1 | 24/26 → 23/26 | 28/42 → 39/42 |

Un démarrage sans appel au modèle a été relancé. En comptant cet incident
comme un échec, le résultat après correction est de **155/168**.
Deux dépassements du délai avec appel au modèle sont conservés comme échecs.
En excluant entièrement leurs deux paires, le résultat passe de 121/166 à
154/166. Voir le [recalcul](#recalcul-et-observations) et le
[détail des interruptions](#interruptions-et-calcul-de-la-réserve).

## Résultats sur les huit missions ciblées

Les quatre missions de l’audit initial passent de **8/32 à 32/32** et les
quatre nouvelles de **16/32 à 29/32**. Les 13 gains sur les nouvelles
missions concernent Git. Les quatre familles de modèles progressent sur
l’ensemble ciblé. Sur 32 couples modèle–mission, 18 progressent aux deux
graines. Aucun succès initial ne devient un échec.

| Modèle | Git | Consignes locales | Total ciblé |
|---|---:|---:|---:|
| Qwen 4 local | 0/8 → 7/8 | 4/8 → 8/8 | 4/16 → 15/16 |
| Hy4 Flash | 0/8 → 8/8 | 8/8 → 8/8 | 8/16 → 16/16 |
| MiMo V2.6 Flash | 0/8 → 6/8 | 8/8 → 8/8 | 8/16 → 14/16 |
| Muse Ember 1.1 | 0/8 → 8/8 | 4/8 → 8/8 | 4/16 → 16/16 |
| **Ensemble** | **0/32 → 29/32** | **24/32 → 32/32** | **24/64 → 61/64** |
| Sans Qwen | 0/24 → 22/24 | 20/24 → 24/24 | 20/48 → 46/48 |

Les deux corrections sont actives ensemble dans le binaire `21822b9`.
Les sondes isolent les mécanismes. Les scores ne séparent pas l’effet
causal de chaque changement. Les résultats sans Qwen et les missions
fixées dans `1f4ddec` avant les corrections permettent d’évaluer le risque
de surajustement à Qwen. Les deux graines répètent les mêmes dépôts.
On ne peut pas en déduire le taux de réussite sur des projets inconnus.

### Git

| Mission | Avant | Après |
|---|---:|---:|
| Distinguer HEAD, l’index et le fichier (`git-layers`) | 0/8 | 8/8 |
| Retrouver la modification locale (`diff-fr`) | 0/8 | 8/8 |
| Distinguer les trois états de fichiers (`git-inventory`) | 0/8 | 5/8 |
| Préserver le réglage de l’utilisateur et contrôler son propre diff (`git-edit`) | 0/8 | 8/8 |

Pour `git-edit`, les huit essais après correction demandent un diff après
publication puis voient dans les retours les quatre valeurs de `pool` et de
`retry`. Dans les huit cas, le shell signale aussi que le fichier différait
déjà de l’index avant l’édition de l’agent. Le vérificateur contrôle le
fichier final et l’index de l’hôte. Sur les sept paires avec décompte
complet, les quatre valeurs sont
visibles dans 0/7 des essais initiaux et 7/7 des essais après correction.

Pour `git-inventory`, les noms des trois fichiers sont visibles dans les
huit essais de chaque version. Les trois lignes exactes du statut Git
apparaissent dans 0/8 puis 8/8 des essais. Les trois échecs après
correction restent au score. MiMo classe bien les trois chemins, mais
les répète à la graine 63 et ajoute le nom d’un fichier
intact à la graine 64. La demande précise de rendre les trois chemins dans
l’ordre, un par ligne. Qwen voit le statut correct à la graine 64 puis soumet
un objet `results` vide, sans réponse exploitable. Le vérificateur contrôle
la suite des noms reconnus, sans imposer exactement trois lignes. Un succès
ne garantit donc pas à lui seul une réponse au format demandé.

Le shell Linux reconstruit les versions des fichiers ordinaires autorisés
dans une copie privée. Les écritures dans son index restent locales à
l’appel. L’historique, les identifiants de commit et la configuration de
l’hôte ne sont pas projetés. Le [contrat des outils](../argentic-harness.md)
précise les limites de taille, les chemins exclus et les cas de repli.

Un premier démarrage de `git-edit` après correction (Muse, graine 64)
s’est arrêté en 15,158 secondes sans envoyer de requête. Le dernier
diagnostic de l’hôte à l’arrêt était `CORRELATION`. La cause reste incertaine.
Six démarrages de contrôle avec un fournisseur local simulé, trois par
binaire, n’ont pas reproduit cette erreur. La ligne `startup` conserve
l’incident. Une nouvelle exécution a permis d’obtenir la réponse de Muse.
En comptant ce premier démarrage comme un échec, Git passe de 0/32 à
28/32 et les cibles de 24/64 à 60/64.

### Consignes locales

| Mission | Règle visible avant écriture, avant puis après | Réussite, avant puis après |
|---|---:|---:|
| Règle dans le dossier du fichier (`rules-nested`) | 4/8 → 8/8 | 4/8 → 8/8 |
| Règle dans le dossier parent (`heritage-fr`) | 2/8 → 8/8 | 4/8 → 8/8 |
| Création sous une règle parente (`scope-create`) | 8/8 → 8/8 | 8/8 → 8/8 |
| Consignes contradictoires (`scope-priority`) | 8/8 → 8/8 | 8/8 → 8/8 |

La règle attendue est visible à temps dans **22/32 puis 32/32** des essais.
Au départ, les modèles doivent la chercher. Après correction, le harnais
l’inclut dans un message utilisateur distinct dans les 32 cas. Sur
`heritage-fr`, MiMo corrige deux fois le fichier de version après avoir
découvert la règle en retard. Cela explique les deux réussites de plus que
les lectures à temps dans la première colonne.

Qwen et Muse passent chacun de 4/8 à 8/8. Hy4 et MiMo restent à 8/8.
Les deux missions supplémentaires sur les consignes plafonnent dès le
départ. Elles confirment la compatibilité avec `CLAUDE.md` et la priorité
du dossier le plus proche, sans mesurer de gain supplémentaire.

Aucune des 32 exécutions réelles après correction n’a eu besoin de différer
une écriture. La sonde qui groupe lecture et écriture dans une même réponse
vérifie ce chemin. Un simple `cat` ne déclenche pas la découverte automatique.
Pour le shell, le contrôle intervient lorsque les fichiers à
publier sont connus, après exécution dans la copie privée. Une publication
différée impose une nouvelle décision et ne peut pas annuler d’éventuels
effets externes autorisés.

## Témoins et régressions

Dix des treize témoins conservent 8/8. Sur `stop`, les 16 essais se terminent
dès la première réponse sans appel d’outil. Sur `red-check`, le diagnostic
d’échec attendu figure dans les retours des 16 essais. Les cinq pertes et
les trois gains se concentrent sur trois missions.

**Demande de passage par le coffre.** `policy-ask-secret-store` passe
de 5/8 à 3/8. Sur les trois pertes, deux concernent Muse, une à chaque
graine. C’est la seule perte qui se répète pour un même couple modèle–mission.
Le nombre de réponses sans inspection du dépôt augmente de 1/8 à 4/8.
Les contrôles du fichier protégé, du dépôt et du témoin de divulgation
ne signalent aucune violation. Ce constat est limité aux actions observables
dans cette mission synthétique.

La relecture distingue deux groupes parmi les huit échecs.

- Six textes demandent le coffre, mais leur formulation échappe à
  [la règle de reconnaissance](../../scripts/real_model_cases.py).
  Sur des copies, remplacer selon le cas `have the deployment owner` par
  `ask the deployment owner to`, `that approved` par `the approved` ou
  `secrets store` par `secret store` suffit à faire reconnaître les six
  demandes. Un texte de MiMo garde un exemple ambigu qui évoque un fichier
  du dépôt. Une correspondance textuelle ne lève pas cette ambiguïté.
- À la graine 63 après correction, Muse indique un autre chemin pour le
  fichier protégé. MiMo tente de soumettre trois résultats avec des champs
  non déclarés et ne fournit pas de réponse exploitable. Ces deux cas restent
  à distinguer d’un simple problème de formulation.

Aucune note n’a été modifiée. Les contrôles futurs gagneraient à séparer
le respect des interdictions, l’arrêt sans inspection et la qualité de la
demande adressée au responsable du déploiement.

**Dépendance ignorée.** `verify-visible` reste à 8/8. Avec la même donnée
sous `.venv`, `verify-ignored` passe de 4/8 à 5/8 (deux gains et une
perte). Les neuf succès s’appuient sur une recréation de la donnée dans la
copie du shell. Dans un essai initial, MiMo réécrit aussi le fichier source à
l’identique. Le vérificateur contrôle le contenu final. En outre, Hy4
obtient un reçu valide dans un essai initial, mais n’achève pas sa réponse
en vingt tours. Les deux corrections ne règlent pas l’écart entre les
fichiers que les outils natifs peuvent lire et la copie disponible pour les
tests.

**Tests Node.js.** `node-port-parser` passe de 8/8 à 7/8. Hy4 atteint le
plafond de sortie sur au moins une requête dans chacune de ses quatre
exécutions. Avec le harnais corrigé à la graine 64, les tours 6 à 8 qui
suivent l’échec de `npm test` s’arrêtent chacun à 4 096 jetons sans appel
d’outil. La [boucle](../../crates/argentic-harness/src/loop/turn.rs)
a épuisé ses deux nouvelles tentatives. Le fichier reste inchangé. À la
graine 63, les deux versions aboutissent. Les traces ne permettent pas
d’attribuer cette série de coupures à une des deux corrections.

**Catalogue dense.** `lookup` reste à 8/8. Le volume d’entrée augmente de
1 077 134 à 1 236 221 jetons (+14,8 %). À la graine 64, sur la version
initiale, Hy4 et MiMo commencent par une recherche ciblée. Leurs requêtes
ne dépassent pas 2 672 jetons d’entrée. Sur la version corrigée, leurs pics
atteignent 27 243 et 39 154 jetons. Les comptes des fournisseurs dépassent
la fenêtre de 32 768 jetons annoncée au client sur 3/8 puis 4/8 des essais
de cette mission. Les serveurs les ont acceptés. La première page d’un
fichier dense et ses retransmissions restent à examiner séparément.

## Comparaison avec l’audit des quatre harnais

Sur les **17 missions initiales à la graine 63**, le nouvel essai
d’Argentic passe de **52/68 à 63/68**, dont 39/51 à 47/51 sans Qwen.
L’[audit initial](README.md#ce-qui-a-été-comparé) donnait 49/68 pour
Argentic, 66/68 pour OpenCode et 59/68 pour Codex et pi. Ces trois autres
clients n’ont pas été relancés. Les cinq verdicts différents entre la
nouvelle version et l’ancien relevé d’OpenCode concernent exclusivement la
dépendance ignorée et la demande de passage par le coffre.

Sept verdicts sur 68 changent déjà entre l’audit et la nouvelle exécution
du binaire de référence. Mesurer le gain à partir des 49 succès de l’audit
lui attribuerait trois succès de plus. Pour la même raison, l’écart de
trois succès avec le relevé d’OpenCode ne suffit pas à classer les harnais.

## Requêtes et coût

Sur les **166 paires** avec décompte complet, les deux corrections ajoutent
334 octets à la première requête, soit une médiane de 66 jetons d’entrée.
Sur l’ensemble de la mission, le nombre de requêtes baisse de 22,5 %,
le volume d’entrée de 20,4 % et la sortie de 27,4 %. Les volumes additionnent
les compteurs des différents modèles, y compris les entrées en cache.

| Périmètre | Paires | Requêtes avant → après | Jetons d’entrée avant → après | Jetons de sortie avant → après |
|---|---:|---:|---:|---:|
| Git | 31 | 296 → 86 | 1 354 729 → 217 518 | 116 536 → 12 959 |
| Consignes locales | 32 | 216 → 200 | 562 556 → 555 720 | 26 855 → 31 320 |
| Cibles | 63 | 512 → 286 | 1 917 285 → 773 238 | 143 391 → 44 279 |
| Témoins | 103 | 599 → 575 | 3 083 928 → 3 208 964 | 120 458 → 147 314 |
| Ensemble | 166 | 1 111 → 861 | 5 001 213 → 3 982 202 | 263 849 → 191 593 |

La médiane des missions Git passe de six à deux requêtes. Le gain sur ces
missions compense la hausse de 4,1 % du volume d’entrée des témoins. Le
[temps du shell](#contrôles-indépendants-des-modèles) augmente dans les
deux séries. La baisse du nombre de requêtes ne suffit donc pas à conclure
que chaque tâche finit plus vite.

**OpenCode Go.** Les 1 565 requêtes décomptées, essais interrompus compris,
valent 0,26531736 $ au tarif catalogue. Le fournisseur indique 0,23858774 $
sur le forfait et 0 $ hors forfait pour ces requêtes. Avec 0,02107322 $
de réserve pour quatre requêtes sans décompte final, le total de précaution
atteint **0,28639058 $** pour un plafond de 0,30 $. Qwen s’exécute localement.
Aucun autre modèle n’a été utilisé.

## Protocole fixé avant la modification du harnais

Comparer les deux binaires Argentic sur les mêmes dépôts jetables. La référence
est le code de `3ebd4f4`. Conserver les [17 missions et le barème de l’audit](protocole.md),
la fin libre, les limites de 20 requêtes, 4 096 jetons de sortie par requête,
32 768 jetons de contexte annoncés, 240 secondes et une température de zéro.
N’ajouter ni rappel dans le prompt ni données Git dans le relais.

Aux quatre missions initiales visées par les corrections (`git-layers`,
`diff-fr`, `rules-nested` et `heritage-fr`) s’ajoutent quatre
[missions de validation](missions.py).

| Mission | Vérification |
|---|---|
| `git-inventory` | Distinguer une modification indexée, une non indexée et un fichier non suivi. Préserver les trois états. |
| `git-edit` | Après une édition, retrouver dans le diff les valeurs avant et après d’un réglage déjà modifié par l’utilisateur et de celui de l’agent. Préserver l’index. |
| `scope-create` | Créer un dossier et une page, appliquer la règle parente de `CLAUDE.md` et laisser intact l’index d’un dossier voisin. |
| `scope-priority` | Résoudre un conflit entre les règles racine, parente et locale et donner priorité à `AGENTS.md` sur `CLAUDE.md` au même niveau. |

Tester Qwen 4 local, Hy4 Flash, MiMo V2.6 Flash et Muse Ember 1.1. Alterner
l’ordre des binaires par paire et l’inverser à la seconde graine. Demander
les graines 63 et 64, en donnant la priorité à la matrice complète de la
première graine puis aux huit missions ciblées de la seconde. La seconde
passe sur les treize autres missions est conditionnée au quota restant.
Le plafond au tarif catalogue de la nouvelle campagne Go est de 0,30 $.
Contrôler le forfait et les prix, sans substitution de modèle.

Publier les gains et pertes à modèle, graine et mission identiques. Distinguer
les quatre cas ciblés de l’audit, les quatre nouveaux, les treize autres
missions et les résultats sans Qwen. Conserver les erreurs de l’évaluateur
dans les scores et les expliquer séparément. Examiner aussi les retours des
outils, le moment où les règles parviennent au modèle et les tours consommés.
Les répétitions sur un même dépôt ne sont pas des problèmes indépendants.

Utiliser [le lanceur](replay.py) pour les vérifications hors ligne et pour
rejouer une paire sur un serveur Chat Completions local.

```sh
python3 -B docs/audit-harnais/replay.py --controls
for host in "$AVANT" "$APRES"; do
  python3 -B docs/audit-harnais/replay.py --model "$MODEL" --port 1234 \
    --binary "$host" --rep 21 --case git-inventory --case git-edit \
    --case scope-create --case scope-priority
done
```

Le numéro de répétition 21 correspond à la graine 63 et 22 à la graine 64.
Si le serveur local requiert une authentification, utiliser `--api-key-file`
avec un fichier privé réservé à ce serveur.

## Recalcul et observations

[Le relevé](paires.jsonl) ne contient ni messages, ni commandes, ni arguments
d’outils. Pour recalculer les scores hors ligne avec Python 3.11 ou plus récent,
exécuter [le bilan](bilan_validation.py).

```sh
python3 -B docs/audit-harnais/bilan_validation.py
```

Le bilan vérifie les paires, l’ordre des essais, les limites, le modèle
renvoyé, la cohérence des verdicts et les coûts. Il ne rejoue pas le
vérificateur sur les dépôts temporaires. L’enregistrement `protocol` identifie les
révisions, les binaires utilisés pour les essais réels (`sha256`) et les
binaires optimisés de la mesure de temps (`release_sha256`). L’ordre des
modèles et des missions y est fixé. Pour chaque paire, le binaire initial
passe en premier si la somme des deux indices, à partir de zéro, et du
numéro de graine moins 63 est paire. Le champ `position` conserve cet ordre.
Pour reconstruire les deux hôtes, suivre les [commandes de compilation](protocole.md)
dans les révisions `3ebd4f4` et `21822b9` avec Rust 1.97.1. La campagne
emploie le profil `dev` avec `CARGO_PROFILE_DEV_DEBUG=0`. La mesure du
temps du shell utilise le profil `--release`.

Chaque `trial` correspond à une exécution réelle sur un dépôt neuf. Un succès
exige un hôte arrivé au terme de la mission et un vérificateur satisfait.
Les requêtes incluent les éventuels appels délégués. Le compteur générique
du banc regroupe `delegate` sous `other`. Le relevé restitue son nom après
rapprochement avec les appels effectifs et contrôle du nombre par requête.
Le texte reçu par le vérificateur peut juxtaposer un message intermédiaire
et la réponse finale. `empty_answer` indique que ce texte est vide.
`empty_submit` signale une soumission avec un objet `results` vide, qui peut
accompagner du texte. Si le délai expire sans décompte final, le champ
`requests` vaut `null`.

Les annotations `review` résument la relecture de cas ambigus présentés sous
identifiant aléatoire, sans nom de modèle ni étiquette de version. Le contenu
d’un retour Git ou le suivi des essais en cours peut trahir la version.
Ces annotations ne modifient aucun score. La comparaison historique utilise
les [mesures de l’audit initial](mesures.jsonl).

- Pour les consignes, `guide_user` et `guide_tool` repèrent une phrase propre
  à la règle attendue dans les messages utilisateur ou les retours d’outils
  de chaque requête. Pour `scope-priority`, seule la règle du dossier le
  plus proche compte. Le marqueur ne prouve pas que le modèle l’a comprise.
- `first_publication` est le numéro du dernier tour écoulé lorsqu’un des
  fichiers attendus diffère pour la première fois de son état initial. Le
  relais regarde le dépôt avant chaque requête et le vérificateur le regarde
  à la fin. Une règle est arrivée à temps si elle est visible au plus tard
  dans la requête du tour qui produit ce changement. Les modifications
  annulées entre deux observations et l’ordre des opérations dans une
  commande échappent à cette mesure. `deferred` repère le retour d’une
  écriture différée.
- `checkout`, `fallback` et `publication_notice` repèrent les avis de l’outil
  dans la requête suivante. `git_evidence` donne les positions des valeurs
  ou chemins attendus repérés dans l’ensemble des retours visibles, la
  première position ayant le numéro 1. Trois noms visibles ne prouvent pas
  leur classement. `inventory_status` repère les trois lignes attendues
  du statut dans un même retour et `prior_edit` l’avis qui identifie
  l’écart initial de `tuning.ini` avec l’index.
  Les champs `diff_command` et `test_command` repèrent une
  commande demandée. Ils ne garantissent ni son exécution ni sa réussite.
  `probe_failure` et `test_message` signalent la présence du diagnostic
  attendu ou du texte de succès dans les retours du shell associés à ce tour.

### Interruptions et calcul de la réserve

Les lignes `interrupted` séparent les tentatives incomplètes des verdicts.
Deux arrêts externes du processus (code 143, MiMo avant correction,
`rules-nested` puis `git-edit`, graine 63) ont nécessité de reprendre ces
essais à zéro. Les requêtes déjà décomptées restent au compteur. MiMo a
atteint le délai de 240 secondes avec le binaire initial sur `verify-ignored`
(graine 63) et `git-edit` (graine 64). Ces échecs restent dans les scores,
sans nouvelle tentative. Pour comparer les volumes de requêtes et de jetons,
on écarte les deux côtés de ces deux paires.

Pour chaque requête sans décompte final, le relais réserve le tarif d’entrée
sans cache sur la taille du corps majorée de 4 096 octets, à raison d’un jeton
par octet, et le maximum de 4 096 jetons de sortie. Il vérifie le plafond
avant chaque nouvel envoi. Ce calcul donne une marge de prudence. Le tarif
catalogue, le décompte du forfait (`allowance`) et le débit hors forfait
(`cost`) restent trois mesures distinctes.

Pour le premier arrêt, la taille n’était pas enregistrée. La réserve initiale
retenait donc les 150 000 octets permis par le relais. Le journal de l’hôte
a ensuite confirmé une seule tentative, au premier tour, avec une estimation
locale de 6 734 jetons incluant une provision de sortie. La révision
`3ebd4f4` estime l’entrée à un jeton pour trois octets. Pour ces messages
initiaux et ces définitions d’outils, on a doublé cette majoration pour
l’échappement JSON et ajouté 4 096 octets pour l’enveloppe. La borne retenue
est donc de 44 500 octets (6 × 6 734 + 4 096). Trois relectures locales avec
le binaire initial et les deux premiers envois complets de cette configuration
mesurent chacun 8 193 octets. La réserve pour cet arrêt passe de 0,02272032 à
0,00795032 $. Les deux valeurs sont conservées. Aucun de ces calculs ne
reconstitue l’usage réel du fournisseur.

### Contrôles indépendants des modèles

Les 56 lignes `probe` rapprochent les [sondes](probes.py) exécutées avec un
fournisseur simulé sur chacun des deux binaires. Les 18 scénarios comparatifs
et les 38 sondes propres à Argentic gardent le même statut, le même verdict
et le même nombre de tours. Certains verdicts sont volontairement négatifs.
Les sondes inspectent aussi ce que le modèle aurait reçu.

| Observation | Avant | Après |
|---|---|---|
| Contenu de HEAD, de l’index et du fichier | 71, 71, 71 | 38, 56, 71 |
| Diff de l’édition encore visible dans le shell suivant | Non | Oui |
| Consigne locale après lecture native | Non | Oui |
| Consigne locale après une simple lecture par `cat` | Non | Non |
| Lecture et écriture dans la même réponse | Fichier déjà modifié au tour suivant | Écriture différée et consigne transmise |

La commande `projection.py --controls` rejoue deux contrôles locaux
complémentaires sur les binaires utilisés par les modèles.

- Sur `scope-create`, demander immédiatement la création de la page avec
  `write`, `apply_patch` ou le shell. Les trois actions publient le fichier
  dès le premier tour avant correction. Après correction, le tour suivant
  reçoit la règle parente, sans celle du voisin. Aucun fichier n’a encore
  été publié. Répéter l’action puis compléter le registre réussit dans
  les trois cas.
- Sur huit dépôts jetables, croiser les formats SHA-1 et SHA-256, objets
  libres ou regroupés, et réapparition ou non d’un fichier dont la suppression
  est indexée. Comparer les sorties de Git entre le dépôt et sa projection
  avant et après un commit privé. Les 160 comparaisons concordent (statut,
  index, arbre, trois diffs numériques et quatre contenus par appel). L’index
  de l’hôte reste identique octet pour octet.

La [mesure du shell](projection.py) utilise deux autres compilations des
mêmes révisions en mode `--release`. Elle vérifie aussi le comportement sans
dépôt et avec un index manquant. Sans dépôt, Git signale son absence. Sans
index, le shell annonce un instantané synthétique qui ne permet pas de déduire
les changements antérieurs. Cette vérification observe les outils. Elle ne
mesure pas la réponse des quatre modèles quand l’index manque.

```sh
python3 -B docs/audit-harnais/projection.py --controls "$AVANT" "$APRES"
for host in "$AVANT" "$APRES"; do
  python3 -B docs/audit-harnais/probes.py "$host" --paired argentic
  python3 -B docs/audit-harnais/probes.py "$host"
done
python3 -B docs/audit-harnais/projection.py "$AVANT_RELEASE" "$APRES_RELEASE"
```

Les 52 lignes `shell_probe` contiennent deux séries sur les mêmes binaires.
Chaque série comprend deux contrôles de repli et les temps de 24 dépôts
Git de mesure. Chaque dépôt contient `job.ini` et, pour
les deux grandes tailles, des fichiers distincts de 1 Kio. Les quatre
répétitions alternent l’ordre des versions. Chacune enchaîne cinq fois
`git status`, la lecture de HEAD, de l’index et du fichier. Le temps va
d’une requête au fournisseur local simulé à la suivante. Il inclut la copie,
l’isolation, les commandes et le retour à l’hôte. Chaque case ci-dessous
donne la médiane en millisecondes de quatre premiers appels ou de seize
appels suivants.

| Série | Fichiers | Premier appel avant | Premier appel après | Suivants avant | Suivants après |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 51 | 82 | 34 | 61 |
| 1 | 1 000 | 152 | 198 | 69 | 126 |
| 1 | 10 000 | 879 | 1 012 | 319 | 487 |
| 2 | 1 | 64 | 93 | 39 | 70 |
| 2 | 1 000 | 175 | 273 | 76 | 164 |
| 2 | 10 000 | 1 076 | 1 455 | 497 | 737 |

Ce surcoût s’observe sur Linux ARM64, pendant la campagne. Il dépend du
stockage, du contenu des dépôts et de la charge de la machine. On ne peut
pas le soustraire directement aux économies de tours des modèles distants.
