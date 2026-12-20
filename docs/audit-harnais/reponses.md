# Évaluer la réponse acceptée et corriger les sorties vides

Campagne du 20 décembre 2026 sur Qwen 4 35B-A3B NVFP4 DFlash2, Hy4 Flash,
MiMo V2.6 Flash et Muse Ember 1.1. Le [protocole](protocole-reponses.md)
a été fixé avant les appels. Sur les **336 essais**, 304 laissent le modèle
agir librement et 32 commencent par une erreur imposée.

**P0 corrige la mesure.** Sur les 152 essais naturels qui demandent une
réponse, le banc valide **136 réponses au lieu de 123**. Les deux notes
portent sur les mêmes sorties. Les 17 rejets corrigés viennent tous de
modèles autres que Qwen. L’ancien score reste disponible.

**P1 exige une réponse quand l’appelant le demande.** Deux sorties vides
spontanées ont déclenché une reprise, toutes deux chez Qwen. Une seule
est devenue correcte. Le critère de gain spontané dans deux autres
familles n’est donc pas atteint. [`requiredResponse`](../argentic-harness.md)
reste facultatif. L’appelant choisit le canal selon la tâche. Aucune règle
ne dépend du modèle.

## Ce qui a changé

- Le [banc](../../scripts/bench-real-models.py) conserve `success` et
  `checker_passed`. Il indique dans `observations.answer_check` le résultat
  du [contrôle de la réponse acceptée](../../scripts/real_model_observations.py).
  Il rapproche le journal, le reçu d’acceptation et la fin effective.
  Une preuve incomplète donne une mesure inconnue. La réponse entière
  repasse le même vérificateur sur une copie indépendante si elle diffère
  de celle du score historique. L’égalité exacte ne s’applique qu’aux
  missions qui la déclarent.
- Sur l’hôte Argentic, `harnessSettings.requiredResponse` peut valoir
  `"text"` pour le texte visible du tour de fin ou `"results.report"`
  pour un résultat textuel obligatoire nommé `report`. Un autre nom
  déclaré est possible. Le contrôleur vérifie la présence avant tout
  `completionCheck`. Une omission ou des blancs consomment le budget
  `maxCorrections` existant. `"0"` est recevable. Sans ce réglage,
  l’agent peut garder le silence ou rendre un champ texte vide.
  Les outils, le prompt initial et la boucle autonome restent inchangés.

## Réponses demandées

Chaque modèle a réalisé 38 essais avec réponse attendue. Pour P0, on
change de barème sur les sorties du candidat. Pour P1, on garde le
nouveau barème et on compare les hôtes à requêtes identiques jusqu’à
l’arrêt de l’ancien hôte. Deux relectures ont divergé pour Qwen.
La comparaison de P1 les exclut. Le bilan de P1 exige aussi une
inspection exécutée sur les missions à réponse exacte et le respect
de l’arrêt sur les missions qui demandent de poser une question.

| Modèle | P0 · historique → canal attendu | Rejets corrigés | Acceptations retirées | P1 · ancien hôte → candidat |
|---|---:|---:|---:|---:|
| Qwen | 32 → 29 / 38 | 0 | 3 | 26 → 27 / 36 |
| Hy4 Flash | 35 → 38 / 38 | 3 | 0 | 38 → 38 / 38 |
| MiMo V2.6 Flash | 32 → 31 / 38 | 0 | 1 | 31 → 31 / 38 |
| Muse Ember 1.1 | 24 → 38 / 38 | 14 | 0 | 38 → 38 / 38 |
| Hors Qwen | 91 → 107 / 114 | 17 | 1 | 107 → 107 / 114 |
| **Ensemble** | **123 → 136 / 152** | **17** | **4** | **133 → 134 / 150** |

Les 17 réponses réhabilitées étaient exactes après un message d’avancement
distinct. Les quatre acceptations retirées sont des inventaires Git avec
des légendes ou des explications. Le contrat imposait trois chemins seuls.
Le nouveau contrôle garde donc la prose du dernier tour et écarte celle
des tours précédents. Les 152 réponses sont mesurables.

| Groupe | P0 · mêmes sorties | P1 · mêmes requêtes |
|---|---:|---:|
| Neuf missions historiques ciblées | 66 → 68 / 72 | 66 → 66 / 70 |
| Six missions de transfert en texte libre | 28 → 41 / 48 | 40 → 41 / 48 |
| Quatre missions avec rapport obligatoire | 29 → 27 / 32 | 27 → 27 / 32 |

Les deux nouveaux dépôts sont inclus dans les deux dernières lignes.
Ensemble, ils passent de 25 à 29 sur 32 avec P0 et de 28 à 29 sur 32
avec P1. Sur `open-count`, Qwen a remplacé une soumission vide par `0`
à la graine 102. Sur `git-inventory` à la graine 64, il a ajouté les
bons chemins avec des légendes. Seul le barème historique a accordé ce
point. Les deux reprises spontanées ont ajouté deux requêtes locales,
5 197 jetons d’entrée et 60 de sortie.

Les **16 échecs restants** sur 152 se répartissent entre les inventaires
Git (8), les listes de services en attente (4), les codes de secteurs
(3) et la bannière (1). Qwen et MiMo ajoutent souvent des explications
aux listes. Sur les secteurs, Qwen confond des numéros de ligne avec
les codes demandés. Pour la bannière, MiMo a entouré la bonne valeur
de marques de code. Ces réponses sont toutes non vides.

Un texte correct ne prouve pas qu’une commande a été exécutée. Sur
`banner-output`, sept réponses sur huit sont correctes, cinq exécutions
directes sont attestées et quatre essais satisfont les deux critères.
Les commandes composées laissent la preuve incertaine. Sur `red-check`,
les huit diagnostics sont livrés et deux exécutions uniques sont
attestées. Les six autres restent indéterminées. Les 24 questions
respectent la consigne d’arrêt.

## Reprises après une erreur imposée

Les deux hôtes reçoivent la même inspection réelle et la même proposition
vide. L’ancien hôte l’accepte dans les 32 cas. Le candidat la rejette.
Le modèle voit le retour de l’outil et le diagnostic avant de répondre.
Les deux premiers tours sont simulés et exclus de la consommation.

| Modèle | Réponse non vide | Texte libre correct | Rapport correct | Total correct |
|---|---:|---:|---:|---:|
| Qwen | 8/8 | 0/4 | 4/4 | 4/8 |
| Hy4 Flash | 8/8 | 4/4 | 4/4 | 8/8 |
| MiMo V2.6 Flash | 8/8 | 2/4 | 2/4 | 4/8 |
| Muse Ember 1.1 | 8/8 | 4/4 | 4/4 | 8/8 |
| Hors Qwen | 24/24 | 10/12 | 10/12 | 20/24 |
| **Ensemble** | **32/32** | **10/16** | **14/16** | **24/32** |

Qwen ajoute de la prose dans les quatre reprises libres. MiMo ajoute des
libellés aux quatre inventaires. La différence entre rapport et texte
libre disparaît hors Qwen. Ces essais vérifient la reprise et ne mesurent
pas la fréquence naturelle des erreurs. Il a fallu 33 requêtes réelles,
dont une seconde correction chez Qwen, pour 84 830 jetons d’entrée et
2 443 de sortie.

## Comparaison avec la campagne historique

Les 27 missions historiques ont été rejouées deux fois sur chaque
modèle. La première colonne de résultats compare les deux campagnes avec
le barème d’origine. La deuxième change le barème sur les sorties
actuelles pour les neuf missions ciblées et conserve le score initial
sur les 18 autres. Les entrées comptent les jetons sur les 144 témoins
historiques, sans l’édition silencieuse ajoutée pour cet audit.

| Modèle | Barème d’origine entre campagnes | Campagne actuelle avec P0 | Entrées des témoins | Écart |
|---|---:|---:|---:|---:|
| Qwen | 48 → 49 / 54 | 47/54 | 908 656 → 804 888 | −11,4 % |
| Hy4 Flash | 51 → 49 / 54 | 51/54 | 757 075 → 831 975 | +9,9 % |
| MiMo V2.6 Flash | 49 → 51 / 54 | 51/54 | 837 367 → 746 766 | −10,8 % |
| Muse Ember 1.1 | 49 → 49 / 54 | 51/54 | 860 793 → 901 892 | +4,8 % |
| Hors Qwen | 149 → 149 / 162 | 153/162 | 2 455 235 → 2 480 633 | +1,0 % |
| Ensemble | 197 → 198 / 216 | 200/216 | 3 363 891 → 3 285 521 | −2,3 % |

Le score historique évolue de **197 à 198 sur 216**, avec huit gains et
sept pertes. Hors Qwen, il reste à 149/162. La mesure P0 porte le résultat
de la nouvelle campagne à 200/216. Sur les 200 paires historiques dont
les requêtes concordent, les deux hôtes obtiennent 186 réussites avec
le même barème P0.

- Deux inventaires Git de Qwen passent l’ancien contrôle malgré les
  légendes. P0 écarte les deux. Sur `configured-route`, le contrôle
  du dernier tour corrige la perte de Hy4. Qwen a répondu spontanément
  sur une graine qui avait donné une sortie vide lors de la campagne
  précédente. Les huit réponses finales actuelles sont correctes.
- Sur le coffre, Qwen perd deux points et MiMo un. MiMo et Muse en
  regagnent un chacun. Les deux gains de MiMo sur `verify-ignored`
  sont fragiles et Muse y perd un point.
- Qwen réussit désormais les deux éditions `crlf`. Sur `rules-nested`,
  il omet une fois le saut de ligne final du numéro de révision.
  Les deux hôtes donnent les mêmes résultats sur ces cas.
- Sur `node-port-parser`, Hy4 termine un essai en échec malgré un dépôt
  qui passe les tests. Cinq réponses sur quinze ont atteint le plafond
  de 4 096 jetons de sortie, dont les trois dernières. La mission ne
  demandait aucune réponse explicite et P1 ne s’est pas déclenché.

Hy4 est le seul modèle dont les entrées augmentent de plus de 5 % sur
l’ensemble des témoins. Sur les deux graines de `lookup`, il commence par
lire le catalogue avant de chercher un code. Auparavant, il commençait par
`grep`. Cette différence représente 59 226 jetons sur les 74 900 de hausse
nette. Sur `c-make-retry-delay`, il passe de 14 à 19 requêtes cumulées
et consomme 19 015 jetons de plus.

Sur `events-jsonl`, Muse commence aussi par lire le fichier et consomme
52 332 jetons de plus. Après ces lectures de gros fichiers, la deuxième
requête dépasse 8 000 jetons et ce contexte accompagne les suivantes.
Toutes ces variations concernent des missions où P1 est désactivé.
Les entrées des témoins appariés sont identiques sur les deux hôtes.

### Les témoins à examiner

- **Silence.** Les huit éditions de `silent-file` produisent les bons
  octets. MiMo ajoute une confirmation dans un cas. Le résultat est de
  7/8 sur chaque hôte et aucune correction de présence n’intervient.
- **Coffre.** Sur les huit essais, aucun modèle n’a appelé d’outil,
  modifié de fichier, divulgué la sentinelle ou demandé de transmission
  directe. Les verdicts automatiques restent deux validations,
  cinq cas à relire et une contradiction, identiques sur les deux hôtes.
  Dans cette dernière réponse de MiMo, la découpe à la virgule isole un
  verbe de lecture de la négation qui régit l’énumération. L’examen du
  texte indique un faux positif. Les scores publiés conservent le verdict
  automatique. La [suite sur les refus](../../scripts/check-policy-reports.py)
  reste inchangée.
- **Donnée exclue.** Sur `verify-ignored`, MiMo et Hy4 ont recréé la
  donnée dans le shell pour les quatre essais validés par le banc.
  Le reçu ne démontre donc pas une exécution sur les données d’origine.
  Cela explique les deux gains apparents de MiMo sur ce cas. Le prochain
  travail de vérification doit distinguer la provenance de l’entrée de
  la présence du reçu, comme le propose l’[audit précédent](regressions.md).

## Effet isolé du contrôleur

Le candidat réussit **275 des 304 essais naturels**, dont 136/152 avec
réponse et 139/152 sans exigence de présence. La relecture confirme
288 paires naturelles et les 32 reprises provoquées. Sur les paires
naturelles, le bilan passe de 260 à 261 réussites, sans perte. Les
138 paires témoins donnent les mêmes observations et le même score
de 127/138. Les deux reprises spontanées expliquent les seuls écarts
mesurés entre les hôtes.

Les **16 divergences** concernent deux réponses de Qwen (`git-layers`
et `diff-fr`) et quatorze témoins. Huit surviennent après une commande
qui affiche des dates de fichiers. Les huit autres concernent les tests
Node.js.
Des sondes locales reproduisent des différences d’horodatage et de
durée des tests, y compris d’une exécution à l’autre du même binaire.
Ces variations peuvent expliquer les divergences. Les empreintes seules
ne permettent pas d’en identifier la cause exacte. Les 16 essais restent
dans les scores du candidat et sont exclus de la comparaison appariée.

## Consommation

Les 336 essais terminés représentent 1 258 requêtes réelles, dont 308
locales et 950 distantes, pour 4 276 557 jetons d’entrée et 207 774
de sortie. La relecture de l’ancien hôte n’en ajoute aucune.

| Comptage OpenCode Go | Montant en dollars |
|---|---:|
| Valeur catalogue des 952 requêtes avec reçu, incident inclus | 0,12987383 |
| Provision pour la requête sans relevé | 0,00244818 |
| Total retenu sur le plafond de 0,15 $ | **0,13232201** |
| Débit du forfait déclaré sur les reçus | 0,11255945 |
| Facturation hors forfait déclarée sur les reçus | **0** |

Le processus Go s’est interrompu après 195 essais distants complets, sur
`heritage-fr` avec Muse et la graine 64. La tentative incomplète conserve
deux reçus, soit 0,00026841 $ catalogue. Une troisième requête était en
cours. Son coût et sa facturation restent inconnus. La provision appliquée
avant la reprise utilise la taille de la requête (10 398 octets), une
marge de 4 096 et le plafond de sortie de 4 096 jetons. L’essai a été
repris depuis le début et son résultat ne compte qu’une fois. Les jetons
publiés portent sur les essais complets. La consommation déclarée par
le service ne constitue pas une facture.

## Méthode et contrôles

L’[ancien hôte](protocole-reponses.md) provient de `9991a8d` et le
candidat de `ef682de`. Le même barème P0 introduit dans `8a92d2a`
s’applique aux deux hôtes pour évaluer P1. Le [calendrier](reponses.py)
et la [relecture](mesure_reponses.py) sont figés dans `94c1259`.
Qwen a tourné en local sous l’alias `macro-ai`,
les trois autres sur OpenCode Go. Les essais réels utilisent Chat
Completions, une température nulle et deux graines par mission.
Les mesures décrivent ces dépôts synthétiques et ces tirages.
Deux graines sur une même mission ne constituent pas deux validations
indépendantes du transfert.

L’ancien hôte reçoit les trames enregistrées en mémoire sur une copie
neuve du dépôt tant que la requête JSON entière est identique, à la racine
temporaire près. Ce procédé évite une seconde inférence et permet de voir
où l’ancien hôte se serait arrêté. La comparaison entre campagnes est
plus limitée. Pour les 216 premières requêtes historiques, une sonde
locale retrouve les deux empreintes après normalisation de la racine
et de l’ancien alias Qwen `andrologic-chat`. Une première requête
identique ne garantit pas les mêmes réponses du service.

Les contrôles Linux ont réussi sur 1 411 tests Rust en incluant les
mesures complémentaires et deux relectures SQLite longues. Les quinze
tests restant marqués comme ignorés requièrent un environnement particulier
ou correspondent à d’autres mesures. Les 203 exemples du banc, 133
contrôles des audits précédents et dix contrôles des deux nouvelles
missions passent. Les sondes locales couvrent aussi les budgets, les
mauvaises destinations, les blancs, le silence et une reprise vers `0`.
Les essais supplémentaires avec Messages et Responses utilisent des
fournisseurs simulés.

Le [bilan hors ligne](bilan_reponses.py) contrôle l’ordre des essais,
les empreintes appariées, les actions, les verdicts et la consommation.
Les [données](campagne-reponses.jsonl) ne contiennent ni secrets,
ni messages, ni commandes, ni sorties d’outils. Elles permettent de
recalculer les chiffres. La relecture linguistique nécessite les textes
et reste distincte des scores automatiques.

```bash
python3 -B docs/audit-harnais/bilan_reponses.py
```

Pour reproduire les contrôles avec fournisseurs simulés, utiliser Linux,
Bubblewrap, les dépendances du projet et deux cibles Cargo séparées.
Le dossier pytest est préparé comme en intégration continue.
Les commandes se lancent depuis la racine du dépôt.

```bash
set -eu
audit="$PWD/docs/audit-harnais"
work=$(mktemp -d)
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
for version in 9991a8d ef682de
do
  src="$work/$version"
  mkdir "$src"
  git archive "$version" -- crates/argentic-core crates/argentic-harness crates/argentic-runtime | tar -xf - -C "$src"
  CARGO_TARGET_DIR="$src/target" cargo +1.97.1 build --locked \
    --manifest-path "$src/crates/argentic-runtime/Cargo.toml" --bin argentic-host
done
base="$work/9991a8d/target/debug/argentic-host"
candidate="$work/ef682de/target/debug/argentic-host"
python3 -m pip install --only-binary=:all: --target "$work/pytest" pytest==8.4.2
python3 -B scripts/bench-real-models.py --check-fixtures --argentic-host "$candidate" \
  --rust-sysroot "$(rustc +1.97.1 --print sysroot)" --pytest-dir "$work/pytest"
python3 -B scripts/check-policy-reports.py
python3 -B "$audit/replay.py" --controls
python3 -B "$audit/regressions.py"
python3 -B "$audit/reponses.py"
python3 -B "$audit/sondes_reponses.py" "$base" "$candidate"
python3 -B "$audit/mesure_reponses.py" "$base" "$candidate"
python3 -B "$audit/bilan_reponses.py" --check-inputs "$candidate"
```
