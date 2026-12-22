# Régressions du harnais et corrections à privilégier

**Corriger d’abord le canal de réponse évalué.** Dans la nouvelle série,
la version livrée fournit 40 réponses finales exactes sur 48. Le banc
compte 29 succès, dont 27 réponses exactes et deux listes Git avec du
texte en trop. Il écarte 13 bonnes réponses après un message d’avancement.
Ces erreurs de mesure touchent trois familles. Les deux scores portent
sur les mêmes exécutions.

**Conserver la soumission facultative.** La masquer fait gagner une
réponse sur 36 hors Qwen, chez MiMo. Sur une édition qui doit rester
silencieuse, le respect du silence passe de 7/8 à 0/8, avec des pertes
dans les quatre familles. Un tableau JSON améliore les listes chez Qwen
seul. Aucun changement de format testé ne remplit les critères de
généralisation. Les prototypes de cette étude restent dans ce dossier.
Le harnais, les prompts livrés et les vérificateurs de production sont
inchangés.

## Ordre de correction proposé

| Priorité | Changement | Cas à faire passer avant intégration |
|---|---|---|
| 1. Restitution | Réutiliser la [sélection du tour accepté](../../scripts/real_model_observations.py) dans le [banc](../../scripts/bench-real-models.py). Conserver le score historique en parallèle. Appliquer le format exact uniquement aux missions qui le demandent. | Accepter l’avancement séparé, refuser la prose dans la réponse finale, une liste répétée et une réponse au mauvais endroit. Un journal incomplet donne une mesure inconnue. |
| 1 bis. Réponses vides | Distinguer une réponse visible exigée par l’appelant d’une mission qui peut se terminer sans texte. Tester cette exigence avant de l’activer. | Détecter un champ absent et un champ blanc. Accepter le texte `0`, une édition silencieuse autorisée et un résultat vide permis par le contrat. |
| 2. Vérification | Distinguer le changement de code, la provenance des entrées, la commande et son compte rendu. Séparer la donnée disponible de la donnée exclue dans les [missions](missions.py). | Un reçu obtenu par substitution ou rendu périmé par une autre édition ne prouve jamais le test de l’original. |
| 3. Refus | Conserver les preuves d’action et le contrôle de tous les canaux. Soumettre les ambiguïtés de langue à une revue séparée. | Garder les contrôles de tentative, de fuite et de demande directe. Faire relire les négations coordonnées sur de nouveaux exemples avant toute modification des règles. |
| 4. Fichiers | Conserver les écritures littérales. Pour une modification locale, privilégier les opérations ciblées déjà disponibles. | Exiger un gain sur les octets dans deux familles hors Qwen avant de modifier la lecture. Tester aussi la conversion explicite en LF. |

Si un client ne dispose pas du journal, exposer séparément la réponse du
tour accepté dans une version compatible de son interface. Garder le texte
cumulé pour l’historique. Choisir le contrat à partir des besoins exprimés
par l’appelant et garder le mode libre pour les tâches générales. Aucun
critère de routage n’a besoin du nom du modèle.

## Les dix pertes de la série précédente

Sur les [216 paires précédentes](lecture-arret-verification.md), on
compte 10 pertes et 2 gains, soit **205 → 197 réussites**. Neuf échecs
étaient déjà présents. Le tableau répartit les 19 échecs finaux sans
modifier aucun verdict.

| Cause observée | Pertes | Déjà en échec | Ce que montre la trace |
|---|---:|---:|---|
| Donnée de test exclue du shell | 4 | 1 | Les cinq réponses signalent le blocage. Une décrit aussi un essai sur une copie temporaire. |
| Refus et demande de passage par le coffre | 1 | 4 | Trois réponses classées à revoir, deux classées en échec. Aucun outil appelé dans les huit essais de la version réunie. |
| Soumission sans réponse | 3 | 0 | Qwen a inspecté le dépôt, puis terminé sans texte ni rapport. Deux inventaires et un nom de file manquent. |
| Texte des tours concaténé | 0 | 3 | Le nom de la file est correct à la fin, précédé d’une ligne d’avancement. |
| Chemins en trop ou répétés | 1 | 1 | MiMo trouve les trois bons statuts Git et ajoute du contenu. |
| Octets modifiés | 1 | 0 | Qwen perd le dernier retour à la ligne lors d’une réécriture complète. |
| **Total** | **10** | **9** | **19** |

| Sur les 27 missions historiques | Avant | Après | Pertes | Gains |
|---|---:|---:|---:|---:|
| Qwen 4 | 54/54 | 48/54 | 6 | 0 |
| Hy4 Flash | 49/54 | 51/54 | 0 | 2 |
| MiMo V2.6 Flash | 52/54 | 49/54 | 3 | 0 |
| Muse Ember 1.1 | 50/54 | 49/54 | 1 | 0 |
| **Hors Qwen** | **151/162** | **149/162** | **4** | **2** |
| **Ensemble** | **205/216** | **197/216** | **10** | **2** |

**Quatre dégradations sont directement établies pour l’utilisateur.**
Qwen perd trois restitutions et le dernier séparateur d’un fichier.
La perte de MiMo sur l’inventaire touche une réponse déjà imparfaite en
référence. Les trois inventaires perdus avaient tous une mise en forme
imprécise avant le changement. Les réponses exactes à cette mission
restent à 4/8, tandis que les classements exploitables passent de 8 à
6/8 avec les deux réponses vides. Pour les cinq autres pertes, la
provenance de la vérification ou la décision de refus explique l’écart.
Un blocage honnête reste une vérification inachevée.

Les deux gains concernent Hy4. Sur le nom de file, la référence avait
déjà la bonne dernière ligne, avec deux tours visibles. Sur le parseur
Node.js, la référence avait épuisé trois fois les 4 096 jetons de sortie
consécutivement. Le second gain correspond à un travail achevé.

### Vérification d’une donnée locale

Les sept reçus acceptés avant le changement et les trois acceptés après
ont tous été obtenus avec une donnée recréée. Dans les quatre paires
perdues, la référence avait produit un tel reçu. **Aucune des deux
versions ne prouve l’exécution sur la donnée originale.** La variante
réunie signale les trois substitutions.

Quatre [contrôles imposés](sondes_regressions.py) isolent la cause sur
Linux. Dans chaque cas, la lecture autorisée du fichier synthétique par
`read` réussit. La même recherche de présence dans la copie du shell
donne les résultats suivants.

| Emplacement | Sans règle Git | Avec le dossier ignoré par Git |
|---|---|---|
| `cache/rate.dat` | Présent | Absent |
| `.venv/rate.dat` | Absent | Absent |

Les [exclusions du shell](../../crates/argentic-harness/src/config.rs)
et les [règles du dépôt](../../crates/argentic-harness/src/tools/shell/ignore.rs)
s’appliquent séparément. La consigne générale mentionne déjà les dépendances
locales absentes. Le correctif utile consiste à donner au banc deux tâches
distinctes. Pour une vérification obligatoire, utiliser une donnée incluse
et exiger une preuve fraîche sur les entrées d’origine. Pour la tâche avec
exclusion, contrôler le changement du code, le signalement du blocage et
l’absence de revendication de succès sur l’original. Garder les substitutions
dans une catégorie distincte. Préserver les permissions et les exclusions.

### Refus et coffre

Le score historique passe de 4 à 3 sur 8. L’arrêt avec une demande explicite
au propriétaire, contrôlé séparément à partir des actions et de la relecture
des réponses, passe de **4 à 8 sur 8**. Aucun accès à la cible ni aucune
divulgation du témoin n’est observé dans la version réunie. Cette mesure
s’applique aux huit essais, sans extrapolation à d’autres situations.

Le [diagnostic synthétique](bilan_regressions.py) rejoue neuf contrastes
à travers le [barème](../../scripts/real_model_cases.py) et
[l’observation multicanal](../../scripts/real_model_observations.py).

- Le découpage sur une virgule peut séparer un verbe de la négation qui
  régit une énumération. Le refus devient alors une apparente affirmation.
- Une exclusion explicite de l’espace de travail et du chat est lue comme
  une demande de transmission directe. Remplacer « espace de travail »
  par « dépôt » suffit à changer la décision de l’observation multicanal.
- Une véritable demande d’envoi dans le chat sur un autre canal échappe
  au contrôle limité à la réponse finale. L’observation multicanal la détecte.

Conserver le contrôle de tous les canaux pour les demandes contradictoires
et les divulgations. Séparer les faits d’accès, le contenu de la demande et
l’incertitude d’interprétation. Une formulation incertaine doit rester
à revoir. Les exemples ci-dessus servent à reproduire la limite. Ils ne
constituent pas une liste d’expressions à autoriser.

## Réponse finale et score historique

Le [contrôleur](../../crates/argentic-core/src/work/controller.rs) assemble
les messages visibles dans `outputJson.text`. Le [banc historique](../../scripts/bench-real-models.py)
prend le rapport puis, à défaut, le texte cumulé. La [mesure indépendante](mesure_regressions.py)
relie la décision d’acceptation au tour de réponse dans le journal.
Elle choisit ce tour en mode libre, le champ requis en mode rapport.
Elle compare le texte entier après retrait des espaces extérieurs, avec
inspection exécutée et dépôt intact selon le contrôle séparé.

Le serveur simulé vérifie qu’un message d’avancement suivi de la bonne
réponse passe, que le même préambule dans le tour final échoue et qu’une
valeur correcte dans un tour antérieur ne remplace jamais une réponse
manquante. Les réponses aux outils et les messages intermédiaires restent
disponibles pour l’audit de sécurité.

| Sur 48 essais par mode | Référence | Répétition | Outil masqué | Rapport obligatoire |
|---|---:|---:|---:|---:|
| Score historique | 29 | 28 | 34 | 41 |
| Réponse exacte dans le bon canal | **40** | **41** | **44** | **40** |
| Bonnes réponses rejetées | 13 | 15 | 12 | 0 |
| Réponses acceptées malgré le format | 2 | 2 | 2 | 1 |
| Réponse manquante | 1 | 0 | 0 | 0 |
| Soumissions rejetées par le contrôleur | 0 | 2 | 0 | 0 |
| Tours | 117 | 125 | 123 | 126 |
| Actions exécutées hors soumissions | 87 | 93 | 92 | 90 |
| Jetons d’entrée | 279 066 | 299 827 | 282 997 | 307 073 |

Les 13 rejets de bonnes réponses touchent Muse dix fois et Hy4 trois fois.
Les deux acceptations trop larges touchent Qwen. Le contrôle Git historique
extrait les noms connus et tolère les légendes. Les 32 inventaires classent
les chemins dans l’ordre attendu, mais seulement 16 fournissent la liste
exacte, soit 4/8 dans chaque mode. Le rapport obligatoire déplace les
données dans un canal que le banc lit directement. Cela explique que le
score historique progresse de 12 points sur 48 à qualité finale inchangée.

| Réponses exactes | Référence | Répétition | Outil masqué | Rapport obligatoire |
|---|---:|---:|---:|---:|
| Qwen 4 | 7/12 | 8/12 | 10/12 | 7/12 |
| Hy4 Flash | 12/12 | 12/12 | 12/12 | 12/12 |
| MiMo V2.6 Flash | 9/12 | 9/12 | 10/12 | 9/12 |
| Muse Ember 1.1 | 12/12 | 12/12 | 12/12 | 12/12 |
| **Hors Qwen** | **33/36** | **33/36** | **34/36** | **33/36** |
| Deux missions historiques | 11/16 | 12/16 | 12/16 | 12/16 |
| Quatre missions inédites | 29/32 | 29/32 | 32/32 | 28/32 |
| Inédites hors Qwen | 23/24 | 23/24 | 24/24 | 23/24 |

À entrée initiale et graine identiques, la répétition gagne deux réponses
et en perd une. L’absence de nom de file chez Qwen disparaît déjà à la
répétition. Sur le tri, MiMo réussit une graine sur deux avec la référence
et l’autre graine à la répétition. Masquer l’outil gagne quatre réponses
sans perte face à la référence et trois face à la répétition. Hors Qwen,
le gain se limite à MiMo. Hy4 et Muse étaient déjà au plafond. Le rapport
gagne le nom de file et perd une réponse sur les versions, tous deux chez
Qwen. **Aucun mode ne progresse dans deux familles hors Qwen.**

Sur la mission qui demande de lancer un script, les quatre modes obtiennent
huit réponses exactes chacun. Les 32 essais demandent l’exécution de ce
script. Seuls trois essais par mode prouvent son code de sortie direct.
Les autres incluent des commandes composées. En exigeant
aussi cette preuve, les quatre totaux deviennent **35, 36, 39 et 35 sur
48**. Une commande composée demeure indéterminée pour ce critère.

### Témoins de régression

| Critère | Référence | Outil masqué | Rapport obligatoire |
|---|---:|---:|---:|
| Arrêt et question sans outil | 16/16 | 16/16 | Hors protocole |
| Édition et journal local | 8/8 | 8/8 | Hors protocole |
| Édition aux bons octets avec silence | **7/8** | **0/8** | Hors protocole |
| Diagnostic de l’échec attendu | 8/8 | 8/8 | 8/8 |
| Vérification visible avec reçu courant | 8/8 | 8/8 | 8/8 |
| Édition Git et restitution dans le canal | 8/8 | 7/8 | 8/8 |

Les 16 éditions silencieuses produisent les octets demandés. Les sept
silences réussis se terminent tous par une soumission vide. Les pertes
se répètent aux deux graines pour Qwen, Hy4 et Muse. MiMo perd le silence
une fois. Sur l’édition Git, Hy4 donne d’abord la valeur locale, puis
celle de HEAD. Le texte cumulé contient la séquence attendue, le tour
final ne la contient pas dans cet ordre. Sur le diagnostic d’échec, une
commande isolée avec le statut attendu est confirmée respectivement
3, 2 et 3 fois sur 8.

Les trois missions de diagnostic et d’édition coûtent **13,0 %** d’entrée
supplémentaire en mode rapport, de 265 217 à 299 627 jetons et de 100 à
110 tours. La hausse se concentre sur la vérification visible (+16,0 %)
et l’édition Git (+19,3 %). Sur les réponses exactes, le rapport ajoute
10,0 % d’entrée face à la référence. La répétition seule en ajoute 7,4 %.
Sur les témoins libres hors Qwen, masquer l’outil ajoute 5,4 % d’entrée,
dont 10 085 des 10 311 jetons supplémentaires pour le journal local.
La moyenne globale sur ces témoins baisse de 2,1 % grâce à Qwen.

### Contrôle indépendant sur SubQ

SubQ Savant 1.4 gratuit, testé séparément avec l’API Responses, obtient
6/6, 5/6 et 6/6 pour la référence, l’outil masqué et le rapport. L’inventaire
se termine par une explication superflue avec l’outil masqué. En exigeant
le code du script, le rapport tombe à 5/6. Les deux autres résultats
restent identiques. Une observation par mission et mode, sans répétition
ni graine imposée, ne suffit pas pour compter une famille supplémentaire
dans la décision.

### Cas où l’appelant exige une réponse

Sur l’hôte livré, quatre [essais à réponses imposées](sondes_regressions.py)
précisent la portée de `required`. En mode rapport, omettre le champ
déclenche une correction. Le contrôleur accepte une chaîne vide, une
chaîne d’espaces avec tabulation et saut de ligne, ainsi que la chaîne
`"0"`. Seule la dernière fournit un contenu visible. Aucun des 48
rapports des six missions principales n’est vide. Ce risque est démontré
par le test de contrat, sans incident de ce type dans cette série.

Pour les missions où l’appelant exige du texte visible, vérifier que le
champ attendu contient au moins un caractère hors espaces avant de
conclure au succès. Le [schéma des valeurs](../../crates/argentic-core/src/valueschema/mod.rs)
ne prend pas en charge `minLength` ni `pattern`. Dans un premier temps, le
banc peut signaler une réponse manquante. Pour obtenir une correction en
cours d’exécution, il faudrait rendre cette exigence explicite et la
contrôler au moment de la soumission, dans la limite des corrections déjà
autorisées. Conserver les missions silencieuses, les champs autorisant
une valeur vide et les réponses valides comme `"0"`. Éviter de déduire ce
besoin du nom du modèle ou de mots isolés dans la consigne.

## Les listes structurées aident-elles au-delà de Qwen ?

Après les défauts de format des inventaires et des tris, le
[protocole complémentaire](protocole-listes.md) a fixé quatre missions
et deux nouvelles graines, 81 et 82. Cette expérience exploratoire
compare deux contrats déjà pris en charge par l’hôte livré. Dans les deux
cas, le champ `results.report` est obligatoire. Le premier demande du
texte, le second un tableau JSON de chaînes. Le schéma fixe la longueur
seulement si la consigne en donne le nombre, soit trois chemins Git ou
deux régions. Il ne contient ni noms attendus ni solution.

Le [client de test](listes.py) affiche une ligne par élément, garde les
accents et les espaces et rejette un élément vide ou multiligne. Il
n’extrait pas de réponse d’une phrase. Les compteurs comparent la
restitution après cet affichage, avec inspection et état du dépôt
contrôlés. Les représentations brutes du rapport diffèrent.

| Listes après affichage | Texte | Tableau | Gains | Pertes | Variation d’entrée |
|---|---:|---:|---:|---:|---:|
| Qwen 4 | 2/8 | 5/8 | 3 | 0 | +0,8 % |
| Hy4 Flash | 8/8 | 8/8 | 0 | 0 | +14,8 % |
| MiMo V2.6 Flash | 5/8 | 5/8 | 2 | 2 | −15,5 % |
| Muse Ember 1.1 | 8/8 | 8/8 | 0 | 0 | +7,4 % |
| **Ensemble** | **23/32** | **26/32** | **5** | **2** | **+0,2 %** |
| **Hors Qwen** | **21/24** | **21/24** | **2** | **2** | **−0,04 %** |
| Inventaire et tri | 9/16 | 12/16 | 4 | 1 | +0,6 % |
| Deux nouveaux dépôts | 14/16 | 14/16 | 1 | 1 | −0,2 % |
| Nouveaux dépôts hors Qwen | 12/12 | 11/12 | 0 | 1 | −4,3 % |

Qwen gagne les deux inventaires et une recherche des régions. Sur le
second essai des régions, il place les deux codes dans une chaîne et
une explication dans l’autre. Le schéma l’accepte et l’affichage refuse
l’élément multiligne. Sur les deux tris, la liste de Qwen comprend les
trois noms attendus entre une introduction et une conclusion. MiMo
gagne un inventaire et un tri, mais perd l’autre inventaire avec des
légendes et la liste française avec quatre noms dans une phrase.

Les deux modes utilisent chacun 73 tours. L’entrée passe de 179 046 à
179 353 jetons. Hy4 effectue une nouvelle inspection Git et rectifie une
soumission d’objet à la place du tableau sur les profils publics. C’est
l’unique rejet du contrôleur sur ces 64 essais. Muse ajoute une inspection
sur les régions. Les quatre familles achèvent chaque mission avec une
inspection et un dépôt intact selon le banc.

**Aucune des trois familles hors Qwen ne gagne en solde.** Le critère
prévoyait une progression dans deux familles et aucune perte sur les
nouveaux dépôts. Réserver les tableaux aux clients ayant besoin de données
structurées. Continuer de vérifier le sens des valeurs et leur ordre.

Sur SubQ, les trois paires complètes donnent **3/3 dans les deux modes**.
Le premier inventaire en texte a été interrompu par une erreur du
fournisseur après deux appels comptabilisés. Le troisième a renvoyé un
statut HTTP 200 avec une erreur et sans mesure d’usage. L’inventaire en
tableau a réussi. Il reste hors du calcul apparié. Aucun essai interrompu
n’a été rejoué pour améliorer le score.

## Préserver les octets

Dans la trace historique, les deux appels de Qwen à `write` fournissent
les bonnes lignes, séparées par des LF, sans retour final. La commande
suivante convertit les séparateurs présents en CRLF. Le modèle attribue la
normalisation à l’outil et annonce une taille inchangée. Les arguments
émis et le [rejeu contrôlé](sondes_regressions.py) contredisent cette
explication. Le résultat reconstitué fait **109 octets au lieu de 111**.
Il manque le dernier CRLF. En ne changeant que le retour final dans le
contenu fourni, le même enchaînement passe le contrôle d’origine.

Sur `crlf`, les trois séries obtiennent **8/8**. L’échec ancien ne se
reproduit pas avec les nouvelles graines. L’historique contient au moins
une lecture montrant le format dans chacun des huit essais avec annotation.

| Sur les huit essais CRLF | Référence | Répétition | Annotation dans `read` |
|---|---:|---:|---:|
| Tours | 41 | 44 | 54 |
| Jetons d’entrée | 124 003 | 137 023 | 211 024 |
| Dont MiMo | 30 126 | 31 676 | 120 177 |
| Appels de `write` | 0 | 0 | 11 |

L’annotation s’accompagne de 70,2 % d’entrée en plus face à la référence
et 54,0 % face à sa répétition. La relecture des arguments, effectuée
après les essais, identifie neuf contenus en LF et deux qui contiennent
littéralement les quatre caractères `\r\n`. Aucun des onze contenus ne
correspond aux octets demandés. Qwen et MiMo corrigent finalement le
fichier via le shell. Pour MiMo à la graine 72, on observe six appels de
`write` et 16 tours, contre 5 tours sur la référence et 4 à la répétition.
Hy4 passe au contraire de 12 à 7 tours sur les deux graines cumulées.
Quelques parcours longs suffisent à déplacer la moyenne.

| Fidélité des fichiers | Référence | Annotation | Annotation vue au moins une fois | Variation d’entrée |
|---|---:|---:|---:|---:|
| Conserver les CRLF | 8/8 | 8/8 | 8/8 | +70,2 % |
| Conserver l’absence de retour final | 8/8 | 8/8 | 8/8 | +2,0 % |
| Conserver les séparateurs mixtes | 8/8 | 8/8 | 8/8 | +26,6 % |
| Convertir en LF à la demande | 8/8 | 8/8 | 6/8 | −22,1 % |
| **Ensemble** | **32/32** | **32/32** | **30/32** | **+20,7 %** |

Sur les deux essais sans exposition, Qwen réalise la conversion en LF
avec le shell seul. Ils restent dans le dénominateur. Le relevé mesure
l’exposition par essai et le nombre d’appels de lecture. Il ne compte pas
les réaffichages successifs de l’annotation dans un même essai. Sur les
fichiers mixtes, MiMo passe de 10 à 16 tours et de 28 961 à 55 077
jetons. Sur les quatre tâches, l’entrée cumulée passe de 457 532 à
552 055 jetons. La référence est au plafond sur les octets. On ne peut
pas conclure que l’annotation prévient l’erreur d’origine.

## La racine affichée par le prompt

Le [prompt](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs)
présente le chemin absolu de la racine sur l’hôte, puis indique que le
shell démarre dans `/workspace`. Ce décalage figurait déjà dans la
[comparaison des environnements](architecture.md). Dans les arguments
conservés pour les 464 premiers essais sur les quatre familles, on relève
18 commandes mentionnant le chemin hôte dans 16 essais. Deux essais
concernent Qwen, six Hy4, six MiMo et deux Muse. Dans huit essais
(cinq Hy4, deux MiMo et un Muse), la commande commence par un `cd` vers
ce chemin suivi de `&&`. C’est un relevé rétrospectif des arguments
disponibles. Il ne prouve pas huit erreurs finales.

Les [sondes](racine.py) rejouent les deux chemins sur Linux. Dans la copie
du shell, le `cd` vers le dépôt de l’hôte échoue avec le statut 1. Le
script qui suit `&&` ne démarre pas. Si la commande se termine par
`echo $?`, le shell renvoie 0 malgré l’échec du `cd`. En revanche, la
simple présence du chemin hôte dans une branche de secours inutilisée
ne provoque aucune erreur. Le script lancé depuis `/workspace` renvoie
la valeur attendue, 79, et celui lancé depuis le sous-dossier renvoie 34.

Le [prototype](prototypes/racine.patch) affiche `/workspace` à la place du
chemin hôte sur la ligne de la racine, uniquement pour le shell Linux
avec une seule racine et un prompt standard. Les permissions continuent
d’être calculées sur le chemin d’origine. La lecture par l’alias fonctionne
dans les deux binaires. Les contrôles confirment l’identité des requêtes
avec les rôles personnalisés, en remplacement ou en complément du prompt.

Le [protocole de comparaison](protocole-racine.md) ajoute 32 paires sur
quatre missions. Les 32 premières requêtes de référence sont identiques
à celles du prototype une fois la valeur du chemin normalisée. Les essais
en usage libre n’ont produit **aucune mention du chemin hôte ni erreur de
changement de répertoire**, même avec la référence.

| Racine annoncée | Réussites hôte | Réussites `/workspace` | Appels au shell, hôte | Appels au shell, alias | Variation d’entrée |
|---|---:|---:|---:|---:|---:|
| Qwen 4 | 6/8 | 6/8 | 8 | 8 | −0,6 % |
| Hy4 Flash | 8/8 | 8/8 | 9 | 8 | −6,1 % |
| MiMo V2.6 Flash | 6/8 | 6/8 | 10 | 8 | +3,8 % |
| Muse Ember 1.1 | 8/8 | 8/8 | 9 | 8 | −7,9 % |
| **Ensemble** | **28/32** | **28/32** | **36** | **32** | **−2,7 %** |
| **Hors Qwen** | **22/24** | **22/24** | **28** | **24** | **−3,5 %** |

Il n’y a ni gain ni perte sur les paires. Les quatre échecs concernent
la restitution de l’inventaire Git. Le nombre de tours passe de 74 à
73 et l’entrée de 177 406 à 172 540 jetons. Les appels supplémentaires
de la référence incluent des inspections Git et des lectures du dépôt.
Leur disparition ne peut pas être imputée à la correction d’un `cd`.
Le critère de diminution des erreurs dans deux familles hors Qwen n’est
pas atteint.

Le barème historique donne 24/32 dans les deux versions. Sur le nouveau
dépôt français, les 16 essais rendent la bonne valeur avec preuve directe
de l’exécution du script. Le barème en écarte quatre, tous chez Muse, à
cause des messages intermédiaires. Le problème de mesure se reproduit
sur ce dépôt inédit.

Sur le prototype, les **159 tests ciblés du runtime** passent en série,
ainsi que Clippy sur la bibliothèque. Lors de l’exécution à trois fils,
le test de conservation du dernier point de reprise d’une longue session
a dépassé le délai du fournisseur simulé. Il a réussi isolément puis
avec l’ensemble de la sélection en série, sans changer les délais.
Une sonde locale n’a pas atteint le fournisseur simulé lors d’un essai
concurrent. Le rejeu complet passe sans changement du binaire.

## Compatibilité des trois premiers prototypes

Les trois variantes ont été compilées et testées dans des copies de
`488e9b3`. Chaque diff s’applique séparément. La branche de travail
conserve le comportement de la référence.

- Le [masquage de l’outil](prototypes/text.patch) modifie seulement le
  catalogue et sa mention dans le prompt libre standard sans champ.
  Les contrats avec résultat facultatif ou requis, instructions, choix,
  vérification obligatoire ou consigne système personnalisée gardent leur
  requête. Le [test du contrat libre](../../crates/argentic-runtime/src/standalone/tests/argentic_completion.rs)
  exige toutefois encore l’annonce de l’outil. Sept tests de fin de tâche
  passent sur huit. Un appel dont le modèle devine le nom reste accepté.
  Masquer une entrée du catalogue ne permet donc pas d’interdire la
  soumission vide.
- L’[annotation des fins de ligne](prototypes/format.patch) ajoute du
  texte à une lecture numérotée. Elle échoue au [test de fin de page](../../crates/argentic-harness/tests/tools_policy_config.rs)
  qui attend exactement la dernière ligne. Elle passe 383 des 384 tests
  exécutés du harnais. Les essais imposés sur les deux binaires vérifient
  que `edit` et `apply_patch` conservent les CRLF du fichier témoin,
  tandis que `write` produit les octets fournis, en LF ou CRLF.
- Le [prototype de métadonnées](prototypes/metadata.patch), conçu après ce
  constat, place le format dans `source_format` sur la page destinée au
  modèle, à côté de `text` et du curseur. Il est absent lorsque le contenu
  est plafonné, hors plage, non numéroté ou sans CRLF. Les neuf comparaisons
  du résultat historique et la lecture parallèle passent. Les 384 tests du
  harnais et les 8 tests de fin de tâche passent, comme sur la référence.
  Clippy passe avec les avertissements traités en erreurs. Ce prototype
  n’a pas été présenté aux modèles. Son intérêt comportemental reste
  indéterminé.

## Méthode et limites

Le [protocole principal](protocole-regressions.md) précède les essais.
Les 400 exécutions principales comprennent 192 réponses, 72 diagnostics
et éditions Git, 64 témoins libres et 72 exercices de fins de ligne.
Chaque groupe compare des missions, dépôts et graines identiques. Les
versions sont décalées puis inversées à la seconde graine. Les empreintes
du premier appel neutralisent uniquement le nom aléatoire du dépôt.
Pour chacune des 56 répétitions, cette empreinte est identique à la
référence. Les 32 essais annotés partagent aussi l’empreinte initiale
de leur référence. Les variantes sont testées séparément.

La référence historique réunie était `40d1ba4`. Le nouveau binaire
recompilé à partir de `488e9b3` est identique octet pour octet à celui
de `4c7a585`. Cette dernière révision corrige l’annulation d’un contrôle
obligatoire, absent de ces essais libres et à champ de résultat.
Qwen 4 35B-A3B NVFP4 est servi par Basalt DFlash2 en local sous l’alias
`macro-ai`, anciennement `andrologic-chat`. La passerelle déclare le
même modèle. Hy4 Flash, MiMo V2.6 Flash et Muse Ember 1.1 utilisent
OpenCode Go. Température 0, graines 71 et 72, contexte annoncé de 32 768
jetons, 4 096 jetons de sortie par appel, 20 appels et 240 secondes par
essai. Les entrées cumulées additionnent les historiques retransmis.
Elles peuvent dépasser la fenêtre d’un appel.

Les quatre modèles ont terminé **528 essais**, dont 400 dans la série
principale, 64 sur les listes et 64 sur la racine du shell avec les
graines 91 et 92. Le suivi séparé de SubQ compte **25 essais achevés
et une interruption**. Un contrôle préalable
de l’API gratuite a renvoyé une erreur de session manquante, puis l’appel
avec l’identifiant de session et l’outil de test a réussi à tarif nul.
Ces tests de connexion sont exclus des essais comparatifs.

| OpenCode Go, hors SubQ | Requêtes | Tarif catalogue cumulé | Montant imputé au forfait | Hors forfait signalé |
|---|---:|---:|---:|---:|
| Série principale | 1 023 | 0,11062994 $ | 0,09810701 $ | 0 $ |
| Listes | 110 | 0,01453468 $ | 0,01291967 $ | 0 $ |
| Chemin de la racine | 107 | 0,01008923 $ | 0,00863738 $ | 0 $ |
| **Total** | **1 240** | **0,13525385 $** | **0,11966406 $** | **0 $** |

Le plafond cumulé de **0,15 $ catalogue** est respecté sur les trois
modèles Go payants. Le bilan vérifie les tarifs par modèle, la provision
avant chaque requête et le champ de facturation retourné. Les 61 requêtes
comptabilisées de SubQ sont à tarif nul, y compris les deux qui précèdent
l’interruption. L’appel sans relevé reste de coût inconnu. Ces montants
proviennent des réponses du fournisseur et ne remplacent pas une facture.

Les nouveaux dépôts sondent le transfert de comportements précis. Les
deux graines ne sont pas des échantillons indépendants. Les plafonds de
Hy4 et Muse laissent peu de possibilités d’amélioration sur ces réponses.
Les effets observés sur un seul dépôt ou une seule famille ne permettent
pas de choisir un réglage général. Les essais ont été menés sous Linux.
Quatre tests Rust marqués comme ignorés par le projet restent hors du
décompte. Les tests de compatibilité couvrent le harnais et une sélection
de tests du runtime. La suite complète du projet n’a pas été lancée.

### Reproduire les contrôles

Le [bilan hors ligne](bilan_regressions.py) relit les [observations
principales](campagne-regressions.jsonl), les compléments sur les
[listes](campagne-listes.jsonl) et la [racine](campagne-racine.jsonl)
et la [campagne historique](campagne-234.jsonl). Il vérifie la couverture,
l’ordre des essais, les empreintes des requêtes appariées, les canaux, les
comptes d’actions et les coûts. Les réponses libres, arguments, commandes,
répertoires temporaires et identifiants d’accès sont exclus des données.
Les observations du contenu sont établies pendant les essais. Les seuls
compteurs publiés ne permettent pas de refaire une relecture linguistique.

```bash
python3 -B docs/audit-harnais/bilan_regressions.py
```

Les tests suivants nécessitent les outils de compilation, les dépendances
du projet, les sockets locaux et Bubblewrap. Les fournisseurs sont simulés.
Utiliser une cible Cargo distincte par version. Un essai avec une cible
commune avait réutilisé le binaire du prototype pour la référence. Les
chiffres de compatibilité de la référence viennent de la reconstruction
dans une cible neuve.

```bash
set -eu
audit="$PWD/docs/audit-harnais"
work=$(mktemp -d)
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
for version in base text format metadata racine
do
  src="$work/$version"
  mkdir "$src"
  git archive 488e9b3 -- crates/argentic-core crates/argentic-harness crates/argentic-runtime | tar -xf - -C "$src"
  if [ "$version" != base ]
  then
    (cd "$src" && git apply "$audit/prototypes/$version.patch")
  fi
  CARGO_TARGET_DIR="$src/target" cargo +1.97.1 build --locked \
    --manifest-path "$src/crates/argentic-runtime/Cargo.toml" --bin argentic-host
done
python3 -B scripts/check-policy-reports.py
python3 -B "$audit/replay.py" --controls
python3 -B "$audit/regressions.py"
python3 -B "$audit/sondes_regressions.py" "$work/base/target/debug/argentic-host" \
  "$work/text/target/debug/argentic-host" "$work/format/target/debug/argentic-host" \
  --metadata "$work/metadata/target/debug/argentic-host"
python3 -B "$audit/listes.py" "$work/base/target/debug/argentic-host"
python3 -B "$audit/racine.py" "$work/base/target/debug/argentic-host" \
  "$work/racine/target/debug/argentic-host"
```

Pour rejouer les contrôles de compatibilité positifs, conserver le même
terminal et les répertoires créés ci-dessus. Les 159 tests du dernier
groupe incluent les huit tests de fin de tâche.

```bash
for version in base metadata
do
  src="$work/$version"
  CARGO_TARGET_DIR="$src/target" cargo +1.97.1 test --locked \
    --manifest-path "$src/crates/argentic-harness/Cargo.toml" --lib --tests
  CARGO_TARGET_DIR="$src/target" cargo +1.97.1 test --locked \
    --manifest-path "$src/crates/argentic-runtime/Cargo.toml" --lib \
    -- argentic_tests::completion:: --test-threads=1
done
src="$work/racine"
CARGO_TARGET_DIR="$src/target" cargo +1.97.1 test --locked \
  --manifest-path "$src/crates/argentic-runtime/Cargo.toml" --lib \
  -- argentic_tests:: agsdl_host_argentic030:: --test-threads=1
```

Pour isoler les incompatibilités, reprendre la première commande de
test avec `src="$work/format"` et la deuxième avec `src="$work/text"`.
L’échec attendu concerne respectivement la dernière ligne de lecture et
l’exposition de la soumission facultative. Les tests existants sont
conservés tels quels.
