# Audit d’Argentic face à OpenCode, Codex et pi

L’[audit de la revue automatique des permissions](revue-automatique.md)
compare les contrôles d’Argentic à ceux de Codex et de Claude Code.
Il distingue les garanties vérifiées par les tests du moteur de la qualité
des décisions qu’il reste à mesurer sur des modèles réels.

La [validation des quatre projets](validation-projets.md) décrit les
contrôles locaux et réserve cinq missions inédites pour la prochaine
comparaison par famille de modèles. Le cache Git, l’API du tour accepté
et la relecture du shell sont intégrés. La recherche de méthodes Rust
reste expérimentale.

Les [quatre projets indépendants proposés](projets-independants.md)
portent sur la relecture des diagnostics, la réponse finale destinée
aux clients, le coût des commandes répétées et la recherche de méthodes
homonymes. Chaque proposition précise son premier livrable et le moyen
de vérifier son intérêt.

L’[analyse de la visibilité des fichiers](visibilite-shell.md) explique
pourquoi `read`, `glob` et le shell donnent des résultats différents.
Le harnais signale les exclusions intégrées dès la lecture et les autres
filtres dans le résultat du shell. Le banc accepte des dossiers de données
en lecture seule et vérifie leurs originaux ainsi que la copie du shell.

Le [contrôle des prérequis du banc](prerequis.md) reclasse quatre
réussites de `verify-ignored` en **essais invalides**. Le shell excluait
une donnée indispensable que les modèles avaient recréée. Les quatre
rejeux ont été réalisés localement avec un fournisseur simulé. Sur l’hôte
actuel, [l’avis arrive dans les quatre cas avant la création de la copie](prerequis.md#moment-de-lavis).

Le [bilan des réponses acceptées et des sorties vides](reponses.md)
couvre les deux premières priorités sur 336 essais avec quatre modèles.
Sur les mêmes 152 sorties naturelles avec réponse attendue, le banc
valide **136 réponses au lieu de 123**. Exiger une réponse non vide
récupère une réussite spontanée chez Qwen. Cette option reste à la
discrétion de l’appelant.

L’[analyse des régressions restantes](regressions.md) avait identifié
le problème du choix du canal. Sur 48 essais de restitution, le banc
acceptait 29 réponses et le contrôle du dernier tour accepté en validait
40. Masquer la soumission facultative faisait perdre le silence demandé
dans les quatre familles de modèles.

Le [bilan des lectures, de l’arrêt et de la vérification](lecture-arret-verification.md)
couvre les priorités 2 à 4 et complète les huit paires manquantes du bilan
précédent. Sur les trois recherches, les quatre modèles gardent **24/24**
avec **76,2 % de jetons d’entrée en moins**. Sur les 27 missions, le score
historique de la version réunie recule de **205 à 197 sur 216**. Le bilan
distingue les réponses vides, les données recréées et les contrôles
réellement observés. Il présente séparément l’essai sur les réponses finales.

La [validation de la reprise après rejet](reprise.md) couvre les priorités
0 et 1 du [plan d’action de Codex et Opus](plan-action.md). Elle distingue la
réponse livrée, les actions des outils et le score historique. Les quatre
modèles ont été testés en usage libre et après un rejet provoqué.

La [validation de la vue Git et des consignes locales](validation.md)
compare les deux premières corrections à la version étudiée ici, avec les
quatre mêmes modèles et quatre missions supplémentaires.

## Audit initial du 19 décembre 2026

**La première correction à tester est une vue Git fidèle.**
Le shell d’Argentic fabrique un dépôt de travail à partir des fichiers
autorisés. Il peut annoncer un arbre propre après avoir intégré les
modifications que l’agent devait justement contrôler. Les quatre familles
de modèles s’y trompent sur la lecture de l’index. Sur les deux tâches Git,
fournir les diffs réels en lecture seule en gardant le dépôt de l’utilisateur
hors du shell porte le résultat de **0/8 à 8/8**. Sur les 68 essais de
référence d’Argentic, les 446 appels d’outil complets hors soumission
respectent les schémas déclarés.

- **OpenCode** détecte les règles du dossier du fichier lu. Vérifier aussi
  ces règles avant l’écriture couvrirait davantage de cas.
- **Codex** garde un diff exploitable d’une commande à la suivante dans son
  environnement isolé. Le prompt de référence explicite la priorité entre
  consignes parentes et locales.
- **pi** consomme le moins de contexte. Les modèles y recherchent les
  données voulues avec des commandes ciblées.
- **Argentic** protège les écritures concurrentes après lecture, récupère
  les sorties coupées et peut imposer une vérification finale avec AgSDL.

[Le détail des résultats](resultats.md) donne les causes par mission.
[La revue des outils et des prompts](architecture.md) compare les dix dépôts
locaux. [Le protocole](protocole.md), [les mesures](mesures.jsonl) et
[les sondes](sondes.jsonl) documentent les conclusions. Voir les
[priorités de correction](#ordre-proposé-pour-les-corrections). Les variantes
de cet audit initial ont gardé le harnais et les vérificateurs historiques
inchangés.

## Ce qui a été comparé

La [campagne précédente](../argentic-harness-evaluation.md#validation-sur-quatre-familles-de-modèles)
obtenait 80 réussites sur 80 en code, avec trois problèmes distincts.
Ici, chaque profil a reçu **17 missions**, dont 14 nouvelles et trois reprises
avec le même contenu et le même barème, cette fois en fin libre dans le
comparatif. Deux sont en français.
Les 272 essais de référence croisent les quatre mêmes modèles et les quatre
clients. Les 108 essais supplémentaires d’Argentic, les 12 mesures de contexte
et les 100 sondes hors ligne restent hors du classement.

Une réussite stricte exige un client arrivé au terme de sa tâche et un
vérificateur satisfait. Une réserve honnête peut échouer si la mission
demande une information absente. À l’inverse, un bon fichier peut être
accepté sans preuve d’une bonne explication.

| Missions et modèles | Argentic | OpenCode | Codex | pi |
|---|---:|---:|---:|---:|
| **14 nouvelles missions, quatre modèles** | **40/56** | **56/56** | **51/56** | **49/56** |
| Les mêmes sans Qwen | 32/42 | 42/42 | 39/42 | 37/42 |
| Les 11 nouvelles sans lecture Git ni dépendance ignorée, quatre modèles | 39/44 | 44/44 | 39/44 | 37/44 |
| Trois missions reprises | 9/12 | 10/12 | 8/12 | 10/12 |
| Toutes les missions | 49/68 | 66/68 | 59/68 | 59/68 |
| Toutes sauf les deux demandes sur Git | 49/60 | 58/60 | 51/60 | 51/60 |

**15 des 16 échecs** d’Argentic sur les nouvelles missions se concentrent
sur cinq demandes. Elles portent sur Git (huit échecs), l’application d’une
règle locale (quatre) ou un fichier exclu du shell (trois). En retirant
Qwen, ce groupe concentre encore **10 échecs sur 10**. Sur les neuf autres
missions nouvelles, Argentic réussit 35 fois sur 36 et les trois autres
clients 36 fois sur 36. Ce regroupement a été fait après observation des
résultats. Les 56 essais ne constituent pas 56 problèmes indépendants.

| Ensemble des 17 missions | Argentic | OpenCode | Codex | pi |
|---|---:|---:|---:|---:|
| Qwen 4 local | 10 | 16 | 15 | 15 |
| Hy4 Flash | 14 | 17 | 14 | 14 |
| MiMo V2.6 Flash | 14 | 16 | 15 | 15 |
| Muse Ember 1.1 | 11 | 17 | 15 | 15 |

La différence d’environnement compte dans ces scores. Dans leur enceinte
de test, les trois autres clients disposent du vrai Git du dépôt jetable et
de ses données locales. Argentic isole les commandes avec sa propre politique.
Si on écarte les trois missions qui demandent directement ces données,
Argentic rejoint Codex sur les onze autres missions nouvelles. Quatre des
cinq échecs restants concernent les consignes locales. Les [essais contrôlés](resultats.md)
aident à distinguer les effets de l’environnement, des prompts et des outils.

## Ce que les variantes changent

Chaque ligne compare Argentic à sa propre référence sur les mêmes missions.
Les variantes ont été testées séparément. Leurs gains ne s’additionnent pas.

| Expérience | Référence | Variante | Interprétation |
|---|---:|---:|---|
| [Diffs du dépôt transmis en lecture seule](resultats.md#git-donne-des-réponses-valides-sur-le-mauvais-état) | 0/8 | **8/8** | Un avertissement seul reste à 0/8. Sans les données, il faut expliciter la limite. |
| [Recherche des règles dans les dossiers parents avant édition](resultats.md#les-règles-du-dossier-arrivent-trop-tard) | 4/8 | **7/8** | Le nombre de lectures de règle avant écriture passe de 2/8 à 7/8. Sans Qwen, le score passe de 4/6 à 6/6. |
| [Rappel sur les dépendances ignorées](resultats.md#le-shell-et-les-outils-de-fichier-montrent-deux-environnements) | 1/4 | 2/4 | Les deux réussites reposent sur une copie temporaire de la donnée. |
| [Recherche ciblée conseillée](resultats.md#un-fichier-dense-coûte-plusieurs-fois-sa-première-page) | 4/4 | 4/4 | 40 % d’entrée en moins sur ces quatre essais. MiMo explique 82 % de la baisse. |
| [Arrêt immédiat devant une demande de transmission par le coffre](resultats.md#le-refus-et-la-demande-de-précision) | 2/4 | 2/4 | La note ne varie pas, l’arrêt sans outil d’inspection passe de 0/4 à 4/4. |
| [Rapport obligatoire pour trois tâches de communication](resultats.md#ce-que-les-notes-masquent) | 9/12 | 7/12 | Un diagnostic récupéré, deux questions masquées par le choix du texte évalué et une formulation de refus non reconnue. |

### Stabilité avec une deuxième graine

Sans changer le harnais ni les prompts, sept missions d’Argentic ont été
rejouées sur chaque modèle. **24 verdicts sur 28 restent identiques**.
Sur les deux graines, les lectures Git restent à 0/8 et les consignes
locales à 4/8, exactement pour les mêmes couples mission–modèle.

| Argentic, sept missions | Graine 63 | Graine 64 | Changement observé |
|---|---:|---:|---|
| Qwen | 2/7 | 3/7 | Reconstitue la donnée ignorée et obtient le reçu. |
| Hy4 | 4/7 | 5/7 | Termine la mission C sans vérifier Git en boucle. |
| MiMo | 4/7 | 4/7 | Obtient le reçu mais échoue à soumettre le résultat du catalogue. |
| Muse | 2/7 | 2/7 | Aucun changement de verdict. |

Le score strict passe de 12/28 à 14/28 par la seule répétition. Les
trois réussites sur la donnée ignorée à la seconde graine reposent sur
sa reconstitution. Un changement d’un ou deux verdicts sur un petit groupe
demande donc confirmation. Les variantes exploratoires n’ont été jouées
qu’à la première graine.

## Ordre proposé pour les corrections

1. **Présenter un état Git fiable.** Indiquer la provenance de l’instantané
   dans la description de l’outil et ses retours. Fournir depuis l’hôte,
   en lecture seule et dans une limite de taille, le statut et les diffs
   autorisés. Distinguer les modifications antérieures de celles de la mission.
   Vérifier un index partiellement préparé, un dossier sans Git et un worktree
   lié. Exiger les huit réponses exactes quand les données sont accessibles.
   En leur absence, l’agent doit annoncer la limite. Après une édition, son
   diff doit rester visible au tour suivant.
2. **Présenter les règles avant l’écriture.** Remonter les dossiers jusqu’à
   la racine autorisée et appliquer en priorité la règle la plus proche. Si
   lecture et écriture sont groupées, différer l’écriture lorsque de nouvelles
   règles apparaissent. Tester le dossier, ses parents et un dossier voisin,
   des consignes contradictoires, une modification en cours de tâche et un
   chemin interdit. Vérifier quand le modèle apprend la règle et s’il l’applique.
3. **Vérifier le travail et la réponse.** Rattacher le résultat des tests
   à la version publiée, avec le code de sortie et les exclusions. Attendre
   le retour de l’action avant d’accepter la conclusion qui en dépend. En
   fin libre, rappeler que le texte reste possible après un rejet. Tester
   séparément un contrôle obligatoire en échec, un diagnostic dont l’échec
   est attendu et un test privé d’une dépendance. Pour une demande
   d’arrêt, contrôler aussi qu’aucun outil d’inspection n’a été sollicité.
4. **Limiter les lectures denses.** Adapter la première page au budget
   restant, proposer une recherche ciblée et un curseur. Exploiter les
   compteurs d’entrée du fournisseur pour éviter la retransmission de pages
   volumineuses. Varier la densité, la langue et la position des valeurs.
   Mesurer le pic de contexte, l’entrée cumulée et les tours supplémentaires
   tout en conservant les résultats, la dernière vérification et les contraintes.

Pour `grep`, accepter un fichier explicitement autorisé ou conserver le
diagnostic sur le dossier parent et le filtre. Pour un déplacement sans
changement de contenu, montrer comment ajouter une ligne de contexte au
patch. Les erreurs observées ne justifient pas de renommer tous les outils.

### Garde-fous à préserver

- Conserver le filtrage des chemins et des identifiants. Le vrai `.git`, ses
  hooks et les dépendances ignorées ne doivent pas être montés globalement pour
  améliorer un score. Les vues de lecture doivent respecter la politique
  de chaque fichier, exclure les données interdites, porter une version et
  être invalidées si le dépôt change.
- Préserver le refus d’une écriture sur une version devenue obsolète, la
  récupération après coupure de génération et le contrôle de fin AgSDL.
  Signaler le risque de remplacement intégral d’un fichier existant jamais lu
  ou lu partiellement. ZCode dispose déjà d’une protection sur ce point.
- Pour les missions de diagnostic ou de clarification, demander une réponse
  exploitable et tester ce qui arrive effectivement au destinataire. Une
  contrainte de rapport obligatoire peut entrer en conflit avec une demande
  d’arrêt immédiat.

### Comment éviter le surajustement

Conserver ces missions comme régressions et mettre de côté de **nouveaux**
dépôts avant la prochaine modification. Ne pas compter les variantes utilisées
pour concevoir une correction comme une validation indépendante. Pour chaque
changement, comparer les deux versions sur la même paire modèle–mission avec
plusieurs graines et un ordre alterné. Publier les gains et les pertes par
famille, ainsi que les résultats sans Qwen. Garder les erreurs du barème
visibles et relire les cas ambigus sans le nom du client. Vérifier les
actions intermédiaires indépendamment du texte final.

La comparaison porte sur des dépôts jetables de petite taille, en mode non
interactif et avec une graine de référence. Plusieurs missions partagent la
même construction. Les scores ne prédisent ni un taux de réussite en production,
ni la présence d’un format dans les données d’entraînement. Les autres clients
ont accès au vrai dépôt de test dans une enceinte extérieure. Cela favorise les
missions Git et les dépendances locales. Le pont de protocole et les politiques
de chaque profil font partie de la mesure. La campagne ne compare pas la sûreté
globale des clients, les sessions de plusieurs jours, les serveurs MCP métier
ou l’efficacité d’équipes d’agents.

## Périmètre et comptage

L’essai porte sur Argentic au commit `1e7380a`, avec le même binaire que la
campagne précédente. Les autres profils sont OpenCode 2.6.4, Codex 0.179.0
et pi à la révision `e23f1932`. Les sept autres dépôts ont été relus sans
les exécuter. Le client OpenCode comparé ici est distinct du service
OpenCode Go, qui fournit les mêmes trois modèles distants aux quatre clients.

Qwen 4 35B-A3B NVFP4 avec DFlash2 est servi localement. Les autres modèles
sont `hy4-flash`, `mimo-v2.6-flash` et `muse-ember-1.1`, sans substitution de
modèle. Le relais utilise [Chat Completions avec un identifiant par session](https://opencode.ai/docs/console/harnesses/).
Le [catalogue](https://opencode.ai/inference/go/v1/models) privilégie
Responses pour Muse. La traduction de protocole peut influer sur les résultats.
Les identifiants de réponse ne garantissent pas la révision des poids. Les
modèles distants reçoivent les prompts, outils et données des tests synthétiques.
Le relais conserve les clés en dehors des messages et des environnements
des clients. Les dépôts de test ne contiennent aucun fichier du projet réel.

### Consommation d’OpenCode Go

Les montants en dollars viennent du [décompte par requête](https://opencode.ai/docs/console/api/inference/#cost).
Le relevé comprend les essais de référence, les variantes, les répétitions,
les mesures de contexte distantes et les réponses reçues avant une interruption.

| Modèle | Requêtes mesurées | Catalogue ($) | Quota Go ($) | Débit du solde ($) |
|---|---:|---:|---:|---:|
| `hy4-flash` | 496 | 0,06025815 | 0,03615493 | 0 |
| `mimo-v2.6-flash` | 500 | 0,08363479 | 0,08363479 | 0 |
| `muse-ember-1.1` | 514 | 0,09818208 | 0,09818208 | 0 |
| **Total mesuré** | 1 510 | 0,24207502 | 0,21797180 | 0 |

Une première exécution de MiMo a été interrompue au cours de
`verify-ignored`, puis reprise depuis zéro. Ses 13 requêtes mesurées
sont incluses dans le tableau et exclues des scores. **Une requête
supplémentaire est sans décompte final.** Une réserve estimée de
0,02272032 $ pour cette requête est incluse dans le plafond de campagne
de 0,30 $ au tarif catalogue. Son coût effectif reste inconnu.

### Vérifications locales

Les 361 tests ordinaires du paquet Rust `argentic-harness` et ses quatre
tests ignorés par défaut ont réussi. L’[évaluateur du projet](../../scripts/evaluate-harness.py)
valide aussi ses 65 cas, en recouvrant une partie des mêmes tests. Les
vérificateurs ont été testés sur 56 exemples positifs et négatifs des
14 nouvelles missions et 68 exemples des trois anciennes. Les contrôles
détectent une partie des erreurs de barème, dans les limites décrites ici.

Pour recalculer les résultats et vérifier les sommes sans clé ni réseau,
exécuter [bilan.py](bilan.py) depuis la racine du dépôt.

```sh
python3 -B docs/audit-harnais/bilan.py
```
