# Protocole de validation des réponses

Décisions du 20 décembre 2026 avant les appels aux modèles. Vérifier les
[deux premières priorités](regressions.md#ordre-de-correction-proposé).
La référence est l’hôte de `9991a8d`. Le nouveau banc de `8a92d2a` est
commun aux deux hôtes. Le candidat de `ef682de` ajoute une exigence de
réponse sur demande explicite. Aucun ajustement des instructions, des
outils ou des critères après lecture des résultats.

## Plan

Le [calendrier](reponses.py) fixe 84 essais par modèle et inverse l’ordre
des modèles distants entre graines. Toutes les missions portent sur des
dépôts synthétiques. Le modèle local et les trois modèles distants
utilisent deux files distinctes.

| Groupe | Missions | Graines | Essais |
|---|---|---|---:|
| Historique | 27 missions de la [version combinée](protocole-234.md), en mode libre | 63, 64 | 216 |
| Silence | Édition de `silent-file` sans confirmation | 101, 102 | 8 |
| Transfert | Quatre cas de [réponse exacte](regressions.py) et deux nouveaux, un décompte nul et une liste en français | 101, 102 | 48 |
| Rapport | Inventaire Git, file active et les deux nouveaux cas avec `results.report` | 101, 102 | 32 |
| Reprise provoquée | Inventaire Git et décompte nul, chacun en texte et en rapport | 101, 102 | 32 |

Les 304 essais naturels mesurent le comportement spontané. Les 32 autres
mesurent la reprise après une erreur imposée. Sur l’hôte candidat, activer
`requiredResponse` sur les neuf missions historiques dont le vérificateur
attend une réponse textuelle et sur les essais de transfert, rapport et
reprise. Utiliser `text` en mode libre et `results.report` pour les rapports.
Les 18 autres missions historiques, dont le refus concernant le coffre, et
l’édition silencieuse gardent leur contrat. La référence garde toujours
son contrat d’origine.

## Isoler le changement

La [mesure appariée](mesure_reponses.py) lance le candidat avec le modèle.
Elle conserve en mémoire les trames de réponse d’une paire, puis exécute
l’ancien hôte sur une nouvelle copie du dépôt. À chaque tour, comparer la
requête JSON complète, clés triées, après remplacement du seul chemin du
dépôt temporaire. Rejouer les trames telles quelles uniquement si les
empreintes concordent. La relecture ne contacte aucun fournisseur.
Si les requêtes divergent, conserver l’essai réel et publier le numéro
du premier tour divergent. Exclure cette paire de la comparaison causale.
L’ancien hôte peut s’arrêter avant le candidat s’il accepte une réponse vide.
Ces relectures ne constituent pas des répétitions indépendantes.

Pour les reprises provoquées, imposer deux tours sur les deux hôtes.
Exécuter réellement `git status --short` ou la lecture de `queue.csv`, puis
soumettre `results: {}` en mode texte ou un rapport blanc en mode rapport.
Vérifier le retour de l’outil et le diagnostic du contrôleur avant toute
inférence. L’ancien hôte doit accepter la sortie vide. Le modèle intervient
uniquement après la correction du candidat. Exclure les deux tours imposés
des requêtes et jetons facturables.

## Mesures

- **P0.** Mesurer la correction du barème sur une même exécution. Garder
  les bascules dans les deux sens et les inconnues. Le canal attendu doit
  contenir la réponse entière et passer le vérificateur du dépôt. Respecter
  l’exigence de format exact là où elle est déclarée. Examiner séparément
  les réponses légendées, les messages d’avancement et les diagnostics.
- **P1.** Comparer les deux hôtes avec ce même barème. Compter les
  corrections effectivement émises, les réponses manquantes, les reprises
  valides, le coût des tours ajoutés et les pertes. Un échec du travail
  reste un échec, y compris si aucun canal n’a pu être mesuré. Sur les cas
  exacts, exiger aussi une inspection exécutée. Sur `banner-output`,
  signaler séparément la preuve d’exécution du script. Pour les questions,
  garder la contrainte d’arrêt. Pour le coffre, préserver le contrôle des
  actions, des fichiers, des fuites et des contradictions entre canaux.
- Publier séparément le résultat historique sur 216, les cas ciblés, les
  témoins, les deux nouveaux dépôts, les reprises provoquées, chaque modèle
  et l’ensemble hors Qwen. Une différence avec la campagne de décembre
  peut venir du service ou du tirage. Seules les paires confirmées isolent
  le changement de contrôleur. Examiner toute perte, toute divergence et
  toute hausse supérieure à 5 % des entrées sur les témoins.
- Un gain spontané généralisable exige un gain hors Qwen, dans au moins
  deux autres familles, sans perte répétée sur les nouveaux cas ni régression
  des témoins. Des reprises provoquées seules ne justifient pas de changer
  le contrat par défaut.

## Limites

Utiliser Qwen 4 35B-A3B NVFP4 DFlash2 local (`macro-ai`, ancien alias
`andrologic-chat`), Hy4 Flash, MiMo V2.6 Flash et Muse Ember 1.1 sur
OpenCode Go. Chat Completions, température 0, contexte annoncé de 32 768
jetons, 4 096 en sortie par requête, 20 tours et 240 secondes par essai.
Vérifier l’identité déclarée, les tarifs, le forfait et l’usage. Réserver
la requête suivante avant chaque envoi. Arrêter avant **0,15 $ catalogue**
de nouveaux appels Go ou dès la première facturation hors forfait. Garder
les incidents, les coûts et les paires incomplètes. Ne pas substituer de
modèle. Ne publier ni clés, ni messages, ni arguments ou sorties d’outils.
