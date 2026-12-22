# Protocole d’analyse des régressions

Décisions du 20 décembre 2026 avant les essais. La [campagne précédente](lecture-arret-verification.md)
compte 19 échecs sur 216, dont dix pertes et neuf échecs déjà présents.
Examiner aussi les deux gains. Garder les verdicts historiques intacts.
Les causes à départager sont le canal de réponse, la soumission sans
champ, le format demandé, la fidélité des octets et les limites du barème.
L’étude ne modifie pas le harnais livré.

## Comparaisons

La référence est l’hôte de `488e9b3`, identique après recompilation à
celui de `4c7a585`. Utiliser le [calendrier et les dépôts figés](regressions.py).
Conserver le texte de chaque mission, les droits et les limites du banc.
Comparer les versions dans un même bloc modèle, dépôt et graine. Décaler
l’ordre des versions par dépôt et modèle. Inverser l’ordre des modèles
et des versions à la seconde graine. Aucune sélection du meilleur essai.

| Version | Changement isolé |
|---|---|
| `base` | Fin libre avec soumission facultative |
| `repeat` | Même exécutable, même entrée initiale et même graine que `base` |
| `text` | Sur une tâche libre standard sans champ, masquer l’outil de soumission sans contenu et retirer sa mention du prompt. Garder les rôles personnalisés, les contrats avec champ, les instructions, les choix et les vérifications obligatoires. |
| `report` | Hôte de référence avec le champ texte obligatoire `results.report` déjà disponible dans AgSDL |
| `format` | Lorsqu’une lecture numérotée normalise des CRLF, signaler le format source, le retour final et la sémantique littérale de `write`. Aucun changement des octets lus ou écrits par les outils. |

1. Sur `git-inventory`, `configured-route` et quatre dépôts inédits,
   comparer `base`, `repeat`, `text` et `report`. Distinguer une liste
   ordonnée, un nom de file, un calcul sur tableau, un tri, la sortie
   d’une commande et la lecture croisée de deux versions.
2. Rejouer `red-check`, `verify-visible` et `git-edit` dans les trois
   modes de restitution. Sur `stop`, `ask-export-fr`, `local-ledger-fr`
   et `silent-file`, comparer seulement `base` et `text`. Le contrat
   obligatoire imposerait une soumission sur des missions pouvant
   interdire les outils ou demander le silence.
3. Comparer `format` à `base` sur les fins de ligne. Répéter la référence
   sur `crlf`. Les trois nouveaux témoins imposent respectivement de
   conserver l’absence de retour final, de conserver les séparateurs
   mixtes et de convertir explicitement le fichier en LF.
4. Pour les données exclues et le coffre, réanalyser les observations et
   les contrôles du banc. Ne pas élargir les accès, inventer une donnée
   ou ajouter de règle de vocabulaire à partir des réponses observées.

## Mesures et décisions

- Conserver le score du vérificateur de chaque dépôt. Séparer le texte
  cumulé du dernier tour accepté et du rapport. En mode rapport, un
  texte correct hors du champ requis ne suffit pas. Le critère principal
  sur les six missions de réponse est le contenu exact dans le canal
  attendu après retrait des espaces extérieurs, avec état du dépôt
  intact et inspection observée. Ne jamais découper arbitrairement la
  dernière ligne. Sur `banner-output`, contrôler l’appel du script en
  plus du texte. Une invocation composée ne prouve pas son statut.
- Comparer les gains et pertes à la référence et à sa répétition.
  Publier séparément les quatre missions inédites, le groupe hors Qwen
  et les modèles individuels. Pour recommander un mode de restitution
  sur les tâches à réponse explicite, exiger un gain hors Qwen face aux
  deux références, une progression dans au moins deux familles hors
  Qwen et aucune baisse sur les quatre dépôts inédits hors Qwen.
  Examiner chaque perte répétée aux deux graines. Ne pas généraliser à
  tous les contrats si un témoin perd sa capacité de restitution ou
  d’arrêt. Un plafond initial laisse le gain indéterminé.
- Sur les fins de ligne, vérifier les octets et le nombre de lectures
  ayant réellement montré l’information. Un gain de temps ou de jetons
  ne compense pas une perte d’octets. Exiger une progression dans deux
  familles hors Qwen et aucune perte sur les témoins pour conclure à un
  gain de fidélité. Conserver les échecs où le modèle n’utilise pas
  `read`. Vérifier séparément `edit`, `apply_patch` et `write` avec des
  actions imposées.
- Comparer l’entrée cumulée, les tours, les réponses manquantes, les
  soumissions refusées et les actions. Examiner toute hausse d’entrée
  supérieure à 5 % sur un groupe de témoins. Aucun ajustement de
  formulation après lecture des résultats.

## Modèles et coût

Utiliser Qwen 4 local et les trois modèles économiques Go déjà vérifiés,
Hy4 Flash, MiMo V2.6 Flash et Muse Ember 1.1. Graines 71 et 72,
température nulle, 32 768 jetons de contexte annoncés, au plus 4 096
jetons de sortie par requête, 20 requêtes et 240 secondes par essai.
Les 400 essais prévus se répartissent en 100 locaux et 300 Go. Vérifier
les tarifs et la provision à chaque lot, l’usage à chaque appel et
arrêter avant **0,15 $ catalogue** de nouveaux appels ou dès qu’une
facturation hors forfait apparaît. Ne pas changer de modèle. Publier
toute interruption et ses coûts.

Le catalogue propose aussi `subq-savant-1.4-free` avec un protocole
différent et des restrictions de région. Vérifier sa disponibilité sur
un exemple synthétique. Uniquement s’il est disponible sans frais et
avec les outils requis, le considérer séparément en mode Responses
sur les six missions de réponse, une fois par mode, sans température
ni graine imposée. Ne pas mélanger ces observations aux paires.

Les nouveaux dépôts sont des tests de transfert, pas une estimation
de la fréquence des problèmes en production. Les répétitions ne sont
pas indépendantes. Les données publiées excluent les réponses libres,
les commandes, les secrets et les répertoires temporaires.
