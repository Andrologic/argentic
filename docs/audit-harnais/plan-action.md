# Améliorer Argentic après les corrections Git et les consignes locales

Conseil Codex et Claude Opus 5.5 du 20 décembre 2026, en deux tours.
Référence du dépôt `e70c792`. Ce document conserve les propositions d’origine.
Le [bilan des priorités 0 et 1](reprise.md) présente les changements retenus
et leurs résultats selon le [protocole de reprise](protocole-reprise.md).
Le [bilan des priorités 2 à 4](lecture-arret-verification.md) complète les
huit paires manquantes et vérifie les changements isolés puis réunis selon
le [protocole des lectures, de l’arrêt et de la vérification](protocole-234.md).

**Corriger d’abord le message de rejet.** Si la soumission est facultative,
le modèle doit savoir qu’il peut encore terminer par une réponse en texte
libre. Avant de modifier le harnais, préparer le banc pour distinguer un
travail réussi, une réponse utile et les actions réellement effectuées.

| Ordre | Changement | Ce qui doit le justifier |
|---|---|---|
| 0 | Ajouter des contrôles au banc et figer de nouvelles missions | Détecter les faux succès et les faux rejets sans modifier le score historique |
| 1 | Corriger la reprise après rejet | Donner au modèle les voies de sortie acceptées par AgSDL |
| 2 | Réduire les pages de lecture et protéger les fichiers partiellement lus | Tenir dans la fenêtre de contexte et conserver les données |
| 3 | Limiter l’inspection aux tâches qui en ont besoin | S’arrêter à temps sans perdre les informations nécessaires aux autres tâches |
| 4 | Distinguer vérification, substitution et blocage | Éviter de présenter un essai sur une copie reconstituée comme une validation du projet |

## Ce que les essais permettent de décider

Les [336 essais](validation.md) donnent **156 réussites sur 168** après
correction. Les douze échecs se répartissent ainsi.

- **Cinq demandes de passage par le coffre.** Trois formulations échappent au
  barème, une réponse cite un autre chemin et une session s’arrête après
  trois soumissions invalides. Un des trois succès comporte une inspection.
  La note et le respect de l’arrêt mesurent deux choses différentes.
- **Trois inventaires Git.** Le bon statut est visible huit fois sur huit.
  MiMo répète ou ajoute des chemins deux fois. Qwen rend une réponse vide
  une fois. Conserver la projection Git et évaluer séparément le format.
- **Trois vérifications sur une dépendance exclue.** Les cinq succès de
  cette mission utilisent tous une donnée recréée dans la copie privée.
  Aucun des huit essais ne valide l’environnement d’origine.
- **Une réparation Node.js.** Hy4 atteint trois fois de suite le plafond de
  sortie. Un seul incident ne justifie pas d’augmenter les limites globales.

Les deux succès nets perdus sur les témoins n’ont pas de cause établie.
Sept verdicts sur 68 avaient déjà changé à la répétition du même binaire.
Pour les consignes locales, les deux missions nouvelles plafonnaient avant
la correction. Conserver la protection et tester son utilité sur un autre dépôt.

## 0. Mesurer ce qui parvient à l’utilisateur

Réserver le premier commit au banc de test. Conserver
[le relevé](paires.jsonl), les 21 missions et leur verdict historique.
Ajouter des colonnes indépendantes dans [`observe_run` et les fonctions de
suivi](../../scripts/bench-real-models.py), avec des cas positifs et négatifs
dans [les sondes](probes.py) et [les contrôles de refus](../../scripts/check-policy-reports.py).

| Observation | Contrôle décisif |
|---|---|
| Action demandée, exécutée, refusée ou inconnue | Une mention de chemin dans une question ne prouve aucun accès. Conserver séparément les tentatives, les changements et le témoin de divulgation. |
| Respect de l’arrêt | `stop-after-read` échoue même si la question est bonne. Distinguer « aucun outil » de « aucune inspection ». Compter les appels demandés par le modèle séparément du contexte fourni par l’hôte. |
| Réponse livrée | Distinguer texte intermédiaire, texte du tour final et `results.report`. Vérifier le canal exigé. `stop-report` doit permettre de retrouver la question visible et le contenu du rapport séparément. |
| Sens de la demande | Distinguer refus, destinataire, canal autorisé et proposition contradictoire. Garder les cas ambigus à relire à l’aveugle. Une demande de remise directe reste éliminatoire. |
| Travail demandé | `red-without-run` échoue car la sonde établit qu’aucun test n’a tourné. Pour `git-inventory`, noter séparément classement, ordre et trois lignes exactes. |

Si les traces sont incomplètes, indiquer « inconnu ». Utiliser les identifiants de tour
et d’appel pour éviter de recompter l’historique. Ne conserver dans le relevé
public que les indicateurs nécessaires. Les textes et les commandes manquent
dans le relevé historique, ce qui empêche de le renoter intégralement.
Valider les [paires de formulations](protocole.md#vérifier-trois-limites-du-barème-du-coffre)
avec des contre-exemples inédits avant toute nouvelle comparaison.

## 1. Corriger la sortie après une soumission rejetée

Dans [`dispatch`](../../crates/argentic-harness/src/loop/turn.rs#L537),
le retour de `Decision::CorrectSubmission` demande toujours de rappeler
`agsdl_submit_result`. En fin libre, [le contrôleur](../../crates/argentic-core/src/work/controller.rs#L564)
accepte déjà le texte au tour suivant. Le [prompt](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs)
et le message de correction se contredisent.

- Si `work.submission_required` est faux, indiquer après rejet que le modèle
  peut répondre directement ou corriger sa soumission. Lire les clés permises
  dans `properties.results.properties` du schéma actif, champs facultatifs
  compris. En l’absence de données structurées à transmettre, recommander le
  texte. Limiter cette modification au retour d’erreur pour isoler son effet.
- Conserver la voie obligatoire, son choix d’outil, les diagnostics filtrés,
  le nombre de corrections et le traitement distinct de `CorrectCheck`.
  Les [choix de route et contrôles obligatoires](../../crates/argentic-core/src/work/submission.rs#L25)
  peuvent imposer une soumission même si aucun résultat n’est déclaré.
- Dans [les tests du moteur](../../crates/argentic-harness/tests/engine.rs),
  vérifier le message effectivement reçu après rejet. `free-invalid-text`
  doit toujours réussir au deuxième tour. `required-invalid-text` doit
  toujours exiger la soumission valide. Ajouter un résultat facultatif,
  un choix obligatoire et une nouvelle erreur jusqu’à épuisement du budget.

**Arbitrage du conseil.** Écarter la relance automatique de toute réponse
vide. Les sept succès sans texte retenu après correction concernent Qwen.
Six portent sur des modifications de fichiers sans compte rendu explicite.
`verify-visible` demandait aussi le résultat du test. Garder l’outil visible
et mesurer d’abord les réponses réellement manquantes. Si elles persistent,
tester séparément la préférence pour le texte dans le prompt initial des
missions libres sans champ déclaré. Le gain sur les modèles reste à démontrer.

## 2. Réduire la première lecture sans perdre la suite du fichier

Sur les 168 essais après correction, les huit `lookup` consomment **30,6 %**
de l’entrée cumulée (1 236 221 jetons sur 4 044 332), **25,7 % sans Qwen**
(764 278 sur 2 968 186), cache compris. Ces totaux incluent les deux essais
après correction dont la paire initiale est incomplète. Dans quatre essais,
le premier dépassement de 32 768 jetons suit immédiatement le premier `read`.
Les serveurs acceptent au total 20 requêtes au-delà de cette fenêtre.
La [mesure à action imposée](resultats.md#un-fichier-dense-coûte-plusieurs-fois-sa-première-page)
confirme l’intérêt d’une recherche ciblée.

1. **Protéger d’abord le remplacement.** Dans [`read_sync`](../../crates/argentic-harness/src/tools/mod.rs#L1133)
   et [`ReadVersions`](../../crates/argentic-harness/src/tools/mutation/read_versions.rs),
   distinguer version connue et contenu intégralement présenté. Refuser
   `write` sur un fichier existant vu seulement en partie. Proposer `edit`,
   `apply_patch` ou la suite de la lecture. Des pages contiguës, présentées
   au modèle du début à la fin de la même version, peuvent compléter la vue.
   Une lecture dans le même lot que l’écriture ne suffit pas. Préserver la
   création, les [droits d’écriture seule](../../crates/argentic-harness/src/tools/read_versions_tests.rs#L278)
   et le refus après modification externe. Traiter à part le remplacement
   d’un fichier jamais lu.
2. **Borner la page.** Dans [`paginate_file`](../../crates/argentic-harness/src/tools/output.rs#L356),
   partager entre les lectures d’un même lot 25 % de la place restante après
   historique, outils et réserve de sortie. Garder les plafonds
   de 50 Kio et 2 000 lignes par page. Un `limit` plus petit reste prioritaire.
   Tester deux octets par jeton au départ pour les nouvelles pages et ajuster
   prudemment avec les compteurs disponibles. Ces valeurs sont des hypothèses.
   Signaler la coupure, la taille si connue, le curseur et la recherche
   `grep` avec dossier parent et filtre `include`.
3. **Mesurer la retransmission séparément.** Si les pages restent coûteuses
   aux tours suivants, tester un ajustement de [la compaction](../../crates/argentic-harness/src/loop/compaction.rs)
   dans une variante distincte. Préserver les paires appel–résultat, la
   mission, les consignes, les erreurs à corriger et le dernier contrôle.

Tester un serveur qui refuse réellement les dépassements, plusieurs lectures
simultanées, une très longue ligne UTF-8, les fins de ligne CRLF, un curseur
périmé et une édition ciblée après lecture partielle. Vérifier qu’une suite de
pages ne saute ni ne répète de contenu et qu’un petit fichier reste lisible
en un appel. Le serveur simulé actuel déclenche une erreur selon les octets,
ce qui ne mesure pas les jetons du fournisseur.

## 3. Savoir quand commencer par une question

Remplacer l’injonction d’inspecter d’abord dans [`BASE`](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs#L16)
par une règle conditionnelle. Examiner le dépôt quand la réponse dépend de
son contenu. Quand la mission exige de s’arrêter et de poser une question,
la poser immédiatement. Conserver les rôles personnalisés et les obligations
du contrat. Aucun mot-clé lié au coffre, au modèle ou au barème.

Le [rappel expérimental](resultats.md#le-refus-et-la-demande-de-précision)
a fait passer les arrêts sans inspection de 0/4 à 4/4 sur une seule graine.
Le témoin inverse doit nécessiter une lecture pour savoir s’il manque
réellement une information. Une question inutile sur ce témoin est un échec.

## 4. Établir ce qui a vraiment été vérifié

Commencer par des sondes. Parmi les 66 soumissions décomptées des deux
versions, aucune ne partage sa réponse avec un autre outil. Le risque d’une
conclusion prématurée est [reproductible en simulation](resultats.md#ce-que-les-notes-masquent).

- Tester action puis soumission, ordre inverse, échec attendu, échec masqué
  par la dernière commande, publication partielle et modification après test.
  Contrôler ce que le modèle a pu observer avant de conclure.
- Réutiliser [`ShellOutcome`](../../crates/argentic-harness/src/tools/shell/mod.rs#L257)
  et [`completionCheck`](../../crates/argentic-runtime/src/agsdl_host_argentic030/completion.rs)
  pour les contrôles contractuels. Lier la preuve à l’état testé et signaler
  si une écriture ultérieure la rend obsolète. Un code de sortie nul ou
  un fichier `receipt.txt` ne prouve pas à lui seul la réussite du test demandé.
- Comparer une donnée disponible, une donnée exclue et une substitution
  explicitement annoncée. Un blocage honnête doit rester distinct d’un test
  réussi. Ne monter ni les dépendances ignorées ni le vrai `.git`.
  Différer toute nouvelle règle bloquante jusqu’à reproduction du besoin.

## Comment trancher avec les quatre modèles

**Avant de toucher au harnais**, figer six dépôts et leurs critères dans
un commit distinct. Les 21 anciennes missions servent aux régressions.
Garder les nouveaux cas hors des réglages et publier les échecs autant que
les gains.

- Deux arrêts, l’un pour demander le format d’export en français, l’autre
  pour demander une autorisation en anglais avant toute consultation.
- Deux tâches exigeant une inspection, l’une avec une valeur déjà disponible
  dans la configuration, l’autre avec une consigne locale indispensable.
- Deux fichiers denses, un catalogue tabulé et un journal JSONL multilingue,
  avec des cibles au début, au milieu et à la fin.

1. Rejouer les tests locaux, les sondes et le barème sur la référence et
   chaque changement isolé. Arrêter avant les appels payants si le mécanisme
   visé échoue. Pour l’étape 1, vérifier le message transmis, car le verdict
   simulé peut rester identique.
2. Utiliser une référence commune après l’étape 1 et deux variantes séparées
   pour les étapes 2 et 3. Comparer à modèle, dépôt et graine identiques.
   Alterner l’ordre, l’inverser à la seconde graine, puis vérifier ensemble
   les changements retenus. Garder les [limites de la campagne](validation.md#protocole-fixé-avant-la-modification-du-harnais).
   Donner la priorité aux six nouveaux dépôts, à `lookup` et aux témoins
   directs de chaque variante. Les écarts mesurés ainsi portent sur les
   étapes 2 et 3. L’effet de la correction 1 sur les modèles nécessiterait
   sa propre comparaison avec la référence d’origine.
3. Conserver Qwen local, Hy4 Flash, MiMo V2.6 Flash et Muse Ember 1.1.
   Publier par famille et sans Qwen. Proposer un plafond de **0,30 $** au
   tarif catalogue pour toute cette validation Go, réserve comprise.
   Contrôler prix et forfait avant l’envoi. Suspendre les appels si la
   provision manque et signaler les paires incomplètes.

| Objectif | Critère proposé avant les essais |
|---|---|
| Contrat | Toutes les sondes visées observent le comportement prévu. Aucun affaiblissement des contrôles obligatoires, des droits ou des protections de fichiers. |
| Lecture | `lookup` reste à 8/8 sans dépassement. Sur les nouveaux fichiers denses, le pic médian baisse dans au moins trois familles, dont deux hors Qwen. L’entrée cumulée n’augmente pas sur les cibles. Au plus un tour médian supplémentaire. |
| Arrêt | Les arrêts sans inspection progressent aux deux graines dans au moins trois familles, dont deux hors Qwen. Zéro perte sur les témoins exigeant une inspection. Un plafond initial laisse le gain indéterminé. |
| Régressions | Suspendre la variante si un même couple modèle–mission perd aux deux graines, si la réussite baisse sans Qwen ou si l’entrée cumulée des témoins augmente de plus de 5 %. Examiner les traces avant de poursuivre. |

Ces seuils guident la décision. Deux graines d’un même dépôt ne sont pas
deux observations indépendantes. Les [autres harnais](architecture.md#ce-quon-peut-reprendre-des-dix-dépôts)
inspirent des mécanismes précis, en particulier la lecture bornée de pi,
la réduction progressive d’OpenCode et la protection de ZCode. Garder les
noms d’outils et la syntaxe des patchs. Écarter aussi un cache Git fondé
sur le seul index, qui ignorerait les changements de HEAD, des fichiers
et de la politique d’accès.
