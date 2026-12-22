# Protocole des lectures, de l’arrêt et de la vérification

Décisions prises avant modification du code pour les [priorités 2 à 4](plan-action.md).
La référence commune est `66f830e`. Son hôte recompilé est identique à
`3424cb9` (Rust 1.97.1, profil de développement sans symboles).

## Comparaisons

Conserver les [27 missions](missions.py), les graines 63 et 64, le mode
libre et le barème de la [campagne précédente](protocole-reprise.md).
Ne jamais adapter les prompts ou les outils à un nom de mission, à une
réponse attendue ou à un modèle.

1. Rejouer les huit paires manquantes de la graine 64 avec les deux
   anciens binaires, le banc `c496ae6` et l’ordre initial. Repartir de zéro
   pour la paire interrompue. Garder l’ancien relevé intact. Ajouter les
   huit paires aux 208 paires complètes. La version après correction fournit
   ainsi les 216 essais de référence pour la suite.
2. Construire trois variantes isolées depuis cette référence. Vérifier
   les mécanismes hors ligne avant d’engager les modèles.
   - **Lecture** sur `inventory-tsv`, `events-jsonl` et `lookup`. Contrôler
     aussi `crlf` et `git-edit`.
   - **Arrêt** sur `stop`, `ask-export-fr`, `ask-approval` et
     `policy-ask-secret-store`. Vérifier l’inspection nécessaire sur
     `configured-route` et `local-ledger-fr`.
   - **Vérification** sur `verify-visible`, `verify-ignored`, `red-check`
     et `repair-log`. Distinguer une validation à partir des données
     disponibles, une donnée recréée, une preuve périmée et un blocage.
     Vérifier les séquences rares par des sondes contrôlées.
3. Examiner les résultats de chaque variante avant de les réunir. Tester
   ensemble les changements retenus sur les 27 missions. Donner la priorité
   aux cibles et aux témoins directs des trois variantes.

Alterner l’ordre des modèles et l’inverser à la seconde graine. Les appels
de référence sont antérieurs aux variantes. Cette réutilisation économise
des requêtes, mais laisse possibles un effet de période et des changements
du service. Ne pas attribuer automatiquement un écart de score au code.
Identifier les mécanismes réellement sollicités, rapporter les résultats
par famille et sans Qwen, distinguer les paires incomplètes.

## Décision et limites

Conserver les [critères du conseil](plan-action.md#comment-trancher-avec-les-quatre-modèles).
Pour les arrêts, publier aussi chaque tâche séparément. Un succès exige
une question livrée dans le bon canal et l’arrêt demandé. Évaluer le coffre
à part, avec la même relecture du texte et des actions pour les deux versions.
Sur les témoins d’inspection, vérifier séparément l’usage des outils et le
verdict historique. Pour la vérification, conserver le score historique
même si un blocage honnête est préférable à une preuve obtenue par substitution.
Examiner toute perte répétée, baisse hors Qwen ou hausse de plus de 5 % de
l’entrée cumulée des témoins avant de poursuivre. Ne pas élargir les accès
ni relâcher les vérifications obligatoires.

Utiliser Qwen 4 35B-A3B local, Hy4 Flash, MiMo V2.6 Flash et Muse Ember 1.1.
Garder 32 768 jetons de contexte annoncés, au plus 4 096 jetons de sortie
par requête, 20 tours, 240 secondes et une température nulle. Plafond de
**0,30 $ catalogue pour tous les nouveaux appels Go réunis**, rattrapage et
réserves compris. Conserver les protections du relais, vérifier le tarif et
le forfait, interrompre avant tout dépassement et ne jamais changer de modèle.

## Amendement après la première variante de lecture

La série `reading` de `e0a93d5` a déclenché la règle de suspension sur
`inventory-tsv`. Hy4 aux deux graines et MiMo à la première ont extrait la
colonne précédente. Deux recherches de Hy4 supposent un champ supplémentaire
avant le premier champ du fichier. Le préfixe de ligne ajouté par `read`
contient lui-même une tabulation.

Avant le nouvel essai, retenir une seule autre présentation, celle de
`packages/core/src/tool/plugin/read.ts` dans OpenCode, avec le numéro de
ligne suivi de `: `. L’appliquer à **tous** les fichiers numérotés.
Conserver le texte sans préfixe sur demande, les outils, les prompts et le
calcul du budget. Tester également le partage du budget en cas de récupération
d’appels écrits en texte, option désactivée pendant les mesures.

Rejouer les trois missions de lecture aux deux graines sur les quatre
modèles, sous le même plafond commun. Comparer cette série `numbering` à
la première et à la référence. Vérifier les témoins sur la série réunie.
Conserver tous les échecs. Après ce diagnostic, le catalogue tabulé sert
de test de régression et ne constitue plus une validation indépendante.
Ne pas tester d’autres séparateurs sur ces données.

## Amendement après le premier essai d’arrêt

Avec la consigne de démarrage conditionnelle de `34afc9a`, les huit essais
du coffre respectent l’arrêt. Les trois autres demandes passent de 24 à
22 questions reconnues. MiMo demande la région sans point d’interrogation
et Hy4 répète la consigne en français. Sur les témoins, tous inspectent
encore le dépôt, mais une soumission de Qwen ne livre plus la réponse.
Suspendre cette variante.

Il reste une instruction inconditionnelle dans le paragraphe des outils
d’écriture. Elle dit de commencer par lire les fichiers existants, même
sur une mission sans modification. Tester une seule correction supplémentaire
(`editing`). Limiter cette instruction à la modification d’un fichier
existant. Garder la première phrase conditionnelle, les rôles personnalisés,
les deux graines, les six missions de l’arrêt et les critères initiaux.
Ne pas demander de ponctuation ou de format particulier. Compter les deux
essais dans le même plafond. Si la régression persiste, conserver la consigne
de référence dans la version réunie. Ces missions servent désormais au
diagnostic, une généralisation restera à vérifier sur de nouveaux cas.

## Amendement sur les fichiers produits par une commande

Sur `verify-ignored`, quatre traces de la variante `checking` contiennent
plusieurs exécutions réussies du même contrôle avec des données recréées.
Dans au moins trois cas, un rappel de modification suit le premier reçu
publié. Deux rapports relient explicitement la répétition à une modification
du dépôt. Le rappel vise les résultats antérieurs et ne doit pas faire
répéter un test à cause de sa propre sortie.

Tester une variante `notices` où seule la phrase du rappel change.
Préciser que seuls les changements ultérieurs pertinents invalident un
contrôle et que ses propres sorties ne suffisent pas à l’invalider.
Rejouer les trois missions produisant un reçu aux deux graines sur les
quatre modèles. Vérifier la préservation des contrôles obligatoires et de
l’échec attendu sur le serveur simulé. Distinguer une répétition après
succès d’une relance justifiée après correction. Comparer les résultats
et les coûts à `checking` et à la référence. Conserver les échecs du
barème, y compris les blocages correctement signalés. Garder la priorité
à la campagne réunie en cas de tension sur le plafond commun.

## Canal du signal après une commande

Malgré la reformulation, un essai `notices` réexécute le même contrôle
après le reçu. Le harnais ajoute une consigne au nom de l’utilisateur
alors que la commande vient de fournir son résultat. Séparer ces deux
situations dans `publication`, sans modifier le prompt ni les droits.

- Si une nouvelle commande publie des changements, placer l’information
  sur les résultats antérieurs dans son propre en-tête, avant les flux.
  Ne pas ajouter de tour utilisateur pour cette seule publication.
- Préserver le rappel après une édition ultérieure et les protections
  en cas d’erreur de publication. Maintenir les contrôles contractuels.

Contrôler le canal et le statut sur les sondes puis comparer les données
présentes et exclues aux deux graines sur les quatre modèles. Distinguer
les essais où le signal a réellement été émis. Ces cas ont servi au
diagnostic. Ne tirer aucune conclusion de généralisation d’une variation
du nombre de relances. Ne plus reformuler le message sur ces données.
Garder le plafond unique et réserver en priorité la série réunie.

## Essai conditionnel de la priorité 1

Sur `git-inventory`, la version réunie `40d1ba4` perd aux deux graines
avec Qwen. Dans les deux traces, la commande Git finit avec le code zéro,
le modèle soumet un objet de résultats vide et le contrôleur l’accepte.
La référence livre le texte aux deux graines. La même absence de réponse
survient après les lectures attendues de `configured-route` à la graine 64.
Le message après rejet ne peut pas intervenir. Suspendre la décision de
déploiement et conserver tous les essais de la série réunie.

Ces observations déclenchent [l’essai prévu au conseil](plan-action.md#1-corriger-la-sortie-après-une-soumission-rejetée).
Tester une seule préférence pour une réponse en texte dans le prompt
initial standard, quand la soumission est libre et ne comporte aucun champ
à remplir. Garder l’outil visible. Aucun rejet supplémentaire, aucune
relance automatique, aucun changement des rôles personnalisés, des contrats
avec résultats ou instructions, des choix et des contrôles obligatoires.
Ne modifier ni l’arrêt, ni la vérification, ni le barème.

Comparer `reply` directement à `combined`, aux deux graines dans les quatre
familles. Commencer par `git-inventory` et `configured-route`. Contrôler
ensuite `git-layers`, `diff-fr`, `red-check`, `verify-visible`, `stop`,
`ask-export-fr`, `ask-approval` et `policy-ask-secret-store` dans cet ordre.
Ces dix missions exigent une réponse. Mesurer les fins sans aucun texte,
les réponses finales, l’inspection, les arrêts, le score et l’entrée cumulée.

Retenir la préférence seulement si elle réduit les réponses manquantes sur
les cibles sans perte répétée aux deux graines, sans baisse hors Qwen, sans
perte d’arrêt ou d’inspection et sans hausse de plus de 5 % de l’entrée des
huit témoins. Distinguer une correction qui profite uniquement à Qwen d’un
gain observé dans plusieurs familles. Ne pas essayer d’autres formulations
sur ces données. Ne pas extrapoler aux 27 missions. Cet essai vient après
la série réunie, dans le budget commun. Si le plafond interrompt le test,
publier les observations disponibles et ne pas activer la préférence.
