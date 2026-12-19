# Outils et prompts d’Argentic face à dix harnais locaux

Pour l’état après les corrections, consulter [l’audit croisé sur quatre modèles](audit-harnais/README.md)
et [les contrôles comparatifs des outils](audit-harnais/architecture.md).

Cet audit décrit l’état avant les corrections. Les trois priorités ont été
implémentées dans `2fb413f` et [comparées avec Qwen 4](argentic-harness-evaluation.md#effet-des-trois-corrections-sur-qwen-4).

**Recommandation pour Argentic 0.2.0** — Garder les noms actuels et prendre
OpenCode comme référence pour les appels courants. Sur six opérations simples,
cinq appels OpenCode ont déjà la forme attendue par Argentic. La différence
porte sur `edit`. Pour la fin du travail, le mode workflow de ZCode et les
sous-agents d’oh-my-pi donnent des exemples plus proches du contrat AgSDL.

Trois changements méritent un essai en premier.

1. Dire dès le premier tour si la soumission est obligatoire. Aujourd’hui,
   un contrôle final peut l’imposer sans qu’aucun champ soit requis.
2. Corriger les erreurs de lecture et de recherche à l’endroit où le modèle
   les rencontre. En particulier, `grep` peut ignorer une demande de pagination.
3. Distinguer une substitution, un patch et une réécriture complète en une
   phrase, avec les paramètres exacts. Vérifier ensuite si des erreurs de
   vocabulaire subsistent avant d’introduire des alias.

Cette analyse porte sur le code local d’Argentic à `ed2ee6f035` et les
[révisions du corpus](#sources-locales). Elle ne permet de connaître ni
les données d’entraînement des modèles ni la fréquence des appels en
production. La ressemblance d’un schéma mesure la possibilité de réutiliser
un appel. Seul un essai avec le modèle visé mesure le bénéfice.

## Quels appels passent sans traduction ?

Voici six opérations courantes sur un projet texte. La comparaison porte
sur les noms, la casse et les arguments des schémas présentés au modèle. Elle exclut les paramètres
optionnels, les transformations propres à un fournisseur et les extensions.
Un ✓ signifie que la forme de référence satisfait le schéma Argentic.
Les autres cases indiquent le nom ou les champs qui changent. Les outils sont comparés
lorsqu’ils sont disponibles, même si le profil par défaut les masque.

| Référence | Lire | Trouver un chemin | Chercher du texte | Créer | Remplacer | Exécuter |
|---|---|---|---|---|---|---|
| **Argentic** | `read(path)` | `glob(pattern)` | `grep(pattern)` | `write(path,content)` | `edit(path,old_text,new_text)` | `shell(command)` |
| OpenCode, profil avec édition | ✓ | ✓ | ✓ | ✓ | `oldString,newString` | ✓ |
| pi | ✓ | `find` | ✓ | ✓ | `edits[].oldText,newText` | `bash` |
| oh-my-pi, mode hashline | ✓ | `glob(path)` | ✓ | ✓ | `edit(input)` | `bash` |
| deepseek-harness | `file_path` | ✓ | ✓ | `file_path` | `file_path,old_string,new_string` | `bash(description,command)` |
| ZCode | `Read(file_path)` | `Glob` | `Grep` | `Write(file_path,content)` | `Edit(file_path,old_string,new_string)` | `Bash` |
| jcode | `file_path` | `agentgrep` en mode `find` | `agentgrep(query)` | `file_path` | `file_path,edits[].old_string,new_string` | `bash` |
| Deep Agents, instantané avec exécution | `read_file(file_path)` | ✓ | ✓ | `write_file` | `edit_file` | `execute` |
| Hermes Agent | `read_file(path)` | `search_files` avec `target=files` | `search_files` | `write_file` | `patch` | `terminal` |
| Codex, profil `exec_command` et patch libre | commande | commande | commande | `apply_patch` | `apply_patch` | `exec_command(cmd)` |

Le dixième dépôt, `openmuse`, contient OpenFuse. Son agent de conversation
confie des travaux durables à `delegate_task` et vérifie leur état avec
`agent_status`. Il ne fournit pas un jeu comparable de six opérations de
code. Sa règle de confirmation par le serveur est pertinente pour AgSDL.

Le score d’OpenCode est limité à ces six gestes. Par exemple, ajouter
`timeout` à `shell` ou donner à `grep` le chemin d’un fichier suffit à perdre
la compatibilité. Chez pi, la sélection de base de la session comprend
`read`, `bash`, `edit` et `write`. Chez oh-my-pi, `glob` accepte aussi
`pattern` à l’exécution alors que le schéma propose `path`. La comparaison
ne pondère ni la popularité des projets ni leurs liens de parenté.

## Ce que voit le modèle, outil par outil

Les [définitions natives](../crates/argentic-harness/src/tools/mod.rs)
et les [règles d’exécution](../crates/argentic-harness/REFERENCE.md#direct-tools)
s’appliquent aux trois protocoles. Chat Completions et Responses exposent
des fonctions JSON, Anthropic Messages des outils avec `input_schema`.
Le transport change, les arguments restent les mêmes. En particulier,
Responses utilise ici `strict: false`. Le moteur doit savoir répondre à un
appel qui sort du schéma.

### Lecture et recherche

| Outil | Ce que le modèle peut réutiliser | Écart à expliquer ou à corriger |
|---|---|---|
| `read` | OpenCode et pi ont `path,offset,limit`, première ligne à 1. Hermes utilise aussi cet index. | Argentic lit du texte UTF-8, jusqu’à 8 Mio, et préfixe chaque ligne par son numéro et une tabulation. OpenCode sait aussi ouvrir un répertoire. Deep Agents compte depuis 0 et jcode emploie `start_line`. Orienter vers `list` pour un répertoire autorisé. |
| `list` | Même usage que `ls` de pi ou Deep Agents et que `read` sur un répertoire chez OpenCode. | `list({})` donne les entrées immédiates de la racine 0. Les fichiers cachés lisibles peuvent apparaître ici et manquer dans une recherche récursive. Garder la distinction et l’indiquer dans l’aide. |
| `glob` | `pattern` et `path` se retrouvent chez OpenCode, DeepSeek et Deep Agents. | Le motif part du répertoire désigné. Pour trouver aussi les fichiers imbriqués, employer `**/*.rs`. Les fichiers cachés et ignorés sont filtrés par défaut. `include_ignored` ne change aucune permission. |
| `grep` | `pattern,path,include` chez OpenCode et DeepSeek. Même usage de `context` chez pi. | Expression régulière Rust par ligne, chemin de répertoire, résultat `chemin:ligne:texte`. pi accepte un fichier et `glob`, OpenCode accepte un fichier et `literal`, ZCode renvoie d’abord des noms. Préciser le filtre `include`, la casse via `ignore_case` et la pagination. |

Les quatre outils utilisent `root` (0 par défaut), `limit` et `cursor`.
Le modèle reçoit un objet JSON avec `text` et `next_cursor`. La mention
« Pass next_cursor » de certaines [pages tronquées](../crates/argentic-harness/src/tools/output.rs)
peut inviter à recopier la mauvaise clé. Utiliser partout la formulation
déjà présente dans la réponse de `grep` qui indique le champ de destination.
Exemple pour la page suivante, avec une valeur de curseur illustrative.

```json
{"pattern":"parse","path":"src","include":"*.rs","cursor":"<valeur de next_cursor>"}
```

Conserver les critères, y compris un éventuel `offset` de lecture. La taille
`limit` peut changer. Une recherche partielle faute de budget demande de
réduire le périmètre, même si toutes ses pages ont été lues.

### Écriture et commandes

| Outil | Parenté et différences | Recommandation |
|---|---|---|
| `write` | Même paire `path,content` que pi, oh-my-pi et OpenCode. Argentic crée les parents et remplace le fichier entier. Après une lecture suivie d’une modification concurrente, le modèle doit recevoir une nouvelle lecture avant de réécrire. | Réserver la réécriture aux créations et aux remplacements complets intentionnels. Une lecture partielle enregistre une version, elle ne garantit pas que le modèle connaît le reste du fichier. |
| `edit` | La paire `old_text,new_text` se distingue dans ce corpus. OpenCode emploie `oldString,newString`. DeepSeek, ZCode, Deep Agents et le mode `replace` d’oh-my-pi partagent `old_string,new_string`. pi et jcode décrivent plusieurs substitutions sur un fichier. | Donner la paire exacte dans l’aide. Copier le texte sans les numéros. Demander un contexte unique avant d’envisager `replace_all`. Garder le diagnostic des lignes ambiguës et le repli limité aux lignes entières. |
| `apply_patch` | Même enveloppe `patch_text` que jcode et `ApplyPatch` de ZCode. Codex accepte un patch libre contraint par une grammaire. DeepSeek emploie `input`, OpenCode `patch(patchText)`. | Garder le JSON commun aux fournisseurs. Indiquer « plusieurs zones, déplacement ou suppression » et montrer que le patch est la valeur de `patch_text`. Ne pas demander une commande shell. |
| `shell` | OpenCode partage `shell(command)`, avec `workdir` et passage possible en arrière-plan. pi exprime `timeout` en secondes, OpenCode en millisecondes. Le délai de restitution de Codex peut rendre une session encore active. | Garder `timeout_ms` explicite (30 000 par défaut, 300 000 au plus). Préciser qu’un appel repart d’une copie filtrée. Lire le statut, les avis de publication et les deux flux avant de conclure. |

L’écart le plus risqué du shell concerne l’état du travail. Sous Linux,
`/workspace` représente la copie de la racine principale. Les racines
supplémentaires se trouvent sous `/directories`. Les outils de fichiers
prennent un numéro de racine et un chemin relatif. Les chemins absolus
de l’hôte affichés dans l’environnement ne sont pas des arguments à recopier.
Un `cd` ne prépare pas l’appel suivant. Les dépendances ignorées peuvent
manquer, les écritures exclues disparaissent et Git peut montrer une référence
synthétique. Conserver ces précisions même si le prompt général est raccourci.

### Plan, délégation, skills et MCP

| Outil | Référence la plus utile | Ce qui change dans Argentic |
|---|---|---|
| [`plan`](../crates/argentic-harness/src/loop/plan.rs) | Codex `update_plan(plan)` emploie les mêmes objets `step,status` et états `pending,in_progress,completed`. OpenCode a `todowrite`, DeepSeek `todo_write`, Hermes `todo_list`. | `steps` remplace la liste entière, de 1 à 32 étapes, une seule en cours au maximum. Rendre cette limite visible avant l’erreur. En mode `planFirst`, le plan peut conditionner la suite, y compris une commande de test. |
| [`delegate`](../crates/argentic-harness/src/loop/delegate.rs) | Deep Agents propose `task(description,subagent_type)`, ZCode `Agent`, OpenCode `subagent` en arrière-plan, Codex `spawn_agent`, Hermes `delegate_task`. | `task` est une chaîne autonome. L’enfant reçoit une conversation neuve, quatre outils de lecture, huit tours au plus et un budget partagé. L’appel attend sa réponse. Demander des chemins et des constats vérifiables. |
| `skill` | DeepSeek charge par `name`, OpenCode par `id`, ZCode par `skill`. Codex distingue `skills.list` et `skills.read`. pi guide la lecture du fichier de consignes. | `{}` liste, `{"name":"<key>"}` active, puis `path` permet de lire un fichier associé. Le catalogue contient **à la fois** `name` et `key`. Décrire sur le paramètre `name` qu’il attend la valeur de `key`. |
| `mcp_search` | Codex `tool_search(query)` publie également les schémas au tour suivant. ZCode dispose de `ToolSearch`. jcode a le même nom `mcp_search` et propose aussi `mcp_call`. | Jusqu’à quatre outils. La requête est une sous-chaîne du nom ou de la description, ou la paire exacte `serveur/outil`. Conseiller un terme distinctif, puis l’appel direct du nom reçu au tour suivant. |
| Outils MCP découverts | DeepSeek utilise aussi `mcp__serveur__outil`. OpenCode associe un espace de noms au serveur. Hermes peut passer par `tool_search`, `tool_describe` et `tool_call`. | Le [catalogue](../crates/argentic-runtime/src/agsdl_host_argentic030/tools.rs) conserve le schéma du serveur. Même un tiret bas dans un composant déclenche un alias opaque `mcp_pair_…`. Conserver l’identité lisible dans la description et recopier l’alias fourni. Rechercher à nouveau si la sélection change. |

Les outils MCP dépendent des serveurs autorisés pour la mission. Leur
inventaire et leurs arguments métier ne sont pas fixes. Ne jamais fabriquer
un nom à partir du serveur. Garder les contrôles au moment de l’appel.

### Fin du travail avec `agsdl_submit_result`

ZCode indique à son agent de workflow quand appeler `submit_result(result)`
et quand répondre en texte. Le sous-agent d’oh-my-pi distingue de même
`yield(data)` et la réponse libre. Ces deux conventions se transfèrent bien
à la décision de terminer. Leurs enveloppes ne conviennent pas à AgSDL.

Dans Argentic, [le moteur](../crates/argentic-core/src/work/submission.rs)
calcule déjà `submission_required`. L’[adaptateur](../crates/argentic-runtime/src/agsdl_host_argentic030/mod.rs)
transmet cette décision à la boucle. Le [prompt système](../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs)
donne les choix et les règles d’instructions, puis demande une soumission
si le contrat réclame un résultat ou une route. Il ne reçoit pas le booléen.

**Cas qui départage les deux comportements.** Deux missions peuvent avoir le
même schéma sans champ obligatoire, sans choix et sans instructions à produire.
Si seule la seconde a un `completionCheck`, une réponse finale en texte suffit
pour la première. La seconde exige un appel, même avec `{}`, pour déclencher
le contrôle. Le modèle ne peut pas déduire la différence du schéma.
La correction après oubli coûte au moins un tour supplémentaire.

Afficher la décision calculée dès le départ. Préserver `results` au pluriel,
`choice` si la route le demande, et `instructions` selon la route. Un rapport
textuel ne doit pas introduire de champ libre dans le résultat. Si un test
vient d’être lancé, attendre sa sortie avant de soumettre. La boucle ignore
une soumission après un échec d’outil de mutation dans la même réponse.
Un code de sortie non nul du shell ne donne pas cette garantie.

## Prompt système et messages de la boucle

### Structure et choix de référence

Le préambule d’Argentic contient déjà l’essentiel du travail de code
commun à Codex et OpenCode. Il demande de lire les conventions, préserver
le travail existant, limiter les changements et vérifier le résultat.
La partie moins familière arrive ensuite, quand le modèle doit déterminer
quelles règles s’appliquent à ce tour.

| Question | Ce que font les références | Choix pour Argentic |
|---|---|---|
| Quel rôle donner au modèle ? | Le prompt de base de Codex détaille autonomie, plan, validation et communication. OpenCode part d’un rôle court et ajoute des consignes selon le modèle. pi compose des conseils à partir des outils actifs. | Garder le préambule court. Faire dépendre les conseils de modification, de test et de plan du registre et du contrat. Un agent en lecture seule peut signaler ses constats sans promettre une modification. |
| Quelles règles sont stables ? | ZCode sépare le fonctionnement du harnais du style de réponse. DeepSeek associe des sections aux outils présents. Hermes assemble identité, consignes, mémoire et contexte de session. | Conserver la séparation entre méthode personnalisable et exigences de l’hôte. `systemPrompt` remplace la méthode et retire le conseil détaillé sur les tests. `appendSystemPrompt` la complète. Vérifier les deux variantes. |
| Quels comportements dépendent du modèle ? | OpenCode masque `edit/write` ou `patch` suivant le modèle. oh-my-pi change le format de l’édition et son aide. Deep Agents propose des consignes spécifiques à certains modèles. | Commencer par une règle de choix commune. Masquer un outil pourrait supprimer une capacité, par exemple la suppression d’un fichier quand le shell est absent. Tester un profil seulement sur un modèle précisément identifié. |
| Quel retour attend l’utilisateur ? | jcode pousse le suivi par tâches et les commits. Deep Agents Code distingue le travail interactif du traitement autonome. OpenFuse exige une preuve du serveur. | Éviter les prescriptions universelles de commit, de point d’avancement ou de longueur. La mission et son schéma déterminent la sortie. Le serveur confirme l’acceptation. |

Dans [l’assemblage initial](../crates/argentic-runtime/src/agsdl_host_argentic030/mod.rs),
le système contient la méthode, l’environnement et les racines, les instructions
de l’agent, le contrat et les règles de priorité du dépôt. Viennent ensuite
les consignes du dépôt et l’aperçu éventuel, l’historique, les données de
référence et enfin la mission. Le contexte du dépôt, les références et la mission
utilisent tous le rôle utilisateur. Les libellés de provenance
sont donc utiles. Le chargement automatique privilégie `AGENTS.md` à la
racine 0, puis `CLAUDE.md` en repli, dans la limite de 8 Kio. Les consignes
locales plus précises restent à lire dans les répertoires concernés.

### Prompts généraux, reprises et agents spécialisés

| Situation | Comportement actuel et rapprochement | Proposition |
|---|---|---|
| [Mission, références et pilotage](../crates/argentic-runtime/src/agsdl_host_argentic030/port.rs) | `Message from …` identifie l’émetteur. Ressources, élément et commentaires sont des données séparées. OpenCode et ZCode distinguent aussi les mises à jour du harnais. | Remplacer le renvoi ambigu au « message courant » par une référence à la mission et aux changements reçus depuis. Un rappel de budget ou un résumé peut être le dernier message utilisateur. |
| Plan en cours et plan refusé | Le plan revient comme donnée temporaire. Le rappel de verrou exige `plan`. Le modèle peut voir le shell avant d’avoir le droit de l’utiliser. | En mode verrouillé, indiquer ce qui est déjà permis et nommer le shell parmi les actions qui attendent le plan. Hors de ce mode, éviter de suggérer un outil absent. |
| [Appel écrit en texte et réponse coupée](../crates/argentic-harness/src/loop/turn.rs) | Le rappel précise que les appels n’ont pas été exécutés. La récupération d’appels textuels est désactivée par défaut. Deep Agents Code recommande de corriger un appel fautif isolément. | Conserver cette information. Conseiller une seule petite modification vérifiable. Fractionner un même contenu en plusieurs `write` sur la même destination écraserait les fragments précédents. |
| [Répétition](../crates/argentic-harness/src/loop/repetition.rs) et budget | Argentic distingue le blocage avec et sans soumission obligatoire. Hermes surveille aussi les appels sans progrès. | Garder les rappels tardifs et courts. Renvoyer le bon paramètre dès la première erreur, avant que la boucle doive intervenir. |
| [Résumé](../crates/argentic-harness/src/loop/compaction.rs) | Codex demande un passage de relais concis. pi et OpenCode structurent les faits à reprendre. ZCode demande un compte rendu plus développé. Argentic protège la mission et marque le résumé comme donnée. | Tester quatre rubriques courtes, objectif restant, changements réels, vérifications et résultats, prochaine action. Garder les chemins exacts et distinguer un test prévu d’un test exécuté. |
| Enfant et dernier tour | Le prompt enfant est indépendant. À la dernière requête, le modèle doit répondre au parent. oh-my-pi explicite aussi la différence entre résultat structuré et réponse libre. | Conserver la réponse libre de l’enfant. Lui rappeler que les chemins sont relatifs à la racine et que le contenu lu constitue des données. |
| [Relecture d’une action](../crates/argentic-runtime/src/agsdl_host_argentic030/review.rs) | Hermes attend un mot parmi trois verdicts. Argentic exige un objet JSON avec `verdict`, pour une action et une mission précises. | Conserver le format fermé et la séparation entre instructions et arguments examinés. Le style conversationnel du parent ne doit pas se propager au relecteur. |
| Soumission manquante, invalide ou contrôle en échec | Le [rappel](../crates/argentic-harness/src/loop/mod.rs) indique les champs requis après un oubli. Le contrôleur distingue la correction des arguments et la reprise du travail après un contrôle. | Donner la règle de fin avant la première réponse. Garder les corrections spécifiques et le choix d’outil forcé de secours. Ne pas demander une resoumission immédiate quand il faut d’abord réparer le travail. |

### Formulations à essayer

Les extraits suivants sont des propositions en anglais, langue des prompts
actuels. Ils remplaceraient les phrases correspondantes. Les règles de
permissions, les consignes de l’agent et les données de route restent en place.

**Recherche et édition**, avec la seconde partie seulement en écriture.

> Use list for directories, glob for file names, grep for matching lines and read for file contents. Use paths relative to the selected root. To continue a page, pass next_cursor as cursor with the same query.
>
> Read existing files first. For one replacement, use edit with path, old_text and new_text. Omit line numbers. For separate changes, moves or deletions, use apply_patch with patch_text. Use write for a new file or a complete replacement.

**Fin obligatoire**, lorsque le moteur l’exige.

> Finish by calling agsdl_submit_result through the tool interface. Follow its schema and the route requirements below. Wait for any checks you run and inspect their results before submitting. If the host requests a correction, address it and submit again.

**Fin libre**, dans les autres cas.

> You can finish with a concise final reply. Report verified findings and any remaining blockers.

Ces phrases ne nécessitent ni exemple de résultat fictif ni second schéma.
En particulier, ne jamais donner un nom de résultat fixe à tous les agents.

## Vérifications et mesure du gain

### Cas reproduits localement

Une sonde temporaire a comparé les schémas de `Registry::definitions()`
et les réponses de `Registry::read_tool` avec le preset `Workspace`, une
racine temporaire et un fichier `a.rs` contenant trois lignes
(`first`, `first`, `third`). Les appels sont indépendants. Cette sonde
n’implique aucun modèle. Elle réutilise les fonctions `registry` et `call`
du [test des outils](../crates/argentic-harness/tests/workspace_tools.rs).

| Appel | Schéma | Observation |
|---|---|---|
| `list({})` | valide | Renvoie `a.rs`. |
| `read({"path":"."})` | valide | Le diagnostic évoque une sortie du périmètre ou un alias invalide. |
| `read({"path":"a.rs","offset":0})` | invalide | Indique correctement que les lignes commencent à 1. |
| `read({"file_path":"a.rs"})` | invalide | Refuse la clé et propose aussi des champs de recherche sans rapport avec `read`. |
| `read({"path":"a.rs","limit":1})` | valide | Renvoie la première ligne et une indication de pagination. |
| `grep({"pattern":"first","path":"a.rs"})` | valide | Renvoie `Not a directory (os error 20)` sous Linux. |
| `grep({"pattern":"first","glob":"*.rs"})` | invalide | Refuse `glob` et énumère aussi les options de `read`. |
| `grep({"pattern":"first","offset":2})` | invalide | Renvoie les lignes 1 et 2, sans avertissement. |
| `grep({"pattern":"first","include":"*.rs"})` | valide | Renvoie les lignes 1 et 2 attendues. |

Une seconde sonde a rejoué dans Argentic les six formes minimales relevées
dans OpenCode. Elle a lu `a.rs`, trouvé `**/*.rs`, recherché `third`, créé
`b.rs` avec le texte `new` et exécuté `pwd` avec succès sous Linux.
L’appel `edit({"path":"a.rs","oldString":"third","newString":"last"})`
a échoué sans modifier le fichier. En remplaçant seulement les clés par
`old_text` et `new_text`, la sonde a vérifié la modification sur disque.
Les cinq réussites concernent ces exemples précis. Les autres harnais ont
été étudiés par lecture du code et des schémas.

**Cause du décalage entre les schémas de lecture et les erreurs.** Les quatre outils publient des schémas séparés, puis
désérialisent leurs arguments dans une même structure `Arguments`. Le moteur
de recherche ne se sert pas du champ `offset` pour décaler les résultats, mais le
champ entre dans l’identité du curseur. Une erreur peut donc proposer une
option ignorée dont la modification invalide le curseur. Aligner la
validation sur chaque outil et orienter vers `cursor`. Garder les refus de
permission génériques lorsqu’un diagnostic plus précis révélerait une entrée
interdite.

Un autre cas reste à tester avec l’adaptateur complet. Un appel inconnu
comme `bash` peut arriver au gestionnaire MCP et produire un conseil de
recherche MCP.
Si `shell` est exposé, un rappel de son nom et de `command` serait plus utile.
Ne pas traduire silencieusement les délais ou exécuter un appel corrigé à
la place du modèle.

La somme utilisée par `file_tool_schemas_document_only_their_own_parameters`
atteint **4 075 sur 4 096 octets** pour les sept outils de fichiers, surcoût
forfaitaire du test compris. Il reste 21 octets selon ce calcul. Réécrire
les descriptions à taille comparable et réserver les conseils de correction
aux erreurs. Ce calcul ne mesure pas les jetons facturés.

### Expérience recommandée

Le [banc Qwen 4](argentic-harness-evaluation.md#qwen-4-sur-la-passerelle-locale)
a mesuré 57 réussites sur 60 et trois expirations, avec 60 vérifications
indépendantes réussies. Les relevés réduits ne conservent pas les arguments
des outils. Ils ne permettent pas d’attribuer les échecs à la nouveauté du
harnais. Le protocole proposé ci-dessous distingue les changements.
Le premier essai publié mesure les trois ensemble.

1. Rejouer les vingt tâches avec le même modèle, le même protocole, les
   mêmes graines et budgets, en alternant l’ordre des variantes sur une
   machine sans autre génération concurrente. Comparer d’abord le témoin
   au seul changement de consigne de fin, puis isoler les diagnostics et
   enfin l’aide à l’édition.
2. Ajouter des paires ciblées avec et sans contrôle final, avec et sans plan
   préalable, puis des cas de pagination, de skill dont la clé diffère du
   nom, de MCP différé et de patch multizone. Séparer ces résultats des
   vingt tâches historiques.
3. Compter par tâche les noms inconnus, arguments rejetés, corrections
   réussies au tour suivant, oublis de soumission et contrôles effectivement
   exécutés après la dernière modification. Conserver des compteurs sans
   chemins, arguments ni sorties. Comparer aussi les verdicts indépendants,
   les requêtes et les jetons, y compris les expirations.
4. Si les confusions d’édition restent fréquentes, tester séparément la paire
   `old_string,new_string` ou celle d’OpenCode sur le modèle concerné.
   Conserver un seul schéma annoncé. Écarter toute variante qui dégrade les
   résultats vérifiés ou les contrôles de permissions.

## Sources locales

Chemins relatifs à chaque dépôt de `~/github/harness`. Les révisions fixent
les versions étudiées. Les noms observés ne décrivent pas chaque extension,
chaque profil de modèle ou toutes les versions antérieures.

| Dépôt et révision | Définitions et prompts consultés |
|---|---|
| `codex@8727186a0a` | Sous `codex-rs/`, `core/src/tools/handlers/{shell,apply_patch,plan,multi_agents,tool_search}_spec.rs`, `ext/skills/src/tools/read.rs`, `models-manager/prompt.md`, `prompts/templates/compact/prompt.md`. |
| `opencode@dc390b6a04` | Sous `packages/core/src/`, `tool/plugin/`, `tool/model-policy.ts`, `tool/mcp.ts`, `session/runner/prompt/system.txt`, `session/system-prompt.ts`, `plugin/system-prompt/`, `session/compaction.ts`. |
| `pi@e23f1932ca` | Sous `packages/coding-agent/src/core/`, `tools/`, `agent-session.ts`, `system-prompt.ts`, `compaction/compaction.ts`. |
| `oh-my-pi@d9a63f498b` | `docs/tools/edit.md` et, sous `packages/coding-agent/src/`, `tools/`, `edit/schemas.ts`, `prompts/system/{system-prompt,subagent-system-prompt}.md`. |
| `ZCode@a4b4445141` | Sous `apps/zcode-cli/packages/`, `contracts/src/tools/`, `core/src/tool/handlers/`, `core/src/context/sections/{identity,workflow-actor}.ts`, `core/src/compact/prompt.ts`. |
| `deepseek-harness@4b399c39a6` | Sous `packages/`, `fs/{tool-fs,tool-fs-search}/src/`, `shell/tool-bash/`, `skill/tool-skill/`, `subagent/tool-subagent/`, `todo/tool-todo/`, `mcp/mcp-client/`, `core/system-prompt/`, `bundle/headless/cordis.patch.yml`. |
| `deepagents@87f6080d9f` | Sous `libs/`, `deepagents/tests/unit_tests/smoke_tests/snapshots/system_prompt_with_execute_tools.json`, `code/deepagents_code/system_prompt.md`, `deepagents/deepagents/profiles/harness/_openai_codex.py`. |
| `hermes-agent@04be1bc06b` | `tools/{file_tools,terminal_tool,delegate_tool,skills_tool,todo_tool,tool_search,approval_smart}.py`, `agent/system_prompt.py`, `agent/tool_guardrails.py`. |
| `jcode@82945fe53c` | `crates/jcode-app-core/src/tool/`, notamment `agentgrep.rs`, `edit.rs`, `mcp.rs`, `communicate.rs`, et `crates/jcode-base/src/prompt/system_prompt.md`. |
| `openmuse@34007f164c` | `README.md`, `apps/server/src/engine/conversation.ts` (OpenFuse). |
