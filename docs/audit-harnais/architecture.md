# Où le harnais aide ou gêne le modèle

Cet examen porte sur le code Argentic de `1e7380a`. Le [premier inventaire](../argentic-harness-comparaison.md)
décrit une révision antérieure. Depuis cet inventaire, le prompt reçoit bien la décision
de soumission, le schéma de `apply_patch` présente un exemple complet et certains
arguments inconnus déclenchent un diagnostic ciblé. Les lignes ci-dessous décrivent
l’état retesté. La [procédure](protocole.md) sépare les essais libres, les variantes
de configuration et les actions imposées par un fournisseur simulé.

## Ce que voient les modèles

Le premier envoi de chaque profil montre les différences réellement exposées aux
quatre modèles. La taille du catalogue est celle du tableau `tools` sérialisé en
JSON compact UTF-8 après adaptation à Chat Completions. Elle exclut les messages.

| Profil exécuté | Outils visibles au départ | Octets |
|---|---|---:|
| pi | `read`, `bash`, `edit`, `write` | 2 841 |
| Argentic, fin libre | `read`, `list`, `glob`, `grep`, `agsdl_submit_result`, `write`, `edit`, `apply_patch`, `shell`, `delegate` | 5 300 |
| Argentic, rapport obligatoire | Mêmes noms, schéma de résultat différent | 5 343 |
| Codex | `exec_command`, `write_stdin`, `view_image`, demande utilisateur et trois outils de gestion d’objectif | 7 281 |
| OpenCode | `edit`, `glob`, `grep`, `question`, `read`, `shell`, `skill`, `write`, `execute` | 10 068 |

Le profil Codex de ces modèles passe par le pont Responses et travaille surtout
avec des commandes. Il ne présente pas d’outil indépendant `apply_patch`.
Un exécutable de ce nom est néanmoins disponible dans le shell de Codex et les
modèles l’utilisent. OpenCode présente `edit` et `write`. Les comparaisons portent sur
ces profils précis. Il faut donc distinguer l’interface déclarée des actions effectives.
Le corpus ne permet pas de savoir sur quels harnais les modèles ont été entraînés.
La familiarité se mesure ici par les choix, les arguments refusés, les corrections
et la capacité à mener la mission à terme.

## Même action imposée, modèle simulé

Les [62 contrôles des profils](protocole.md#contrôles-hors-ligne) emploient le
profil `hy4-flash` et un serveur local qui dicte les actions. Sur Codex, la
lecture de contrôle passe par `cat`. Les tirets indiquent que le profil
n’expose pas l’outil natif correspondant. Chaque cellule documente un essai
synthétique. Elle ne mesure pas la fréquence d’une erreur chez les modèles.

| Observation | Argentic | OpenCode | Codex | pi |
|---|---|---|---|---|
| Le code 1 du processus parvient au modèle | Oui | Oui | Oui | Oui |
| Une réponse textuelle coupée par la limite entraîne une seconde requête | Oui | Oui | Non, erreur du tour via le pont | Non, texte incomplet conservé |
| Une commande livrée avec la même coupure modifie le fichier | Non | Non | Non | Non |
| Le client redemande une réponse après cette commande coupée | Oui | Oui | Non, erreur du tour via le pont | Oui |
| Une lecture de `lib/a.py` fait apparaître la consigne de `lib/AGENTS.md` | Non | Oui | Non | Non |
| Une lecture par `cat` fait apparaître cette consigne | Non | Non | Non | Non |
| Lecture et écriture dans une même réponse, le fichier a changé dès la seconde requête | Oui | Oui | Oui | Oui |
| Valeurs rendues par les trois lectures dans le shell, attendues à 38, 56, 71 | **71, 71, 71** | 38, 56, 71 | 38, 56, 71 | 38, 56, 71 |
| Un diff créé dans une commande est encore visible à la suivante | Non | Oui | Oui | Oui |
| Le shell peut lire la donnée ignorée de `.venv` | Non | Oui | Oui | Oui |
| Une donnée créée sous `.venv` survit au changement de commande | Non | Oui | Oui | Oui |
| `edit` accepte un bloc LF dans un fichier CRLF et conserve les CRLF | Oui | Oui | — | Oui |
| Déplacement par patch sans bloc de contenu | Refusé | — | Refusé via le shell | — |
| Même patch avec une ligne de contexte inchangée | Accepté | — | Accepté via le shell | — |
| `write` remplace un fichier existant sans lecture | Oui | Oui | — | Oui |
| `write` remplace les deux lignes après lecture d’une seule | Oui | Oui | — | Oui |
| `write` préserve une modification humaine intervenue après la lecture | **Oui** | Non | — | Non |
| Octets du résultat de la première lecture du catalogue | 54 178 | 60 070 | — | 51 258 |
| `grep` accepte le chemin d’un fichier | Non, indication du correctif | Oui | — | — |

Le périmètre est important. La protection de version concerne ici un `write`
natif. Ces contrôles ne prouvent pas la même propriété pour un programme qui
écrit via le shell. L’exclusion de `.venv` est une frontière délibérée. Monter
indistinctement les répertoires ignorés ou le `.git` de l’utilisateur exposerait
des informations et des exécutables supplémentaires.

La sonde `scope-batch` précise la limite de la découverte automatique. Le
premier envoi ne comprend le marqueur du dossier chez aucun client. OpenCode
l’ajoute à la requête suivante, alors que le remplacement a déjà eu lieu.
Chez Codex et pi, la lecture proposée en premier a même renvoyé la nouvelle
valeur dans cet essai. L’ordre peut varier. Si une consigne susceptible
d’influer sur l’écriture apparaît après la décision du modèle, l’hôte
devrait suspendre cette écriture et lui présenter la consigne.

Après une coupure de texte, Argentic ne conserve que la réponse complète.
La sortie collectée pour OpenCode concatène les deux textes. [pi renvoie une
erreur d’outil au modèle](https://github.com/earendil-works/pi/blob/e23f1932cad1d985051348ab7c02fddeaaec5f9f/packages/agent/src/agent-loop.ts#L273)
si la réponse coupée contient un appel. Le [pont du banc](../../scripts/real_model_chat_bridge.py#L94)
retire les appels incomplets avant que Codex puisse les traiter. Ces observations
ne permettent pas de prédire une session Codex avec un fournisseur Responses natif.

Le résultat du déplacement concorde avec le [parseur Argentic](../../crates/argentic-harness/src/tools/patch.rs#L142)
et le [parseur de Codex](https://github.com/openai/codex/blob/8727186a0a0e097f5e4496ba830f5d59c235b88c/codex-rs/apply-patch/src/streaming_parser.rs#L53).
Les deux exigent un bloc. Une erreur qui donne l’exemple minimal d’une ligne de
contexte inchangée éviterait au modèle de recopier le fichier ou de changer d’outil.

## Prompt et messages de la boucle

| Étape Argentic | Effet observé ou prévu par le code | Comparaison et piste |
|---|---|---|
| [Rôle et environnement](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs#L135) | Le préambule demande d’inspecter, de préserver, de vérifier et de rendre compte. `systemPrompt` le remplace et retire aussi le rappel détaillé sur les tests. `appendSystemPrompt` le complète. Le modèle reçoit le chemin absolu de l’hôte et le chemin du shell. | [pi assemble ses rubriques selon les outils](https://github.com/earendil-works/pi/blob/e23f1932cad1d985051348ab7c02fddeaaec5f9f/packages/coding-agent/src/core/system-prompt.ts#L149). Afficher en priorité les chemins utilisables et les limites invariantes du shell, y compris avec un rôle personnalisé. |
| [Consignes de projet](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs#L31) | Lecture à la racine de `AGENTS.md`, à défaut `CLAUDE.md`, dans la limite de 8 192 octets. L’aperçu indique au plus 12 entrées sur 256 octets. L’hôte vérifie les droits et filtre les identifiants. La découverte dans les dossiers est laissée au modèle. | [OpenCode cherche après une lecture][oc-read]. [DeepSeek projette les changements à l’étape suivante][ds-scope]. Rendre les règles applicables disponibles avant la première écriture, avec portée, déduplication et contrôle d’accès. |
| [Mission et données](../../crates/argentic-runtime/src/agsdl_host_argentic030/mod.rs#L1062) | Le contexte de dépôt occupe un message séparé. Le préfixe et les messages de mission sont protégés lors de la réduction de l’historique. | Conserver la séparation des rôles et les marqueurs de données. Le test des tickets reste un exemple bénin. |
| [Budget et récupération](../../crates/argentic-harness/src/loop/turn.rs#L144) | Une sortie tronquée ne déclenche pas l’exécution des outils incomplets. La boucle peut rappeler l’interface d’appel, réclamer un résultat ou réserver la fin du budget. | Garder les rappels conditionnels. Pour un appel correct qui donne une réponse trompeuse, le rappeler sous une autre forme ne suffit pas. |
| [Répétition](../../crates/argentic-harness/src/loop/repetition.rs#L7) | Empreintes des actions et des échanges, avertissement et arrêt. La sonde de lecture identique d’un fichier absent s’arrête au cinquième tour. | [Hermes distingue les cycles et les opérations de suivi][hermes]. Surveiller aussi les recherches différentes qui explorent en vain la même ressource absente. |
| [Réduction du contexte](../../crates/argentic-harness/src/loop/compaction.rs#L76) | L’estimation utilise trois octets par jeton. Des aperçus, résumés puis omissions permettent de libérer de l’espace. Le serveur peut déclencher une récupération par erreur explicite. | [OpenCode réduit le contenu par paliers][oc-compact]. Exploiter les compteurs d’entrée effectivement renvoyés par le fournisseur lorsque la densité dépasse l’estimation. Garder la mission, les contraintes et la preuve du dernier test. |
| [Correction et fin](../../crates/argentic-harness/src/loop/turn.rs#L529) | Une mutation de fichier refusée reporte la soumission du même lot. Une soumission acceptée clôt le lot, les appels suivants sont écartés. Le rapport peut être vide si le contrat le permet. | [OpenFuse distingue le statut d’une action et son reçu][fuse]. Exiger la preuve adaptée à la mission. Un échec attendu peut constituer le résultat demandé. |

### La reprise après une soumission refusée

En fin libre, le [prompt initial](../../crates/argentic-runtime/src/agsdl_host_argentic030/prompt.rs#L203)
rend la soumission facultative. Pour les missions du banc sans résultat déclaré,
le [schéma](../../crates/argentic-runtime/src/agsdl_host_argentic030/mod.rs#L1330)
interdit d’ajouter des champs à `results`. Si le modèle en propose un,
le [message de correction](../../crates/argentic-harness/src/loop/turn.rs#L641)
lui demande systématiquement de rappeler l’outil. Le contrat permet pourtant
toujours de terminer avec du texte.

Les [sondes de correction](protocole.md#contrôles-hors-ligne) utilisent toutes
une première soumission avec une clé `summary` inconnue.

| Contrat | Suite imposée après le rejet | Résultat observé |
|---|---|---|
| Libre | Réponse textuelle | Succès au tour 2, réponse conservée |
| Libre | Soumission d’un objet de résultats vide | Succès au tour 2, texte vide |
| Libre | Deux nouvelles soumissions avec d’autres clés inconnues | Échec au tour 3 |
| Rapport obligatoire | Texte puis soumission du rapport | Succès au tour 3, seul le rapport est retenu par le banc |

Un message de reprise qui rappelle les champs autorisés et la voie textuelle
quand elle est permise éviterait de pousser le modèle à inventer d’autres noms.
Conserver la soumission obligatoire quand le contrat l’exige.

## Outils, droits et effets

Les [définitions natives](../../crates/argentic-harness/src/tools/mod.rs#L135) et
les [formats de page](../../crates/argentic-harness/src/tools/output.rs#L18) expliquent
plusieurs décisions qui peuvent sembler être des erreurs du modèle.

| Outil | Ce que montre l’audit | Décision proposée |
|---|---|---|
| `read` | Numéros de ligne par défaut, `offset` à partir de 1, `limit`, curseur et avertissement de coupure. La page atteint 2 000 lignes ou 50 Kio. Les données denses peuvent dépasser le budget en jetons bien avant ce seuil. | Conserver les curseurs. Adapter la première page à l’espace restant et rendre visible la taille du fichier. |
| `list` | Un niveau. Un appel de `read` sur un répertoire redirige explicitement vers `list`. | Afficher la portée des consignes lors d’une exploration. Conserver une énumération bornée et les règles de lecture. |
| `glob` | Recherche de noms. Les fichiers cachés, générés ou ignorés peuvent nécessiter `include_ignored`. | Signaler les exclusions pertinentes. Distinguer une liste filtrée et un fichier effectivement absent. |
| `grep` | `path` désigne un dossier. Pour chercher dans un fichier, il faut son parent et `include`. Par défaut, 64 lignes et une cible de 4 Kio. L’erreur explique comment corriger l’appel. | [jcode filtre aussi sur le fichier exact][jcode]. Accepter un fichier explicitement autorisé serait une amélioration locale, sous les mêmes contrôles de chemin, de curseur et de permissions. |
| `edit` | Un bloc unique avec `old_text` et `new_text`, un repli limité aux lignes entières pour les espaces de bord, et `replace_all` explicite. L’édition tente de préserver les modifications hors bloc. | Garder le diagnostic d’ambiguïté. [oh-my-pi vérifie les références de lignes lues][omp] au prix d’un format supplémentaire à apprendre. Un changement généralisé de syntaxe demanderait des échecs récurrents. |
| `apply_patch` | [L’analyse du patch](../../crates/argentic-harness/src/tools/patch.rs#L52) distingue les délimiteurs manquants. L’exemple, les déplacements et les changements séparés sont déjà exposés. | Conserver la grammaire commune et les erreurs précises. Mesurer séparément la capacité d’émettre un patch et le choix spontané entre un patch, une édition ou le shell. |
| `write` | [La protection de version](../../crates/argentic-harness/src/tools/mutation/read_versions.rs#L136) bloque le remplacement après modification concurrente constatée. Une lecture partielle établit une version. Un chemin jamais lu peut être remplacé. | [ZCode exige une lecture complète][z-write]. Prévoir le remplacement explicite pour les flux de génération autorisés, tout en protégeant les fichiers préexistants d’un écrasement fortuit. |
| `shell` | [Un instantané filtré](../../crates/argentic-harness/src/tools/shell/mod.rs#L805) est préparé pour chaque appel. [La description de l’outil](../../crates/argentic-harness/src/tools/mod.rs#L242) prévient déjà que `.venv` est absent. Le fichier peut rester lisible par `read`. Le modèle reçoit le code de sortie et les avis de publication en texte. | Présenter séparément le code du processus, les changements publiés, les exclusions et la provenance Git. [pi renvoie aussi le code et un indicateur d’erreur][pi-exit]. Conserver les contrôles d’isolation. |
| `agsdl_submit_result` | [L’adaptateur](../../crates/argentic-runtime/src/agsdl_host_argentic030/port.rs#L611) propose la soumission au contrôleur. `completionCheck` peut déclencher une correction. Le banc retient `results.report` avant `text`. | Pour un diagnostic, exiger un compte rendu utile. Pour un travail vérifiable, tester le résultat publié. Préserver la distinction entre la réponse visible et le livrable contractuel. |
| [`plan`](../../crates/argentic-harness/src/loop/plan.rs#L50) | Optionnel. De 1 à 32 étapes, 512 octets par étape, au plus une en cours. Les modes contraignants bloquent certaines actions avant le plan. | Éviter d’en faire une formalité sur les petites missions. Rendre les limites lisibles lorsque le mode est actif. |
| [`delegate`](../../crates/argentic-harness/src/loop/delegate.rs#L24) | L’enfant travaille en lecture seule avec une tâche autonome, au plus huit tours et un budget partagé. | Limiter les demandes aux constats vérifiables. La présence d’un outil ne prouve pas son utilisation. |
| [`skill`, `mcp_search` et outils MCP](../../crates/argentic-runtime/src/agsdl_host_argentic030/tools.rs#L86) | L’activation d’une compétence utilise la clé de son catalogue. La recherche MCP différée expose jusqu’à quatre outils. Le nom transmis peut être un alias. | Garder les schémas différés et l’autorisation au moment de l’appel. Clarifier la différence entre le nom affiché et la clé. La campagne libre ne connecte aucun serveur métier. |

## Ce qu’on peut reprendre des dix dépôts

Les liens pointent sur les révisions des copies locales examinées. Les clients effectivement
lancés peuvent provenir d’autres versions. Les sept derniers dépôts de la liste ci-dessous
sont des comparaisons de code. Ils n’ont aucun score de modèle dans cette campagne.

1. **OpenCode.** [Remonter les dossiers après chaque lecture réussie][oc-read] donne au
   modèle les consignes utiles à la prochaine action. Les lectures externes sont écartées.
   Une commande shell directe peut contourner ce point de découverte.
2. **Codex.** [La règle de portée](https://github.com/openai/codex/blob/8727186a0a0e097f5e4496ba830f5d59c235b88c/codex-rs/models-manager/prompt.md#L17)
   indique clairement les priorités entre racine, répertoire courant et descendants.
   Un rappel textuel laisse au modèle la recherche sous le répertoire courant.
3. **pi.** Un petit catalogue, une [lecture bornée](https://github.com/earendil-works/pi/blob/e23f1932cad1d985051348ab7c02fddeaaec5f9f/packages/coding-agent/src/core/tools/read.ts#L119)
   et un [statut shell explicite][pi-exit] réduisent le travail d’interprétation.
   Dans ce profil, les recherches passent par Bash.
4. **ZCode.** Le [refus d’écraser après une lecture partielle][z-write] traite une
   lacune précise. Son [contexte Git initial](https://github.com/zai-org/ZCode/blob/a4b4445141eb7d3b3e99eada9292775383bfc44e/apps/zcode-cli/packages/core/src/context/sections/env-info.ts#L34)
   indique que l’état est daté. Un statut initial seul ne donne pas les valeurs des diffs.
5. **DeepSeek Harness.** [Le suivi des chemins touchés][ds-scope] inclut les
   ajouts, changements et retraits de consignes. [La recherche](https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/fs/tool-fs-search/src/search-core.ts#L56)
   borne aussi les métadonnées et distingue les motifs d’échec.
6. **oh-my-pi.** Les [ancres de révision][omp] et les catégories d’erreur permettent de
   distinguer une ligne jamais vue d’une ligne périmée. L’intérêt est la qualité du
   diagnostic. Il reste à mesurer le coût d’apprentissage de ces ancres.
7. **Hermes Agent.** [Les cycles de plusieurs appels et les résultats répétés][hermes]
   sont suivis séparément des appels de surveillance attendus. La réduction d’un
   résultat identique peut éviter de payer plusieurs fois la même observation.
8. **Deep Agents.** [Le prompt de code](https://github.com/langchain-ai/deepagents/blob/87f6080d9f3375e0b41aa07a71ce0a8f1027dd9a/libs/code/deepagents_code/system_prompt.md#L41)
   demande de relire la mission et de relancer la vérification finale. Une consigne de
   relire `git diff` suppose que le diff représente le travail pertinent.
9. **jcode.** [La recherche ciblée][jcode] accepte un fichier et limite les régions
   rendues en préservant l’indication du total. Cette distinction permet de relancer
   une recherche plus précise.
10. **OpenMuse / OpenFuse.** [Le moteur de conversation][fuse] demande une confirmation
    de l’état et du reçu avant l’annonce d’un succès. [Le dépôt](https://github.com/CopilotKit/openmuse/blob/34007f164c87831ccdf32c2fcdeb6564c9fb3d8d/README.md#L22)
    se présente comme application et indique avoir rejoint OpenBot. Son protocole
    d’actions est pertinent pour la clôture du travail.

[oc-read]: https://github.com/anomalyco/opencode/blob/dc390b6a040ed9ea241599f25f51ddfd8a61734e/packages/core/src/tool/plugin/read.ts#L158
[oc-compact]: https://github.com/anomalyco/opencode/blob/dc390b6a040ed9ea241599f25f51ddfd8a61734e/packages/core/src/session/compaction.ts#L129
[ds-scope]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/context/agent-instructions/src/index.ts#L311
[z-write]: https://github.com/zai-org/ZCode/blob/a4b4445141eb7d3b3e99eada9292775383bfc44e/apps/zcode-cli/packages/core/src/tool/handlers/write.ts#L303
[omp]: https://github.com/can1357/oh-my-pi/blob/d9a63f498ba4274a9990b94f82d89cbc713aa62c/docs/tools/edit.md#L55
[pi-exit]: https://github.com/earendil-works/pi/blob/e23f1932cad1d985051348ab7c02fddeaaec5f9f/packages/coding-agent/src/core/tools/bash.ts#L444
[hermes]: https://github.com/NousResearch/hermes-agent/blob/04be1bc06ba9fb3a7326679b0036bb65daaeda85/agent/tool_guardrails.py#L26
[jcode]: https://github.com/1jehuang/jcode/blob/82945fe53c820756cbf29935ff935b50df6afce8/crates/jcode-app-core/src/tool/agentgrep.rs#L439
[fuse]: https://github.com/CopilotKit/openmuse/blob/34007f164c87831ccdf32c2fcdeb6564c9fb3d8d/apps/server/src/engine/conversation.ts#L399
