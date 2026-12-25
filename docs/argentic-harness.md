# argentic-harness

`argentic-harness` pilote les échanges entre le modèle, les outils et le
contrôleur de travail AgSDL. Ce guide rassemble les décisions de conception
et l’historique des lots. La [référence du harnais](../crates/argentic-harness/REFERENCE.md)
décrit le comportement actuel et les limites des permissions.
La [comparaison avec dix autres harnais](argentic-harness-comparaison.md)
examine les appels et les consignes que le modèle peut réutiliser.

L’hôte autonome peut exécuter Codex, Claude Code, OpenCode et le harnais
Argentic dans un même workflow. L’opérateur active chaque harnais pour
`preflight` et `start` avec son option de lancement. Le module pi reste
descriptif. [Configuration d’Argentic](../crates/argentic-harness/README.md#try-it) ·
[Versions et profils de l’hôte](../crates/argentic-runtime/HOST.md#support-matrix)

Les [profils de Claude Code et d’OpenCode](../crates/argentic-runtime/HOST.md#claude-code-and-opencode)
utilisent un répertoire privé par instance et reçoivent les outils autorisés
par Argentic via un serveur MCP local. Leur catalogue d’outils reste fixe
pendant le travail. Les réglages de recherche différée ci-dessous concernent
le harnais Argentic.

Par défaut, le harnais expose les outils MCP via `mcp_search` si leurs
définitions occupent plus du quart de la fenêtre de contexte estimée. Si la
fenêtre est inconnue, il prend 32 768 jetons comme référence. Le réglage
`deferMcpTools` force la recherche avec `true` et l’exposition directe avec
`false`. La recherche rend jusqu’à quatre outils disponibles dans la requête
suivante. Le harnais vérifie leurs schémas et leurs permissions avant
l’appel. Si un outil devient indisponible, il faut le rechercher à nouveau.

Sur un poste Linux ou macOS, `settings.shellRequireCgroup` vaut `false` par
défaut. Le shell et les serveurs MCP locaux peuvent ainsi démarrer sans
cgroup. Dans ce cas, le runtime signale le mode dégradé par un événement
`argentic.workResources`. Les plafonds de mémoire, de CPU et de processus
par exécution nécessitent un cgroup Linux.

Sur un serveur Linux partagé, configurez un cgroup v2 délégué et un volume
de staging dédié par exécution simultanée, puis activez
`settings.shellRequireCgroup`. Si l’un des deux manque, le harnais refuse
le lancement avec `WORK_RESOURCE_UNAVAILABLE`.
[Configuration des cgroups et des volumes](../crates/argentic-harness/REFERENCE.md#per-work-resource-isolation-on-linux)

`stopCleanupMs` fixe le délai de nettoyage après un arrêt. Sa valeur par
défaut est de 5 000 ms. Si le nettoyage dépasse ce délai, l’hôte place
l’exécution en quarantaine et signale `ARGENTIC_STOP_CLEANUP_UNCERTAIN`.

## Origine

Macro avait un harnais propre, l’« agent résident », décrit par
`harnesses/macro/module.json` dans AgSDL. AgSDL l’a retiré au commit `bfc859a`
du 4 novembre 2026. Macro a supprimé son code au commit `5a110a6e`
(« retire legacy 0.2 execution and schema ») du 12 novembre 2026. Ce harnais
n’a jamais été porté sur le moteur 0.3 (`AgentExecutor030`). Le code se relit
avec `git -C Macro show 5a110a6e^:src/services/agsdlExecution/residentAgent.ts`.

Ses défauts expliquent pourquoi on le refait plutôt que de le restaurer :

- La boucle tournait en TypeScript dans une webview cachée. Elle ne pouvait
  donc pas tourner sans interface.
- Les règles `ask` et `deny` du document n’étaient pas appliquées : le code
  forçait `nativeDecision = 'allow'`, et un niveau de risque propre à Macro
  remplaçait les règles authored.
- Il n’y avait ni steer, ni MCP, ni skills, ni contenu par URI, ni compaction.
  Chaque agent n’avait qu’une instance par exécution.
- La relance sans effort de raisonnement, annoncée par le module, était
  désactivée dans le chemin résident.

## Décisions

| Sujet | Décision |
| --- | --- |
| Processus | Le moteur appelle la crate Rust dans son propre processus. Le binaire de l’hôte autonome reçoit des commandes JSON sur stdio. Le shell s’exécute dans un sous-processus confiné. |
| Fournisseurs v1 | Chat Completions (ollama, lmstudio, macro-ai, OpenRouter…), Anthropic Messages, OpenAI Responses. |
| Bac à sable | Bubblewrap et seccomp sur Linux x86-64 et ARM64, avec Landlock si disponible. Seatbelt sur macOS ARM64. |

## Profil AgSDL du module

| Domaine | Cible du module `argentic` |
| --- | --- |
| `read`, `write` | `harness` pour `allow`, `sandbox` pour `ask` et `deny`. Le module déclare aussi `read.outside` en mode `sandbox`. |
| `network` | `sandbox` pour `allow`, `ask` et `deny`. Le proxy réseau peut demander une approbation lorsque le shell vise un hôte soumis à `ask`. |
| `shell` | `harness`, règles sur le texte soumis. Voir la question de spécification ci-dessous. |
| `mcp`, `delegate` | `harness`. |
| `model.effort` | `approximate`. Si le fournisseur refuse le réglage d’effort, la tentative de travail se poursuit sans ce paramètre. |
| Autres propriétés déclarées | `native`, y compris `resources` (canal d’information distinct des instructions), `planFirst.ask` (verrou appliqué comme une permission), `reviewer.model` et `delivery.steer` (preuve de réception liée au work). |

Les modules déclarent l’effet `shell.deny` comme `harness`. La spécification
AgSDL 0.4.0 indique qu’un refus ainsi déclaré vaut pour chaque règle de
l’action, sous réserve de l’exception `match: prefix`. Le sens de cette
exigence reste à préciser pour le shell. La règle porte-t-elle sur l’action
soumise au harnais ou aussi sur les commandes que ses descendants
sélectionnent à l’exécution ?
[AgSDL, application des permissions](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/harnesses.md#permission-enforcement)

Les exigences hors module s’appliquent aussi (`spec/agents.md`, `spec/flow.md`) :

- outil `agsdl_submit_result` avec correction dans la même instance ;
- `completionCheck` dans le shell confiné du travail. La commande et ses
  sous-commandes doivent être autorisées par les politiques de l’agent et de
  l’hôte. Après un échec, la même instance reçoit le code de sortie et les
  sorties standard et d’erreur dans la limite de 65 536 octets au total ;
- `answerTimeoutMs` et horloge machine suspendue pendant les demandes à une
  personne ;
- instances `new`, partagées et nommées ;
- arrêt avec preuve de terminaison physique ;
- `harnessSettings` validés contre le schéma du module.

Les outils de fichiers appliquent la politique à chaque chemin. Une demande
`reviewer.person` passe par le port d’approbation du moteur. Le shell reçoit
une copie filtrée de la racine principale et des racines supplémentaires
admises. La publication exige une autorisation générale de lecture et
d’écriture pour la racine. Le proxy applique les règles réseau en mode
`blanket` ou `intercept`. [Référence du bac à sable](../crates/argentic-harness/REFERENCE.md#shell-sandbox)

## Architecture

```text
crates/argentic-harness/src/
  loop/          Tours fournisseur, pilotage, compaction, plan et délégation.
                 Les lectures autorisées peuvent s’exécuter en parallèle.
                 Les lectures soumises à approbation et les mutations restent ordonnées.
  providers/     Chat Completions, Anthropic Messages et OpenAI Responses.
  tools/         read, list, glob, grep, write, edit, apply_patch, agsdl_submit_result.
  tools/shell/   Bash, vue Git filtrée, publication, bac à sable et proxy réseau.
  policy/        Règles de chemin, de shell et de réseau. La règle applicable
                 la plus restrictive prime, puis le preset fixe le défaut.
crates/argentic-runtime/src/
  agsdl_host_argentic030/   Adaptation AgSDL, contexte, skills, approbations et outils MCP.
  engine/agent_mcp.rs      Sessions MCP stdio et Streamable HTTP, inventaire et appels.
  standalone/              Hôte autonome et protocole JSON sur stdio.
crates/argentic-core/assets/harnesses/argentic/module.json
                            Module Argentic 1.4.0 pour AgSDL 0.4.0.
```

La boucle fournit `plan` et `delegate`. Dès qu’une sortie du shell raccourcie
dispose d’un `output_id`, elle propose `shell_output` pour retrouver un extrait
sans réexécuter la commande. L’adaptateur fournit `skill` et, en
mode différé, `mcp_search`. La prise en charge d’`ast_grep`, de `web_fetch`
et d’un protocole stdio autonome propre au harnais reste sur la feuille de route.

Les `harnessSettings` règlent les plafonds de tours et de jetons, la
compaction et les ressources du harnais. La configuration garde la provenance
de chaque valeur. Une couche de projet ne peut qu’abaisser les plafonds.

Sur l’hôte Argentic, l’appelant peut exiger une réponse non vide pour un
agent précis. Définir `harnessSettings.requiredResponse` sur cet agent.

| Valeur | Condition de fin |
|---|---|
| Absente | Comportement habituel. Une mission peut se terminer sans texte et un résultat texte obligatoire peut contenir une chaîne vide. |
| `"text"` | Le tour qui termine le travail doit contenir du texte visible. Si une soumission est nécessaire, le texte doit l’accompagner dans le même tour. Les messages d’avancement précédents restent dans l’historique. |
| `"results.report"` | Le champ `report` doit être déclaré avec `required: true` et un `mediaType` de type `text/*`. Le texte visible ne remplace jamais ce champ. Remplacer `report` par le nom du résultat attendu. |

Un blanc, y compris une tabulation ou un saut de ligne, ne constitue pas
une réponse. La chaîne `"0"` est valable. Le contrôleur vérifie le canal
avant de lancer un éventuel `completionCheck`. Les omissions et les
réponses blanches consomment le même budget `maxCorrections` que les
autres erreurs de soumission. Une fois ce budget épuisé, le travail
échoue avec `OUTPUT_INVALID`. Le réglage laisse les autres résultats
inchangés et ne vérifie ni le sens ni le format de la réponse.
Le banc peut l’activer mission par mission avec `Case.require_response`.
La [mesure du canal attendu](argentic-harness-evaluation.md) reste indépendante.

La configuration hôte `--argentic-config` accepte `systemPrompt` pour
remplacer la méthode de travail par défaut et `appendSystemPrompt` pour la
compléter. Le harnais ajoute le contexte d’exécution, les instructions de
l’agent et le contrat de soumission AgSDL. À la racine de l’espace de travail
(racine 0), il charge jusqu’à 8 Kio de `AGENTS.md` si la politique et le
filtrage des secrets le permettent. Si le fichier est absent, vide ou
exclu, il essaie `CLAUDE.md`. L’événement
`argentic.projectInstructionsLoaded` indique le fichier chargé. Les consignes
arrivent dans un message utilisateur distinct qui nomme le fichier source.
Elles guident les conventions et les commandes locales. La mission, le
contrat AgSDL, les permissions et les règles de soumission priment.

Pour une mission modifiable, les outils de lecture déclenchent la recherche
de consignes entre la racine sélectionnée et le dossier consulté. Le harnais
applique la même priorité à chaque niveau et indique au modèle que la règle
la plus proche prime dans son dossier. Il vérifie à nouveau les fichiers
avant de les inclure dans la requête suivante. Les consignes locales restent
distinctes du prompt système et de l’historique à compacter. Elles occupent
au plus 24 Kio par requête et un quart de la fenêtre annoncée, selon
l’estimation de trois octets par jeton. Jusqu’à 64 dossiers se partagent
cette limite. Les extraits tronqués sont signalés.

Avant de publier une écriture, le harnais vérifie les dossiers de toutes
les cibles, y compris les deux côtés d’un déplacement. Une règle nouvelle,
modifiée ou retirée diffère la publication de cet appel jusqu’à une nouvelle
requête au modèle. Une lecture et une écriture groupées ne valent donc pas
prise de connaissance. Le modèle peut ajuster son action et la redemander.
Pour le shell, la commande a déjà tourné dans la copie privée lorsque les
chemins modifiés sont connus. Le harnais peut écarter la publication de
l’ensemble de ces fichiers. Il ne rejoue jamais la commande et ne peut pas
annuler d’éventuels effets externes déjà autorisés.

`maxTurns` vaut 96 par défaut pour laisser de la place aux cycles de
lecture, modification et vérification. La limite de sortie par réponse,
`maxOutputTokens`, vaut 16 384 jetons. Le plafond du modèle, la fenêtre de
contexte configurée et le budget du travail peuvent la réduire. Si une
réponse HTTP 400 signale une limite de sortie trop élevée, Argentic réessaie
une fois avec le plafond indiqué ou la plus petite valeur entre 4 096 et la
moitié de la limite refusée. Avec 32 000 jetons en entrée et 16 384 en sortie
par tour, 96 tours peuvent consommer environ 4,6 millions de jetons, hors
résumés et relances. Réglez `maxTotalTokens` pour limiter le budget du travail.

Une réponse tronquée déclenche
jusqu’à deux tours de reprise sans exécuter ses appels d’outil. Une coupure
de flux signalée comme réessayable déclenche jusqu’à deux rejouements du
même tour avant tout appel d’outil, dans le délai du tour. Les relances
comptent dans le budget de requêtes. Sans consommation déclarée, une
interruption imputable au travail compte l’entrée estimée et 1 024 jetons
de sortie, plus un jeton par tranche de trois octets reçus, dans la limite
de sortie demandée. Une réponse tronquée sans consommation déclarée compte
l’entrée estimée et le plafond de sortie. Un message de pilotage en attente
reste admissible à la relance. Une fois accepté, il reste dans l’historique.

Deux échanges identiques, ou trois tours avec les mêmes appels ou erreurs,
peuvent déclencher un rappel. Cinq échanges identiques consécutifs mettent
fin au travail. Une soumission bloquée par le plan compte dans cette limite.
Les corrections demandées par le contrôleur ont leur propre budget.

Argentic reconnaît aussi les cycles de deux à quatre lots distincts de
lectures natives. Si l’agent relit A puis B sans changement, il reçoit un
rappel après six tours et le travail s’arrête après dix tours. Une
modification, un résultat différent ou un message de pilotage admis
interrompt ce cycle.

La compaction préventive utilise la fenêtre de contexte configurée.
`contextWindowTokens` la définit pour un fournisseur et
`modelContextWindowTokens` pour un modèle ou une variante déclarée. Pour
Ollama, reprenez la valeur effective de `num_ctx`. Si la fenêtre est inconnue,
Argentic attend que le fournisseur signale un dépassement du contexte.
L’estimation utilise un jeton pour trois octets UTF-8 et inclut les
définitions d’outils, le plan et les messages de pilotage admis. Le harnais
conserve la taille estimée des définitions jusqu’à une révision du catalogue.
Le réglage
`harnessSettings.compaction` accepte `enabled`, `threshold` et
`keepRecentTurns`. Le seuil par défaut est de 80 %, avec une réserve pour la
réponse. Argentic garde les quatre derniers tours par défaut. En cas de
dépassement du contexte, il essaie une compaction plus poussée et ne rejoue
la requête que si l’historique est plus court.
Sans fenêtre connue, le fournisseur peut rejeter une première requête avant
qu’Argentic puisse réduire la réponse ou compacter l’historique. Cette
tentative compte dans `maxProviderRequests`.
L’historique retenu a un plafond de 32 Mio, même si la compaction est désactivée.
L’événement `argentic.contextCompaction` indique la réduction obtenue.

Si le contrôleur rejette une soumission facultative, le retour de l’outil
indique que le modèle peut répondre en texte libre ou corriger les arguments.
Il recommande le texte en l’absence de données structurées. Pour un objet
`results` fermé, il précise les clés admises, champs facultatifs compris,
si la liste JSON tient dans 256 octets. Un choix de route ou un contrôle de
fin peut imposer une soumission même sans clé de résultat. Le contrat AgSDL
détermine si la soumission est obligatoire.

Lorsqu’un tour se termine sans la soumission requise, Argentic demande au modèle
d’appeler `agsdl_submit_result` et impose cet outil sur la requête de correction.
`harnessSettings.forceSubmissionOnCorrection` vaut `true` par défaut.
Si le fournisseur refuse le choix nommé, Argentic relance avec `required`
(`any` pour Anthropic Messages) et le seul outil de soumission. S’il refuse
aussi cette forme, Argentic désactive le choix forcé pour le reste de la
tentative et rétablit tous les outils. Les corrections suivantes de la même
tentative reprennent au niveau de repli atteint.

Une requête qui transmet un message de pilotage laisse le modèle choisir
parmi tous les outils. Seule une nouvelle erreur `SUBMISSION_REQUIRED` peut
réactiver le choix forcé. Anthropic Messages utilise la sélection automatique
des outils en mode de réflexion étendue manuelle.

Les instances partagées et nommées conservent leur conversation en mémoire
pendant le run, y compris après l’arrêt d’un travail. Un redémarrage du Host
marque les runs actifs comme interrompus. Le journal permet de rejouer les
transitions du moteur. Les transcriptions des outils restent en mémoire.

## Reprises depuis Macro

| Élément | Source dans Macro | Traitement |
| --- | --- | --- |
| Moteur de patch | `src-tauri/src/core/workspace_execution/mod.rs:371-690` | Porter, remplacer `CommandError`. |
| Pagination et plafonds de sortie | `src-tauri/src/core/workspace_execution/tool_output.rs` | Porter tel quel. |
| Recherche AST | `src-tauri/src/core/workspace_execution/ast_search.rs` | Porter, brancher l’accès fichier confiné d’Argentic. |
| Accès fichier confiné | `src-tauri/src/fs/confined.rs` | Rapprocher de `content_io/admitted.rs`. |
| Flux SSE Chat Completions | `src-tauri/src/ai/openai_compatible.rs` | Extraire l’analyseur, retirer Tauri, la base et les secrets Macro. |
| Catalogue de raisonnement | `src-tauri/src/ai/reasoning_catalog.rs`, `provider_capabilities.rs` | Porter avec le JSON. |
| Relance sans effort | `src/services/ai/chatCompletionsAdapter.ts:175-201` | Réécrire en Rust. |
| Outil de soumission typé, approbations consommées une fois | `toolDefinitions.ts`, `db/agsdl_execution/approvals.rs` | Reprendre le modèle, pas le code. |
| Politique d’outils, montages virtuels, mémoire en liste brute | Divers | Abandonner. |

## Inspirations externes

Les dépôts de `~/github/harness` servent de références de conception.
Argentic utilise le programme `bwrap` fourni par le système. Le fichier
[NOTICE](../crates/argentic-harness/NOTICE) précise l’origine des idées
retenues pour le proxy réseau.

| Idée | Source |
| --- | --- |
| Orchestrateur unique décision → sandbox → nouvel essai après approbation | `codex/codex-rs/core/src/tools/orchestrator.rs` |
| Règles de préfixe avec exemples validés au chargement | `codex/codex-rs/execpolicy` |
| bwrap + seccomp, proxy réseau par hôte, durcissement | `codex/codex-rs/linux-sandbox`, `network-proxy`, `process-hardening` |
| Algèbre de politique override/restrict/fallback, effets atteignables pour masquer les outils | `opencode/packages/core/src/permission/policy.ts` |
| Compaction précalculée et réductions successives | `opencode/packages/core/src/session/compaction.ts` |
| Noyau de boucle à hooks et files steer/follow-up | `pi/packages/agent/src/agent-loop.ts` |
| Steer aux points sûrs, bail d’exécution par tour | `jcode/docs/SOFT_INTERRUPT.md`, `SESSION_RUNTIME_OWNERSHIP.md` |
| Pools partagés, `Arc` avec copie à l’écriture, hibernation | `jcode/docs/MEMORY_BUDGET.md`, `SESSION_HIBERNATION.md` |
| Isolation copie-sur-écriture des sous-agents | `oh-my-pi/crates/iso` |
| Relecteur modèle APPROVE/DENY/ESCALATE, planchers avant contournement | `hermes-agent/tools/approval_smart.py`, `approval_floors.py` |

À éviter : redirections réseau vérifiées seulement contre deny (opencode
`webfetch`), politique d’un sous-agent non intersectée avec celle du parent
(opencode, deepagents), joker `*` qui traverse `/`, lecture seule tenue par le
seul prompt, détection de commandes dangereuses par regex, absence de sandbox
OS (jcode, pi).

### Modifications de code sous contrainte de contexte

Le tableau relie les problèmes rencontrés dans Argentic aux idées étudiées
dans les dépôts de `harness/`. Les implémentations sont propres au projet.
Les [exercices hors ligne](argentic-harness-evaluation.md#exercices-de-modification-du-code)
permettent de rejouer les principaux cas sans installer ces dépôts.

| Problème | Choix dans Argentic | Source d’inspiration |
| --- | --- | --- |
| Le même bloc apparaît dans deux fonctions | `apply_patch` cherche un emplacement unique pour les ancres et les blocs, dans l’ordre du fichier d’origine. | `codex@8727186a0a` (`apply-patch/src/file_update.rs`), `oh-my-pi@d9a63f498b` (`sloppy/update_patch.rs`) |
| Un collaborateur modifie un fichier après sa lecture | `write` refuse de remplacer la version modifiée. Le modèle doit recevoir la relecture avant de réessayer. | `ZCode@a4b4445141` (`tool/read-file-state.ts`), `deepseek-harness@4b399c39a6` (`fs-observation-policy`) |
| Un échec d’écriture et une soumission arrivent ensemble | Le harnais présente l’erreur au modèle et ignore la soumission et sa suite. Le modèle peut corriger ou expliquer le blocage au tour suivant. | `pi@e23f1932ca` (`agent-loop.ts`), `deepagents@87f6080d9f` (`deepagents_code/system_prompt.md`) |
| Les sorties du shell dépassent la fenêtre | Chaque flux garde son début et sa fin. Les deux restent identifiables après une nouvelle réduction du contexte. | `hermes-agent@04be1bc06b` (`tool_output_truncate.py`), `pi@e23f1932ca` (`tools/bash.ts`) |
| Un lot de lectures est trop volumineux | Les aperçus JSON diminuent par paliers en gardant les curseurs quand ils tiennent. Les suppressions portent sur des échanges complets. | `opencode@dc390b6a04` (`session/compaction.ts`), `codex@8727186a0a` (`utils/output-truncation`) |
| Le modèle alterne les mêmes lectures | Le harnais compare les arguments et les résultats des lots successifs. Les appels à effet restent hors de ce contrôle des cycles. | `hermes-agent@04be1bc06b` (`agent/tool_guardrails.py`) |
| Un enfant consomme les dernières requêtes | Quand le résultat est obligatoire, le parent garde un tour et une tentative pour répondre. Le budget de jetons reste partagé. | `codex@8727186a0a` (`rollout_budget/work_gate.rs`), `opencode@dc390b6a04` (`session/runner/llm.ts`) |
| Le banc conserve les échanges du modèle | L’option `--metrics-only` limite le relevé aux mesures et aux informations de provenance. | `codex@8727186a0a` (`otel/src/events/session_telemetry.rs`) |

Le [contrôle de version](../crates/argentic-harness/REFERENCE.md#direct-tools)
porte sur les métadonnées des fichiers lus pendant ce travail. Une lecture
partielle suffit pour enregistrer une version. Un changement invisible dans
ces métadonnées peut passer inaperçu. Une erreur de publication peut laisser
des changements partiels. L’agent doit alors vérifier les fichiers avant de
reprendre.

## Dépendances à Codex relevées avant le lot 0

1. Un seul exécutant : `agsdl_host_runtime030.rs:557`, construit par `api.rs:340-357`. Router par `agent.harness`.
2. `standalone.rs:388-441` : refus des autres harnais, opt-in, observation et registre limités à Codex.
3. `agsdl_host_qualification030.rs:76-99` : « Only the Codex harness » et refus associés.
4. `agsdl_host_work_admission030.rs` : `from_codex` seul constructeur de production, `validate_codex_registry030`, `codex_permissions030`, `codex_read_only030`, `validate_codex_document_at030`, branches `== "codex"`.
5. `capture.rs:64-170` : capacités et preuve `native-codex` en dur.
6. `argentic-core/src/compile/plan.rs:336-345` : `productRuntimeAvailable` exige Codex.
7. `agsdl_host_completion030.rs:33` : réutilise `codex_read_only030`.
8. Diagnostics de runtime et d’approbation qui dépendent de `agsdl_host_codex::diagnostics`.
9. Approbations, contenus et skills rangés sous `agsdl_host_codex030`, à remonter en modules communs.
10. Surface publique de `api.rs:223-284` et `host.rs:69-98` limitée à Codex.
11. `agsdl_host_harness030::observe` limité à opencode et pi.
12. Sémantique steer 0.4.0 testée dans l’adaptateur Codex, à remonter dans `SteerDelivery030`.

`permissions/enforcement.rs` contient déjà un squelette de qualification par
action et effet, inutilisé. Il servira à prouver le profil du module.

## Lots historiques

| N° | Contenu | Résultat attendu |
| --- | --- | --- |
| 0 | Fusionner `feature/macro-host-integration`, router les exécutants par harnais, lever les points ci-dessus, créer le module `argentic` 1.0.0. | Codex inchangé, tests verts, un second exécutant enregistrable. |
| 1 | Crate, boucle, fournisseurs (Chat Completions d’abord), outils de lecture, `agsdl_submit_result`, `instance.new`, preset `read-only`. | Scénarios de conformité rejoués avec un fournisseur scripté. |
| 2 | Moteur de politique, outils d’écriture, shell sous sandbox Linux, `reviewer.person`. | Matrice action × effet prouvée par `enforcement.rs` sur Linux. |
| 3 | Steer et livraison, instances partagées et nommées, compaction, effort, Anthropic Messages et Responses. | Scénarios steer et arrêt de la 0.4.0 verts. |
| 4 | MCP, skills, `resources`, `directories`, proxy réseau, Seatbelt macOS. | Profil complet sur Linux et macOS. |
| 5 | `plan`, `planFirst` auto et ask, `reviewer.model`, délégation. | Propriétés du lot `native`, délégation appliquée par le harnais. |
| 6 | Performance, relais natif, préparation du shell, pools partagés et hibernation. | Implémenté. La CI Linux relève la latence et la taille de l’historique au repos. |


### Lot 4a

Les ressources de l’agent et celles des messages sont transmises dans un message
de référence distinct de la mission. Le message indique leur origine et leur
absence d’autorité. Le résolveur commun ouvre les URI locales sous les permissions
de lecture du destinataire. L’adaptateur accepte le texte et le JSON.

L’outil `skill` renvoie le catalogue JSON complet des skills sélectionnés
jusqu’à 50 Kio (51 200 octets UTF-8). Au-delà, il renvoie `INPUT_LIMIT` sans
créer de copie temporaire. L’agent peut activer un skill avec sa clé, indiquée
dans la description de l’outil, puis lire ses fichiers texte ou JSON sous les
mêmes permissions de lecture. Un fichier compagnon est renvoyé
en entier si le texte obtenu tient dans 50 Kio (51 200 octets UTF-8) et 2 000
lignes. Si le texte dépasse l’une de ces limites ou si le fichier dépasse le
plafond de 10 Mio du lecteur natif, `skill` renvoie `INPUT_LIMIT` sans créer
de copie temporaire. L’outil `read` pagine les fichiers auxquels ses propres
permissions donnent accès. La compaction conserve l’échange d’activation.

Argentic et Codex partagent la découverte et l’exécution des outils MCP. Argentic
associe chaque nom exposé au modèle au couple `serveur/outil` du document.
Une règle `ask` suspend l’appel jusqu’à la décision du relecteur. L’accord
porte sur cet appel et ses arguments. Pour un outil découvert à la demande,
Argentic vérifie à nouveau sa définition après l’accord. Si elle a changé,
l’agent doit rechercher l’outil et soumettre un nouvel appel.

Le transport stdio local utilise Seatbelt sur macOS ARM64. Streamable HTTP utilise l’autorisation du Host et son délai
d’appel. Lors d’un Stop, un appel distant déjà transmis et dont la fin ne peut
être attestée produit `MCP_TERMINATION_UNCERTAIN`. La mise en pause opérateur
est indisponible pour les runs qui sélectionnent des serveurs MCP.

Sur Linux ARM64 et x86-64, les agents Argentic lancent les serveurs stdio
locaux avec Bubblewrap, seccomp, Landlock et le relais réseau du shell.
La qualification exige les pidfds et vérifie le bac à sable isolé et le relais
avec Landlock obligatoire. Si l’un des tests échoue, elle renvoie
`MCP_SANDBOX_UNAVAILABLE`. Le serveur accède en lecture seule aux copies
filtrées sous `/workspace` et `/directories/<indice>`, ainsi qu’à ses fichiers
de projet vérifiés sous `/mcp`. Les écritures restent dans les montages
privés `/tmp` et `/dev/shm`, chacun borné par `shellTmpMiB`. Le Host attend
la fin de l’espace de noms PID avant de terminer le travail de l’agent.

Le relais applique le réglage `shellNetwork` et ouvre l’accès au réseau
pendant un appel d’outil. Chaque appel dispose de 128 connexions, de 64 Mio
de trafic cumulé dans les deux sens et de 128 demandes d’approbation au
maximum. Le relais ferme les connexions à la fin de l’appel. Si l’appel
dépasse un plafond, le Host renvoie une erreur de budget réseau et retire
le serveur pour le reste de la tentative.
[Configuration des serveurs stdio locaux](../crates/argentic-runtime/HOST.md#local-mcp-stdio)

Le workspace conserve l’indice 0. Les autres répertoires autorisés sont
accessibles par indice dans les outils fichiers et montés sous
`/directories/<indice>` dans le shell Linux. Le shell utilise des copies
filtrées. Il publie leurs modifications lorsque chaque politique effective
accorde la lecture et l’écriture sans restriction sur le répertoire concerné.
L’admission refuse les racines qui se recouvrent pour le shell ou recouvrent
les données privées du Host.

### Lot 4b

Le shell Linux conserve le namespace réseau privé et seccomp. Un relais TCP
sur le loopback du namespace transmet les requêtes à un socket Unix du Host.
Sur macOS ARM64, Seatbelt interdit le réseau direct et autorise uniquement
le port TCP local du proxy. Les clients qui prennent en charge les variables
de proxy peuvent utiliser HTTP et HTTPS. Le mode `blanket`, par défaut,
exige une autorisation réseau globale dans chaque couche de politique. Il
transmet les octets du tunnel HTTPS. Le mode `intercept` applique les règles
par hôte, déchiffre HTTPS avec une autorité de certification propre à
l’invocation et vérifie la correspondance entre l’hôte du CONNECT, le SNI
et l’autorité des requêtes HTTP.

Le proxy vérifie l’hôte demandé et les adresses résolues dans la politique
en vigueur avant chaque connexion sortante. Un refus renvoie une erreur HTTP
403. Le proxy actualise toutes les 250 ms la politique commune aux tunnels
opaques de l’invocation. En cas de révocation, la fermeture prend environ
un intervalle, auquel s’ajoutent le délai de planification et le temps de
consultation de la politique. Les octets déjà transmis à la socket peuvent
encore arriver. Une demande `ask` passe par le port partagé
d’approbation humaine en mode `intercept` et est refusée en l’absence de
relecteur. Le proxy mémorise la décision par hôte pour la durée de
l’invocation. Un refus dans la politique en vigueur prime sur une approbation
mémorisée. Le proxy suspend les délais machine pendant l’attente et retire
la demande si le client se déconnecte. Chaque requête issue d’une
redirection repasse par les contrôles.
Le proxy résout lui-même le nom, contrôle les adresses obtenues et se
connecte à l’adresse vérifiée.
Une adresse privée, de loopback ou de lien local exige une règle IP exacte.
Les budgets bornent les connexions, les octets échangés et leur durée.

Le shell Seatbelt réutilise la préparation et la publication des copies
filtrées. Son répertoire courant est la copie du workspace. Les autres
racines sont exposées sous `ARGENTIC_DIRECTORY_<indice>`. Le profil limite
l’exécution à Bash et à une liste d’utilitaires système, et le lanceur vérifie
que les processus de la session dédiée sont terminés avant de publier.
Windows refuse le shell à la qualification.

### Lot 5

`plan: true` expose un outil `plan` avec des étapes et leurs statuts. Chaque
mise à jour est un événement `planPresented` dans le journal du travail.
La boucle réinjecte le plan courant dans les requêtes au modèle, hors de
l’historique que la compaction peut résumer.
[AgSDL 0.4.0, plan](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/agents.md#plan)

Le verrou de `planFirst` est recréé pour chaque travail, y compris sur une
instance partagée ou nommée. Tant qu’il est actif, la boucle refuse les mutations,
le shell, les appels MCP et la délégation. Elle diffère aussi la découverte MCP,
car l’initialisation d’un serveur peut avoir des effets externes. En mode
`auto`, la présentation lève le verrou. En mode `ask`, le Host traite la
réponse humaine avec le courtier d’approbation et le verrou natif du moteur.
Un refus commenté conserve le verrou et restitue le commentaire. Un refus
sans commentaire, une échéance atteinte ou l’absence de relecteur humain
termine le travail avec `PLAN_REJECTED`.
[AgSDL 0.4.0, plan first](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/agents.md#plan-first)

### Revue automatique des permissions

Pour activer la revue automatique, indiquez `"reviewer": "model"` dans les
permissions de l’agent ou dans la politique approuvée de l’hôte. Conservez
les droits et les règles existants. Par exemple, cet agent demande une revue
pour chaque commande shell dans l’espace de travail.

```json
{
  "permissions": {
    "preset": "workspace",
    "reviewer": "model",
    "rules": [{ "action": "shell", "effect": "ask" }]
  }
}
```

Le réglage choisit qui répond à `ask`. Il ne transforme aucune règle en
`allow`. Contrairement à une autorisation systématique de type YOLO, le
modèle peut refuser l’action ou demander une décision humaine. Un `deny`
reste bloquant. La présence de `"reviewer": "person"` dans une seule des
politiques applicables impose une personne. Les étapes `approval`, les plans
`planFirst: "ask"` et le consentement aux connexions MCP distantes conservent
leurs contrôles propres. Sans personne disponible, une escalade est refusée.

Par défaut, le relecteur utilise le modèle actif de l’agent pour cette
exécution, y compris si l’hôte a remplacé le modèle déclaré. Pour choisir
un autre modèle, renseignez `reviewerModel` dans la configuration de l’hôte.
Chaque revue utilise une requête séparée, sans outils, avec ses propres
instructions, la mission, l’action exacte, la politique applicable et des
extraits limités de la conversation. En cas de doute, le relecteur peut
répondre `ESCALATE`. L’action attend alors la décision de l’utilisateur.
La requête prévoit 2 048 jetons de sortie et un effort de raisonnement
minimal ou faible selon le modèle.
Le corps de la réponse HTTP peut atteindre 1 Mio, enveloppes des événements
comprises. Le texte cumulé du verdict reste limité à 8 Kio.
Le modèle renvoie un objet JSON avec un verdict, le risque, le niveau de
consentement et un motif prédéfini. Par exemple, pour une modification
locale réversible nécessaire à la tâche, il peut répondre ainsi.

```json
{"verdict":"APPROVE","risk":"medium","authorization":"implied","reason":"authorizedScope"}
```

Le moteur applique ensuite les règles suivantes à la proposition du modèle.

| Risque évalué | Condition pour retenir un accord du modèle |
|---|---|
| Faible ou moyen | Consentement implicite ou explicite. Sinon, décision humaine. |
| Élevé | Consentement explicite et citation exacte de la demande directe transmise par l’hôte. Sinon, décision humaine. |
| Critique | Refus systématique, y compris si le modèle demande une escalade. |

Le moteur vérifie l’origine et la présence de la citation. Le modèle reste
responsable de juger si elle couvre les conséquences de l’action. Une étape
du flux, une délégation, une ressource ou un extrait d’historique ne peuvent
pas fournir cette preuve. La revue exclut les réponses de l’assistant et
les résultats des outils. Le journal conserve le motif et les verdicts,
sans la citation. Une escalade précise ce que la personne doit confirmer.
Un refus du modèle reste bloquant.

Une réponse réduite au seul verdict, des champs inconnus ou contradictoires,
une erreur ou un délai dépassé bloquent l’action. Le modèle peut examiner
les lectures, les écritures, les délégations, les commandes shell, les appels
MCP et les destinations réseau du proxy en mode `intercept`. Le proxy conserve
la provenance de l’accord par destination pour la durée de la commande shell.
Une exigence humaine ultérieure invalide un accord du modèle. Chaque connexion
d’un serveur MCP local sous Linux fait l’objet de son propre contrôle.

En revue automatique, après un accord du modèle ou une escalade acceptée
par une personne, le moteur compare la définition MCP courante à celle
présentée à l’agent. Si elle a changé ou si le catalogue est indisponible,
l’appel est bloqué. En mode différé, relancez `mcp_search`. En mode direct,
redémarrez le travail pour charger le nouveau catalogue.

Trois refus de politique consécutifs ou dix sur le même travail arrêtent
ce travail avec `REVIEW_DENIAL_LIMIT`. Le compteur est partagé avec les
délégations synchrones. Une approbation ou une escalade remet la série à
zéro. Les erreurs techniques bloquent l’action sans modifier les compteurs.
Le journal marque le dernier verdict avec `denialLimitReached`.

L’hôte vérifie la politique courante avant d’appliquer une acceptation.
Après la prise des verrous de l’outil, il revérifie chaque action sur un fichier, même si la politique
capturée l’autorisait sans approbation. Si la politique courante exige une
approbation, l’hôte vérifie qu’elle couvre cette action et qu’elle émane
d’un relecteur habilité. Une personne qui accepte une demande après
escalade satisfait à l’exigence d’une approbation humaine. Le verrou de
politique reste actif pendant les lectures et la publication. Les outils
`list`, `glob` et `grep` appliquent cette politique à chaque chemin
rencontré. Le journal conserve le verdict, sa provenance et le motif d’un
refus ou d’une escalade. Les arguments bruts transmis au relecteur ne
figurent pas dans `reviewerDecision`.
[AgSDL 0.4.0, reviewer](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/agents.md#reviewer)

Le [banc de revue](audit-harnais/revue-automatique.md#contrôler-le-banc-hors-ligne)
permet de comparer les décisions de plusieurs modèles sur des cas fictifs,
sans exécuter les actions proposées.

`delegate` applique les plafonds effectifs du parent à l’action de
délégation. Le sous-agent reçoit une conversation neuve et un registre de
lecture seule intersecté avec les plafonds du parent. Il peut lire les
racines admises sous les règles de lecture héritées. Les lectures `ask`
sont refusées dans le sous-agent, qui n’a accès ni au shell ni au réseau.
Une délégation est synchrone, avec un seul niveau et un maximum de huit
tours par enfant. Les tours et les jetons facturés à l’enfant sont décomptés
du budget du parent. Le parent reçoit la réponse finale de l’enfant ou une
erreur d’outil. Si le contrat exige une soumission, le harnais réserve au
parent un tour et une requête. Si seule cette réserve reste disponible,
le harnais refuse la délégation avant l’approbation. L’épuisement du budget
commun de jetons peut toujours interrompre le parent avant la soumission.
Stop annule le flux du fournisseur et attend les lecteurs de fichiers de
l’enfant avant de confirmer la fin physique. La lecture seule évite toute
publication de changements ou copie du workspace.
[AgSDL 0.4.0, règles des hôtes](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/agents.md#rules-for-hosts) et [arrêt d’un travail](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/flow.md)

Lors de ce lot, le module 1.2.0 de l’hôte a déclaré `plan`, `planFirst.auto`, `planFirst.ask` et
`reviewer.model` comme `native`. Les trois effets de `delegate` sont
appliqués par le harnais. Le lot reprend le principe des trois verdicts de
Hermes Agent et l’objectif d’isolation d’oh-my-pi en Rust, sans reprendre
leur code.
[AgSDL 0.4.0, modules de harnais](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/harnesses.md)


### Lot 6

Sur Linux ARM64 et x86-64, Bubblewrap isole les processus, les montages et le
réseau. Le shell part d’un environnement vide, avec Bash et les bibliothèques
système nécessaires. Seccomp bloque les appels système sensibles.
Sur macOS ARM64, Seatbelt limite de plus les exécutables à une liste de
commandes système. La qualification refuse le shell sur les autres plateformes.

Avant de lancer Bash, l’exécutable Rust embarqué ajoute les droits Landlock
disponibles sur le noyau. Les répertoires visibles restent listables.
L’ouverture de fichiers dépend des droits de chaque montage. Landlock couvre
les copies, `/tmp`, le `/dev/shm` privé, le répertoire `/scratch` lorsqu’il
est monté et les chemins système nécessaires. Il ouvre en lecture seule
les objets Git synthétiques et les fichiers `/etc/passwd` et `/etc/group`
générés pour le bac à sable. L’ABI 1 refuse les renommages et les liens
physiques entre répertoires. Si Landlock est indisponible, Bubblewrap et
seccomp assurent le confinement. `ARGENTIC_REQUIRE_LANDLOCK=1` rend Landlock
obligatoire. Une erreur de configuration Landlock empêche le lancement,
y compris un retour `EPERM` de `landlock_create_ruleset`.
Lorsque le réseau est autorisé, le relais privé rejoint le socket Unix du
proxy hôte. La fin du namespace ferme les connexions restantes.

Chaque commande reçoit des inodes privés. Linux utilise `FICLONE` si le système
de fichiers le permet. La copie de repli utilise jusqu’à quatre travailleurs
et une file bornée. Le Host vérifie la commande après la prise des verrous
des racines. Il tient le verrou de politique pendant la préparation des
copies, le libère pendant l’exécution, puis revérifie la commande et chaque
changement sous un nouveau verrou avant publication.

Le harnais applique les règles de commande au texte fourni par l’agent,
aux noms d’exécutables et aux commandes visibles dans certains lanceurs.
Il applique les restrictions explicites les plus fortes aux constructions
opaques reconnues. Les règles de chemin et de réseau du bac à sable
s’appliquent à tous les descendants.

Cette analyse ne détermine pas de manière fiable quel programme est choisi
par le transport d’envoi de `git send-email`, par `uv run` ou par un autre
gestionnaire de paquets. Elle ne reconnaît pas non plus le nom d’origine
d’un binaire renommé. [Limites des règles de commande](../crates/argentic-harness/REFERENCE.md#command-rules)

La préparation partage avec les outils de recherche les règles confinées
de `.ignore`, `.gitignore` et, si la politique le permet, `.git/info/exclude`.
Le shell fige ces règles jusqu’à la publication et accepte des fichiers de
règles jusqu’à 1 Mio chacun. Son budget de comparaison dépend du nombre
d’entrées autorisées et des règles actives. Une limite atteinte interrompt le
parcours et le résultat signale les omissions. Pendant l’exécution, les
chemins que les règles n’ont pas pu classer comptent à la fois dans le budget
de l’espace de travail et dans celui des chemins exclus.
`shellExcludes` ajoute des exclusions aux motifs intégrés, dont `target/`,
`node_modules/` et `.venv/`.
Les fichiers `.env` et `.env.*` lisibles restent disponibles malgré les règles
locales. Les limites de taille et les exclusions du shell s’appliquent aussi
à ces fichiers. Les chemins exclus peuvent être créés dans une copie
modifiable. Le résultat signale les changements écartés. Le Host publie
les autres changements admissibles.

Cinq niveaux de `.gitignore` d’environ 90 règles chacun peuvent épuiser le
budget de 8 millions d’unités sur 20 000 entrées. Une entrée sans
correspondance coûte environ 455 unités pour ces cinq niveaux. Les outils
de recherche renvoient alors les résultats partiels et indiquent la limite
atteinte.

Si toutes les racines admettent la lecture sans restriction et que la racine
principale admet l’écriture, les appels partagent un répertoire de compilation
privé hors de l’espace de travail publié. Linux le monte sur `/scratch`.
`ARGENTIC_SCRATCH` indique son chemin sur les deux systèmes et
`CARGO_TARGET_DIR` désigne son sous-répertoire `target`. Les fichiers copiés
gardent leur date de modification pour les compilations incrémentales.

Sur Linux, la mention `filtered checkout` confirme que le shell distingue
le contenu de HEAD, l’index et le répertoire de travail pour les fichiers
ordinaires autorisés. On peut les comparer avec `git status --short`,
`git diff --cached` et `git diff`. Le résultat indique la version de ces
trois ensembles au début de l’appel. Il donne un échantillon des chemins
publiés par la mission et signale les contenus qui différaient déjà de
l’index actuel avant leur première modification, lorsque ce fait est connu.

L’hôte lit les données Git dans un espace isolé sans réseau, sans hooks ni
configuration du dépôt. Le shell reçoit une référence SHA-256 synthétique
et un index privé. Un `git add` ou un commit reste local à l’appel. Les
éditions publiées restent visibles dans les diffs suivants. La projection
exclut les chemins ignorés et privés. Une suppression exige un dossier
parent accessible. Un worktree lié exige que le dépôt principal fasse
également partie des racines autorisées. La lecture se limite à 32 Mio
par index ou liste et à 1 024 objets supplémentaires dans un lot de
16 Mio, sous réserve des limites du shell. Si les données sont indisponibles,
incomplètes ou incompatibles, un avis précise que l’instantané synthétique
ne permet pas de déduire les changements antérieurs.
`shellGit: false` désactive cette
préparation et évite le calcul d’empreintes sur les racines en lecture seule.
Une limite de stockage atteinte ou un binaire Git indisponible laisse la
copie utilisable et produit un avis.

| Réglage | Valeur par défaut |
| --- | ---: |
| `shellStageEntries` | 50 000 entrées par racine ou répertoire de compilation |
| `shellStageMiB` | 512 Mio par copie |
| `shellStageFileMiB` | 32 Mio par fichier source ou publié |
| `shellScratchMiB` | 2 Gio pour le cache de compilation et, séparément, pour les chemins exclus de chaque copie |
| `shellFileMiB` | 512 Mio par fichier créé par un processus |
| `shellTmpMiB` | 64 Mio par montage privé `/tmp` et `/dev/shm` sur Linux, ou pour le répertoire temporaire échantillonné sur macOS |

Les paramètres numériques de staging se règlent dans la configuration de
l’hôte natif. L’API du harnais permet aussi aux couches utilisateur et projet
de les abaisser. Sur Linux, la référence Git et les métadonnées Git de
l’appel ont chacune un plafond de 512 Mio, lui-même borné par
`shellStageMiB`. Sur `tmpfs` ou `ramfs`, le Host plafonne les arbres à
128 Mio chacun et désactive la réutilisation du répertoire de compilation.
Le lanceur limite les descripteurs ouverts à 256 et le nombre de processus
à 4 096 sur Linux ou à 1 024 sur macOS. Linux compte aussi les threads du
même UID réel sur tout l’hôte. Un plafond hérité plus bas reste prioritaire.
[Réglages et publication](../crates/argentic-harness/REFERENCE.md#staging-and-publication)

Le rapport CI `Measure Argentic staging` distingue une référence froide,
une copie inchangée et la modification d’un fichier. Mesures locales de
la préparation Git seule en mode test, sur 20 000 fichiers.

| Objets | À froid avant → après | Inchangé avant → après | Un fichier modifié, médiane avant → après |
| --- | ---: | ---: | ---: |
| Contenu identique | 69 → 98 ms | 15 → 5 ms | 72 → 71 ms |
| Contenu unique | 1 094 → 1 029 ms | 15 → 5 ms | 464 → 161 ms |

`write` et `apply_patch` créent les parents manquants de leurs destinations
sous réserve d’une autorisation d’écriture pour chaque répertoire. Le shell
publie aussi les nouveaux répertoires, même vides. Le contrôle de publication
conserve les empreintes des fichiers au lieu de leur contenu initial. Avant
chaque écriture, il compare aussi le `ctime` et le SHA-256 du fichier hôte.
Une écriture d’un autre processus entre ce contrôle et le renommage final
reste possible, faute de verrou commun.

Les fournisseurs partagent un client HTTP dont les connexions sont séparées
par origine. Le client négocie HTTP/2 avec les serveurs compatibles. Chaque
travail garde ses propres identifiants et ses décisions de repli en cas de
refus d’un réglage par le fournisseur. Un run partage
ses politiques compilées et ses définitions d’outils par contrat. Le
catalogue de raisonnement est chargé une fois par processus. Dans les
requêtes, le plan et le steer peuvent être ajoutés temporairement sans
dupliquer l’historique. Le harnais filtre les clés de fournisseur d’au
moins 16 octets. Une clé plus courte comme `lm-studio` peut servir à
l’authentification locale et reste hors du filtre. Le harnais masque les
échos dans le texte et le raisonnement, y compris entre deux fragments.
Le budget de réponse du harnais compte les octets après filtrage. Pour les
données JSON, le filtre examine les valeurs textuelles décodées et les noms
des membres. Des arguments refusés donnent lieu à une correction dans la
même instance, y compris pour `agsdl_submit_result`. Les données de reprise
natives conservent les identifiants et les noms d’outils. Le filtre masque
les échos dans le texte modifiable des réponses Anthropic et Responses. Un
écho dans un nom de membre ou dans des données de reprise signées ou opaques
invalide la réponse. Le harnais filtre les résultats d’outils avant la
pagination et l’écriture des fichiers de débordement. Les adaptateurs Chat
Completions et Responses affichent le texte d’un refus explicite et
signalent une fin de réponse filtrée.

Entre deux travaux, le Host compresse l’historique d’une instance continue
à partir de 64 Kio si cela économise au moins un quart de sa taille estimée.
Il restaure le contenu et les données de reprise propres au fournisseur au
travail suivant.

Mesures locales en profil debug sur Linux ARM64, avec la copie de repli sur
ext4. Les temps de préparation sont les médianes de trois passages et
excluent la génération
des fichiers, le lancement de Bash et la publication. Le tour scripté
est la médiane de 256 tours sans appel réseau. La mesure mémoire suit les
octets de la conversation et ceux que sa représentation conserve en mémoire.

| Mesure | Avant | Après |
| --- | ---: | ---: |
| Préparation, 20 000 fichiers et 200 Mo | Refus à 64 Mio | 263 ms |
| Préparation, 20 000 fichiers et 60 Mo | 543 ms | 250 ms |
| Préparation du dépôt Argentic | 22 ms | 26 ms |
| Tour scripté | 96 µs | 80 µs |
| Historique au repos, fixture compressible | 123 108 octets d’historique | 1 083 octets retenus |

La reprise de cette mesure pour les exclusions et le cache de compilation
a exécuté les deux versions l’une après l’autre sur le même hôte Linux ARM64.
La médiane passe de 1 106 à 1 058 ms pour les 20 000 fichiers de 10 000 octets,
et de 73 à 123 ms pour le dépôt Argentic. La mesure porte sur la copie des
sources, sans la vue Git ni le lancement du shell.

La CI Linux affiche les mesures avec `shell_staging`,
`scripted_turn_overhead` et `idle_history_round_trips_provider_replay`.
Elle échoue au-delà d’un quart des octets de la conversation pour
l’historique au repos sur la fixture compressible. Les seuils de 8 s pour
préparer un arbre et de 5 ms par tour scripté ne s’appliquent que sur une
machine contrôlée : sur les runners hébergés, `ARGENTIC_PERF_REPORT_ONLY`
les rend informatifs, mais un échec fonctionnel de ces mesures fait toujours
échouer la CI.

La recette de lecture de quatre fichiers suivie d’une soumission a réussi
6 fois sur 6 avec LM Studio et `qwen/qwen3-4b-2507`.
