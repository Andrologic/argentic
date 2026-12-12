# Audit du cycle de vie du harnais Argentic

Base de vérification `21e7f1c`, après la fusion de la PR #56.

## Bilan de la phase 2

Le bilan porte sur le code de `89fbec1`. Les sections suivantes
conservent les reproductions, les révisions de comparaison et les mesures
prises pendant la phase. Les résultats proviennent de scénarios locaux
avec des fournisseurs simulés.

| Risque | Garantie vérifiée |
| --- | --- |
| Reprise et effets incertains | La reprise explicite exige un résultat accepté et une fin physique confirmée. Elle vérifie la source et la clé de connexion au fournisseur, puis applique la politique du nouveau run. Les tests de coupure vérifient le refus de rejouer un appel MCP ou une publication dont l’issue reste incertaine. [Reprise](#vérification-de-la-reprise) et [publication](#coupure-pendant-la-publication-du-workspace). |
| Pannes fournisseur et charge | Les scénarios vérifient le verdict et les écritures confirmées après un flux tronqué, une limitation de débit, une coupure ou un délai dépassé. Ils exercent aussi les budgets de requêtes, de travaux et de livraisons en attente. [Transport](#verdict-et-effets-après-une-panne-fournisseur) et [runs concurrents](#progression-et-arrêt-des-runs-concurrents). |
| Stop et nettoyage | Les tests couvrent la récupération d’un Stop après la fin du superviseur, la séparation entre runs et la jonction d’un processus lancé depuis une réservation déjà admise. [Récupération](#récupération-de-stop-après-la-fin-du-superviseur) et [jonction](#lancements-de-ressources-et-stop-concurrent). |
| Catalogue MCP | Le mode différé reste optionnel. Le corpus vérifie la sélection, la révocation et les changements de schéma, puis compare les octets transmis au fournisseur sur le même scénario. [Catalogue](#comparaison-des-catalogues-mcp). |

### Rejouer la validation

La passe de clôture a réussi sur Linux ARM64 avec Rust 1.97.1.

- Les 51 scénarios du corpus ont passé en mode mesure.
- Les 14 tests shell du runtime et les 24 tests de `workspace_tools`
  ont passé avec Bubblewrap en 7,69 s et 4,67 s respectivement.
- `fmt` et Clippy passent pour les trois crates. Clippy passe aussi pour
  le runtime avec `agsdl-engine-qa` et `dev-support`, testés séparément.

Le [corpus local](../scripts/evaluate-harness.py) produit une ligne JSON
par scénario sur Linux. Il utilise des serveurs simulés sur l’interface
de boucle locale et GNU `time` pour la durée et le pic mémoire.

```sh
RUSTUP_TOOLCHAIN=1.97.1 python3 scripts/evaluate-harness.py
for crate in argentic-core argentic-harness argentic-runtime; do
  cargo +1.97.1 fmt --manifest-path "crates/$crate/Cargo.toml" --all --check || exit
  cargo +1.97.1 clippy --manifest-path "crates/$crate/Cargo.toml" \
    --offline --locked --all-targets -- -D warnings || exit
done
```

Pour le shell, le [runner Bubblewrap](#vérification-shell-sur-linux-arm64)
exécute le binaire du runtime filtré par `shell` et la suite
`workspace_tools` en série, avec `ARGENTIC_REQUIRE_BWRAP=1`.

### Points reportés

| Point | État à la clôture et critère de réexamen |
| --- | --- |
| Démarrage d’un contrôle de résultat | Le verrou d’admission de l’hôte couvre encore le lancement. Le précontrôle Codex refuse cette fonctionnalité sur Linux. Le scénario de latence doit être reproduit sous macOS ARM64, avec un Stop concurrent et une preuve de fin physique. |
| Pause avec MCP | La pause reste refusée lorsqu’un travail MCP est admis. Une évolution doit prouver la reprise pour chaque état, notamment l’attente d’un accord et la livraison distante incertaine. [États MCP](#pause-et-état-des-sessions-mcp). |
| Invariants et décodeurs | Le corpus couvre des scénarios ciblés. Une campagne générative reste à mener pour les ordonnancements concurrents du moteur et les entrées AgSDL, SSE et MCP, avec conservation des graines et des cas minimisés. |
| Autres plateformes | La qualification de la phase 2 sous macOS ARM64 et Windows x64 est reportée jusqu’à l’exécution de la matrice sur les runners correspondants. |
| Modèles réels | Les effets sur les jetons, le cache et le choix d’outils demandent des essais contrôlés avec des modèles connectés. Les mesures d’octets du corpus restent des mesures sur fournisseurs simulés. |

## Cycle d’un run

| Étape | Autorité et état | Point à vérifier |
| --- | --- | --- |
| Admission | [Hôte autonome](../crates/argentic-runtime/src/standalone.rs) et [exécuteur de travaux](https://github.com/Andrologic/argentic/blob/21e7f1cce8f7fc8ee68ec270a8518d49c62434c3/crates/argentic-runtime/src/agsdl_host_runtime030.rs). L’hôte capture la configuration, déduplique la demande de démarrage et supervise le transfert vers l’exécuteur. | Une demande répétée renvoie le reçu attendu, y compris si le premier accusé a été perdu. |
| Exécution | [Adaptateur Argentic](../crates/argentic-runtime/src/agsdl_host_argentic030/mod.rs), [boucle](../crates/argentic-harness/src/loop/mod.rs) et [transport fournisseur](../crates/argentic-harness/src/providers/http.rs). Chaque travail reconstruit sa politique et ses instructions. L’historique d’une instance continue est repris en mémoire. | Le contexte réutilisé conserve les paires appel-résultat et ne transfère aucune autorisation. |
| Effets et approbations | [Port Argentic](../crates/argentic-runtime/src/agsdl_host_argentic030/port.rs), [outils](../crates/argentic-runtime/src/agsdl_host_argentic030/tools.rs) et [équipement MCP](https://github.com/Andrologic/argentic/blob/21e7f1cce8f7fc8ee68ec270a8518d49c62434c3/crates/argentic-runtime/src/agsdl_host_agent_mcp030.rs). Le travail détient les capacités du run et rejoint les workers avant de terminer. | Une interruption entre approbation, exécution et publication laisse une preuve exploitable pour décider de la suite. |
| Arrêt et réouverture | [Contrôleur du run](https://github.com/Andrologic/argentic/blob/21e7f1cce8f7fc8ee68ec270a8518d49c62434c3/crates/argentic-runtime/src/agsdl_host_flow030.rs). À la réouverture, l’hôte marque les runs antérieurs interrompus, révoque leurs propriétaires et récupère l’autorité de nettoyage des Stop déjà engagés. | Une reprise de session doit reconstruire le contexte sans remettre en exécution une opération à l’issue incertaine. |

## Écarts constatés au début de la phase

1. **Majeur pour la reprise durable.** `ArgenticAdapter030::executor` crée
   une table d’historiques vide. `Executor::execute` y prélève et y remet
   les conversations des instances continues. Le journal de l’hôte conserve
   les transitions du run, mais cette table disparaît au redémarrage.
   Le test `a_host_restart_interrupts_argentic_runs_and_new_runs_start_fresh`
   fixe précisément le comportement actuel. Avant de persister ces
   conversations, identifier la frontière à laquelle un point de reprise
   peut être associé au run et validé par le nouveau propriétaire.
2. **Majeur pour le diagnostic après Stop.** L’arrêt physique et le
   bilan d’une publication partielle sont deux preuves distinctes.
   L’adaptateur rejoint les workers avant de collecter le rapport. Les
   hôtes Rust abonnés reçoivent les détails par un canal borné. Les
   compteurs d’une publication en échec restent consultables après
   réouverture, y compris si le canal était plein.
3. **Restriction confirmée de la pause avec MCP.** Le superviseur exige
   `supports_operator_hold()` pour tous les exécuteurs sélectionnés.
   Argentic le refuse dès qu’un agent sélectionne de l’équipement MCP,
   même avant sa découverte. Vérifier séparément la découverte, une
   connexion au repos, un appel local et une livraison distante incertaine
   avant d’autoriser une pause plus fine.
4. **Coût confirmé des catalogues MCP.** Le harnais ajoute les définitions
   découvertes à chaque requête après l’initialisation. Le
   [corpus de la phase 1](argentic-harness-evaluation.md) mesure 903 942
   octets sur chacun de deux tours consécutifs. L’effet sur la sélection
   d’outil et le coût en jetons exige une mesure distincte.
5. **Majeur pour la récupération fournisseur.** `HttpStream` lisait le
   corps des réponses HTTP en erreur avant de décider si le statut
   autorisait une nouvelle tentative. Avec un `429` dont le corps reste
   ouvert, le test `responses_retry` dépassait sa limite de huit secondes
   malgré un `Retry-After` d’une seconde. Le transport lit désormais le
   corps seulement pour interpréter les refus `400` et `422`. Les tests
   `messages_retry` et `responses_retry` vérifient la reprise sur un `429`
   au corps ouvert et le respect de `Retry-After`.

Les limites cumulées de l’historique et du matériel MCP, la cohérence du
catalogue entre les tours et les différences de fermeture entre plateformes
restent à mesurer. La présence d’un plafond par opération ne démontre pas
un plafond par run.

## Comparaison des tests de transport

Codex, révision `8727186a0a`, exige un événement terminal pour accepter
un flux Responses. Le test `error_when_missing_completed` dans
`codex-rs/codex-api/src/sse/responses.rs` envoie un élément marqué terminé
puis ferme le flux. Il vérifie que le décodeur livre l’élément suivi d’une
erreur de flux. Côté Argentic, `responses_bounds_and_errors` et
`messages_bounds_and_errors` vérifient la clôture sans événement terminal.
Pour Chat Completions, `a_truncated_stream_cannot_return_a_completed_tool_call`
vérifie qu’un appel reçu sans motif d’arrêt reste inexécutable.

### Verdict et effets après une panne fournisseur

Le corpus passe par l’hôte autonome, trois fournisseurs simulés et les
outils du workspace. Chaque run confirme une écriture avant de recevoir
le défaut.
Le `429` maintient son corps ouvert et annonce `Retry-After: 1`. Le test
exige un délai d’au moins une seconde et compare les deux requêtes JSON.
La seconde tentative soumet le résultat du run. Les trois autres cas
envoient un appel d’écriture avant la fin logique du flux, puis maintiennent le flux
ouvert jusqu’au délai de 2 500 ms, ferment le corps HTTP ou interrompent
le corps avec une erreur de connexion. Ils exigent `failed` et le code
`AGENT_FAILED`. Les quatre cas vérifient le fichier confirmé, l’absence du
fichier demandé par l’appel incomplet, la clôture du run et le journal
de publication vide.

Chat Completions omet le motif d’arrêt. Messages livre le bloc d’outil
et le motif d’arrêt, puis omet `message_stop`. Responses livre un item
`function_call` marqué terminé, puis omet `response.completed`. Le test
vérifie ainsi que la confirmation du bloc ou de l’item seul ne suffit
pas à déclencher l’écriture pour ces deux protocoles.

Pi `e23f1932cad1` vérifie dans
`packages/coding-agent/test/agent-session-retry.test.ts` que `prompt waits
for full agent loop when retry produces tool calls`. Le retry entraîne
un appel d’outil et le test attend sa fin. Le scénario Argentic exerce
aussi le résultat durable du run et l’état du workspace. Le cas `retries
provider network_error failures` de Pi injecte une erreur au niveau de
l’événement fournisseur. Argentic interrompt ici le corps HTTP.

Les trois répétitions du corpus Chat Completions sur Linux ARM64 avec
Rust 1.97.1 durent de 7,43 à 7,76 s pour les quatre cas, avec un pic RSS de
65 604 à 66 644 Kio. Le délai va de l’envoi du défaut à la fin du run.
Les percentiles utilisent le rang arrondi vers le haut. Les volumes
correspondent aux corps JSON du fournisseur simulé.

| Défaut | Verdict | Écritures confirmées | Requêtes | Octets JSON | Fin p50 / p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP `429` | `succeeded` | 1 | 3 | 13 311 | 1 471 / 1 531 ms |
| Délai de tour | `failed` | 1 | 2 | 8 772 | 2 991 / 3 089 ms |
| Fin prématurée du flux | `failed` | 1 | 2 | 8 772 | 530 / 533 ms |
| Coupure du corps HTTP | `failed` | 1 | 2 | 8 772 | 552 / 576 ms |

Les trois répétitions Messages durent de 7,28 à 7,67 s pour les quatre
cas et atteignent 65 744 à 66 744 Kio de RSS au pic. Les trois répétitions
Responses durent de 7,34 à 7,67 s et atteignent 66 016 à 67 056 Kio.
Le verdict, le nombre de requêtes et le nombre d’écritures correspondent
à ceux du tableau Chat Completions pour les quatre défauts.

| Défaut | Messages octets JSON | Messages fin p50 / p95 | Responses octets JSON | Responses fin p50 / p95 |
| --- | ---: | ---: | ---: | ---: |
| HTTP `429` | 12 825 | 1 487 / 1 498 ms | 13 585 | 1 443 / 1 590 ms |
| Délai de tour | 8 425 | 3 009 / 3 055 ms | 8 925 | 2 974 / 2 993 ms |
| Fin prématurée du flux | 8 425 | 486 / 542 ms | 8 925 | 543 / 561 ms |
| Coupure du corps HTTP | 8 425 | 563 / 565 ms | 8 925 | 536 / 598 ms |

Les trois scénarios et les deux tests d’intégration de lecture et de
soumission passent avec `fmt` et Clippy. À l’étape Chat Completions,
les 33 tests de transport et les 14 tests shell sous Bubblewrap passent.
Les régressions de transport comprennent
`messages_retry`, `responses_retry`, `messages_bounds_and_errors` et
`responses_bounds_and_errors`.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib \
  faults_preserve_only_confirmed_workspace_effects -- --nocapture
```

### Budget cumulé de tentatives fournisseur

Le scénario `429` de `81d1f59` envoie trois requêtes HTTP en deux
tours. Le compteur `maxTurns` est décrémenté dans `Instance::execute`,
alors que la boucle HTTP peut renvoyer le corps d’une même requête
après un refus. Le résumé ou la revue appelle aussi le fournisseur
depuis son propre chemin. Les volumes du tableau précédent illustrent
le coût réel de cette différence.

`maxProviderRequests` fixe un plafond optionnel par travail natif.
Le harnais réserve une tentative juste avant chaque appel au client HTTP.
Le même compteur couvre le modèle principal, les replis de paramètres,
les résumés, les revues et les sous-agents. Pour un travail plafonné, le
client HTTP désactive ses propres retries. La boucle du harnais facture
alors chaque nouvelle tentative qu’elle décide d’envoyer. Les travaux
qui omettent le plafond conservent le client standard.
Le pool plafonné est partagé par les fournisseurs du même runtime. Un
plafond par travail sans plafond de run peut ouvrir ce pool à la première
requête plafonnée. Le plafond de run sélectionne ce pool dès le démarrage.

Les trois scénarios fournisseur ajoutent un `429` après la deuxième
tentative, avec un plafond de deux. Le run échoue et conserve l’écriture
déjà confirmée. Le relecteur et un sous-agent consomment chacun le dernier
crédit après une requête principale dans leurs scénarios. Le test de
compaction vérifie un plafond de trois après deux tours et un résumé.
Les tests attendent la fin du run et observent le trafic au serveur local.
Avec un plafond de deux, le simulateur reçoit 8 772 octets JSON en Chat
Completions, 8 425 en Messages et 8 925 en Responses. La troisième
requête visible dans les scénarios `429` sans plafond disparaît dans
les trois cas. Les verdicts et le trafic sont vérifiés dans le corpus.
`maxRunProviderRequests`, dans la configuration de l’adaptateur natif,
applique aussi un plafond commun aux activations Argentic d’un run. Les
deux compteurs sont débités ensemble, avant envoi. Un refus par le plafond
du travail préserve le crédit du run et un refus par le plafond du run
préserve le crédit du travail. Le runtime crée un compteur à chaque
nouveau run. Une reprise explicite démarre un nouveau run et reçoit son
propre plafond. Les adaptateurs externes ont leurs propres compteurs.

`argentic_run_request_limit_spans_activations_and_isolates_runs` vérifie
deux runs successifs sur chaque hôte simulé. Avec un crédit par run,
chaque run envoie 3 891 octets en une requête et la seconde activation
échoue avant tout envoi. Avec deux crédits et un crédit par travail,
chaque run réussit avec deux requêtes et 8 021 octets. Le test unitaire
`simultaneous_works_share_the_run_limit_without_spending_rejected_attempts`
ouvre huit tentatives simultanées pour trois crédits. Il vérifie que
les trois seules tentatives admises débitent leur plafond de travail.

Le scénario à graine 41 exerce aussi un plafond de deux crédits par run
sur quatorze runs concurrents. Il retrouve six réussites, six écritures,
huit arrêts physiques et 89 842 octets fournisseur, avec ou sans plafond.
Trois paires supplémentaires sur Linux ARM64 donnent les plages
suivantes. Les percentiles sont calculés dans chaque répétition.

| Configuration | Durée du scénario | Stop p50 | Stop p95 | Pic RSS |
| --- | ---: | ---: | ---: | ---: |
| Plafond de deux par run | 10,92 à 11,96 s | 949 à 1 029 ms | 4 176 à 4 874 ms | 92 968 à 94 920 Kio |
| Configuration sans plafond | 10,74 à 11,14 s | 980 à 1 157 ms | 4 122 à 4 450 ms | 83 536 à 84 708 Kio |

Sur `df29e8c`, le pic RSS est supérieur de 8 288 à 10 212 Kio dans les
exécutions plafonnées. Les six tests ciblés du runtime,
le test du compteur concurrent, les 14 tests sous Bubblewrap, `fmt` et
Clippy passent.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib \
  run_request_limit -- --nocapture --test-threads=1
```

#### Allocation des clients HTTP sous plafond

Sur `df29e8c`, chaque exécuteur crée le client standard avant de connaître
les requêtes qu’il va envoyer. Le plafond de run dirige toutes ses
requêtes vers un deuxième client. La correction initialise le client
correspondant au plafond de run et diffère la construction de l’autre
client jusqu’à sa première utilisation. Le test
`initial_pool_matches_the_requests_and_the_other_pool_is_lazy` vérifie
le partage entre clones et l’absence d’allocation du second client tant
que les requêtes suivent le même mode. Le comptage continue de contrôler
les retries sur le client plafonné.

Dans Codex `8727186a0a0e`, `codex-rs/http-client/src/transport.rs`
attache un client fixe au transport ou sélectionne un client selon la
route. `codex-rs/http-client/src/native_roots_tests.rs` exerce le partage
du chargement des certificats lors d’initialisations simultanées. Ce
test porte sur les racines TLS. La régression Argentic porte sur
l’instanciation du client associé à un mode de retry.

Trois paires alternent le binaire `df29e8c` et le binaire corrigé sur
Linux ARM64, avec Rust 1.97.1, le même test du corpus, la graine 41 et
le plafond de deux tentatives. Chaque répétition retrouve six réussites,
six écritures, huit arrêts physiques et 89 842 octets fournisseur.

| Version | Durée du scénario | Stop p50 | Stop p95 | Pic RSS |
| --- | ---: | ---: | ---: | ---: |
| `df29e8c` | 8,57 à 9,03 s | 709 à 881 ms | 3 283 à 3 614 ms | 93 164 à 94 376 Kio |
| Un seul client au démarrage | 8,22 à 8,59 s | 852 à 861 ms | 3 048 à 3 395 ms | 84 496 à 85 904 Kio |

Le pic RSS baisse de 7 260 à 9 484 Kio par paire. La modification isole
le coût du client inutilisé à cette charge. La régression vérifie
directement le nombre de clients initialisés. Les mesures d’un seul
runner restent descriptives. Les quatre tests du runtime, le test des
pools, les 33 tests de transport, les 14 tests sous Bubblewrap, `fmt` et
Clippy passent.

## Comparaison des catalogues MCP

Dans Codex, révision `8727186a0a`,
`codex-rs/core/src/tools/handlers/tool_search.rs` applique les permissions
du routeur avant de plafonner les résultats. Le test
`stdio_server_round_trip` dans `codex-rs/core/tests/suite/rmcp_client.rs`
vérifie un aperçu inférieur ou égal à 4 Kio, la découverte d’un outil et
son appel. Le transport du test utilise les événements de recherche
propres à Responses. Argentic doit mesurer un chemin qui fonctionne
aussi avec Messages et Chat Completions.

Le test `refreshed_catalog_follows_reused_client_without_mutating_old_bindings`
dans `codex-rs/codex-mcp/src/connection_manager_tests.rs` garde l’ancien
catalogue comme preuve de ce qui a été montré, refuse l’appel d’un outil
supprimé avant sa préparation et garde utilisable le serveur indépendant.
Le scénario porte sur le catalogue Codex Apps. Pour les serveurs ordinaires,
`refresh_notified_catalog` dans `codex-rs/codex-mcp/src/connection_manager.rs`
relit le catalogue à la suite d’une notification lorsque l’option est active.
Le mode par défaut d’Argentic capture le catalogue dans `Tools::prepare`
et le réutilise pendant le travail. Le mode optionnel `deferMcpTools`
présente `mcp_search`, puis affiche jusqu’à quatre outils avec leur schéma
complet et une description de 768 octets au maximum. La sélection est
propre au travail. Une nouvelle recherche remplace la sélection.

Avant un appel en mode différé, le harnais vérifie la permission, relit
le catalogue du serveur et compare la définition complète à celle qui a
été sélectionnée. Un outil retiré ou modifié est écarté de la requête
suivante. La recherche filtre les outils avec les permissions capturées
et les permissions en vigueur. L’envoi conserve le contrôle de permission
et, si nécessaire, l’approbation humaine existante. Avant la correction,
le scénario `deferred_mcp_approval_refuses_a_schema_changed_while_waiting`
a reçu un appel amont après une modification du schéma pendant la demande
d’approbation. `Bridge::call` utilisait le résultat de la lecture faite
avant l’attente. Le broker fait désormais relire la définition après
l’accord et avant de prendre ses verrous de livraison. Un changement
écarte la sélection, clôt la réponse humaine sans envoi et exige une
nouvelle approbation pour un nouvel appel. La lecture du schéma et l’envoi
restent deux opérations MCP distinctes. Le serveur peut modifier sa
définition entre ces opérations.

Sur Linux ARM64, les 78 tests ciblant MCP passent avec cette relecture.
Le corpus synthétique mesure 1,91 s et 71 236 Kio de RSS au maximum pour
le scénario qui exige un nouvel accord, puis 1,05 s et 69 708 Kio pour
le scénario qui déclenche Stop pendant une relecture sans réponse. Dans
ce dernier, le test impose une fin physique en moins de quatre secondes
après la demande d’arrêt.

Le gros catalogue de référence contient trois descriptions de 300 000
octets. Le scénario utilise Chat Completions simulé, le même plan et le
même appel `second/check` dans les deux modes. Tous les corps JSON sont
resérialisés au point de réception. Un seul appel MCP atteint le bon
serveur dans chaque mode.

| Mesure | Catalogue complet | Catalogue différé |
| --- | ---: | ---: |
| Octets du tableau d’outils sur la requête qui précède l’appel | 903 942 | 4 809 |
| Octets de JSON fournisseur cumulés, préparation et soumission comprises | 1 820 565 | 28 589 |
| Requêtes fournisseur | 4 | 5 |
| Lectures de catalogue MCP | 3 | 5 |
| Durée du scénario avec GNU `time`, Linux ARM64 | 1,47 s | 1,36 s |
| RSS au maximum sur le même runner | 78 088 Kio | 72 712 Kio |

La baisse de 98,4 % concerne ce catalogue dominé par les descriptions.
Les lectures MCP supplémentaires et le tour de recherche coûtent des
allers-retours. Les schémas volumineux sélectionnés comptent toujours
dans le contexte. La durée et la mémoire proviennent d’une exécution
par mode et incluent l’ouverture de l’hôte et le serveur simulé. Le mode
reste optionnel. Les tests de parcours couvrent également Messages et
Responses ainsi que le retrait, le changement de schéma, la révocation
et le passage à l’approbation humaine. Il reste à mesurer la sélection,
les jetons et le cache de prompt avec des modèles réels.

Sur Linux ARM64, 76 tests MCP et 72 tests de boucle et de transport ont
passé. `fmt` et Clippy ont passé pour les deux crates. Le corpus a exécuté
séparément la mesure de boucle ignorée par la suite ordinaire.

## Pause et état des sessions MCP

`PauseRun` s’appuie sur les travaux physiquement admis. Le superviseur
calcule au démarrage une capacité commune pour les exécuteurs du run.
Argentic déclare cette capacité indisponible dès qu’un de ses agents
sélectionne un serveur MCP. La décision actuelle et les preuves utiles
pour la revoir dépendent de l’état observé.

| État | Décision actuelle et preuve |
| --- | --- |
| Aucun travail physique admis | Le contrôleur accepte la pause à cet égard et diffère les nouvelles admissions. Le chemin figure dans `agsdl_host_operator030.rs`. |
| Découverte ou lecture de catalogue en cours | Pause refusée pour un agent admis. `deferred_mcp_stop_cancels_the_listing_after_approval` permet de vérifier que Stop peut annuler une lecture suspendue avant tout appel. La conservation de la session sur pause reste à démontrer. |
| Connexion ouverte au repos | Pause refusée par la capacité commune. Vérifier la fermeture ou la conservation du canal, puis sa requalification après reprise. |
| Attente d’un accord MCP | Pause refusée. Une future prise en charge devra vérifier le retrait de la demande en attente et l’ouverture d’une nouvelle demande après reprise. |
| Appel stdio déjà livré | Pause refusée. Le test `confined_stdio_mcp_lists_and_calls_a_tool_then_joins_on_stop` vérifie la fermeture du processus sur Stop. Une reprise demande une preuve sur les effets déjà engagés. |
| Appel distant transmis dont l’issue reste incertaine | Pause refusée. `agent_mcp_uses_per_tool_rules_and_joins_after_stop` vérifie la remontée de `MCP_TERMINATION_UNCERTAIN`. `restart_fences_an_unconfirmed_remote_mcp_effect` vérifie le refus de reprise après disparition de l’hôte. |

## Frontière de reprise

`next_effect030` refuse les effets dont le propriétaire a disparu, ainsi
que les travaux admis sans propriétaire connu. `interrupt_previous_runs030`
révoque les propriétaires au redémarrage. Conserver cette règle lors de
l’ajout d’un point de reprise. Réutiliser un historique ne doit jamais
réactiver l’ancien run ni ses demandes en attente.

Le rapport du harnais arrive avant l’enregistrement par le moteur de la
fin du travail. Le retour du fournisseur et la fin des workers sont donc
insuffisants pour rendre un point de reprise admissible. Le stockage doit
associer le contexte au run source, à l’instance, au travail et à la preuve
durable de sa fin. Au redémarrage, la sélection doit ignorer un point
écrit avant un crash si cette preuve manque. Une nouvelle activation doit
passer par l’admission normale avec ses propres permissions.

Pour un travail terminé normalement, `finish_joined_agent030` puis
`accepted_terminal030` fournissent la frontière à vérifier. Le chemin
Stop règle la fin physique par une transaction distincte. Un démarrage
ultérieur doit sélectionner la session par une référence explicite
à son run source et vérifier l’identité du projet et de l’agent. Le
réducteur réserve l’identifiant d’instance au run et une instance
`new` ne partage jamais son historique.

L’hôte autonome peut maintenant enregistrer un historique candidat dans
SQLite, lié à l’admission du travail et à son propriétaire. Le test tue
le processus après la fin du premier travail et pendant le second. Il
vérifie que seul le premier historique subsiste à la réouverture et
qu’un démarrage ordinaire reste indépendant. La lecture explicite vérifie
le résultat accepté et sa preuve de fin physique. Elle refuse un point
ancien pour la même instance ou issu d’un run dont un travail physique
reste sans preuve de fin.

L’API Rust `Host::start_with_argentic_session_checkpoint` associe la
référence au reçu Start. Une répétition avec la même référence renvoie ce
reçu. Modifier ou omettre la référence pour la même demande provoque un
conflit. Le point doit appartenir à la même révision, à la même portée de
travail et à la même configuration de permissions et de fournisseur.
L’hôte crée un run avec sa propre identité et charge la conversation au
premier travail qui correspond à l’agent et au sélecteur d’instance. Les
instructions système, les permissions et les approbations sont celles de
la nouvelle admission. Le run suit les routes de son entrée actuelle.
Si aucune activation ne correspond, aucun travail ne reçoit l’historique.

Le stockage exige une fin du harnais, des workers joints et une fermeture
confirmée des outils, ainsi qu’une chaîne de travaux terminés avec des
points de reprise précédents pour la même instance. Une publication
partielle signalée ou une annulation dans cette chaîne empêche le stockage
d’un prochain point pour l’instance. La continuité en mémoire suit les
règles du run courant. Les vérifications ci-dessous couvrent une
coupure après une écriture locale et une coupure sans réponse d’un
serveur MCP distant.

Codex, révision `8727186a0a`, lie aussi certaines sessions CLI à leur
compte ou espace ChatGPT dans
`codex-rs/app-server/src/request_processors/thread_resume_account.rs`.
Le test `thread_resume_account_check` de
`codex-rs/app-server/tests/suite/v2/thread_resume_account_tests.rs` couvre
un changement d’espace et un compte identique. Ce contrôle est réservé
aux sessions étiquetées et à l’authentification ChatGPT.

OpenCode, révision `dc390b6a040e`, distingue aussi le résultat durable
de sa livraison. Dans
`packages/core/src/session/execution/restart.ts`, la récupération
livre un rapport de sous-agent déjà enregistré sans relancer le
sous-agent. Le test `replays the report committed before a crash without running the child again`
dans `packages/core/test/subagent-idle-e2e.test.ts` interrompt la
livraison, vérifie la persistance du rapport et exécute deux passes de
récupération. Le parent reçoit un seul rapport et le modèle du
sous-agent ne reçoit qu’une requête. Ce test injecte une panne de
livraison. Le cas Argentic ci-dessous tue le processus et vérifie
l’éligibilité d’un contexte lors d’un nouveau Start explicite.

Dans Argentic, la configuration retenait le nom de la variable
d’environnement et acceptait la reprise après modification de sa valeur.
Le harnais vérifie désormais la clé réellement utilisée par le client
avant de reconstruire les messages. SQLite conserve un HMAC par point
de reprise. La clé de signature vit dans `argentic-checkpoint.key`, dans
le répertoire privé de l’hôte. Une sauvegarde qui doit permettre la
reprise des sessions authentifiées doit conserver ce fichier avec SQLite.
Une rotation bloque la reprise même si les deux clés appartiennent au
même compte, car les fournisseurs pris en charge ne donnent pas ici de
preuve commune d’identité. Les anciens enregistrements restent lisibles
via l’API native et sont refusés à la reprise.

## Vérification de la reprise

Sur Linux ARM64, 79 tests de l’hôte passent hors shell, dont la reprise
après réouverture, l’isolation des instances nommées, les demandes Start
répétées, le refus après interruption d’un travail et la réapprobation
d’une écriture identique. Le test
`restart_checks_the_provider_credential_before_sending_history` change
l’environnement entre processus et vérifie que le fournisseur simulé ne
reçoit aucune requête après rotation. La clé d’origine permet la reprise.

Le corpus synthétique sur Linux ARM64 a mesuré 3 912 octets de JSON pour
la requête initiale et 4 286 octets pour la reprise avec la même clé. Le
scénario complet, qui lance quatre processus de test, a pris 2,74 s, avec
65 464 Kio de RSS au maximum selon GNU `time`. Le scénario de redémarrage
après interruption a pris 2,53 s et 67 232 Kio. Les temps incluent
l’ouverture de l’hôte et le serveur simulé. Les octets viennent du JSON
resérialisé au point de réception. Aucun modèle réel n’a produit de
mesure de jetons pour ces scénarios.

Le test `restart_uses_only_a_durably_accepted_argentic_checkpoint`,
dans [argentic_tests.rs](../crates/argentic-runtime/src/standalone/tests/argentic_tests.rs),
fait écrire un fichier par un agent continu puis tue le processus de
l’hôte à deux frontières du contrôleur. Dans les deux cas, SQLite
contient la conversation et l’écriture est visible. Au point
`work.join.evaluated`, la transaction qui accepte le `WorkResult` n’a
pas été validée. La lecture et le Start avec ce point échouent avec
`ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE`. Un Start ordinaire lance
une conversation neuve. Au point `supervisor.retirement`, SQLite
contient le résultat accepté avec preuve de jonction. Le Start
explicite restaure la paire appel-résultat et le résultat soumis.
Dans les deux cas, une modification du fichier après le crash survit
au redémarrage et à la fin du nouveau run.

Sur Linux ARM64, trois répétitions des deux coupures ont pris 3,29 s,
3,23 s et 3,43 s, avec un pic RSS de 64 900 Kio selon GNU `time`.
Les volumes JSON étaient identiques sur les trois répétitions.

| Coupure | Requête avant écriture | Après écriture | Après redémarrage | Reprise du contexte |
| --- | ---: | ---: | ---: | --- |
| Avant acceptation | 4 235 octets | 4 558 octets | 4 235 octets | Refusée |
| Après acceptation | 4 235 octets | 4 558 octets | 4 937 octets | Autorisée |

Le [corpus local](../scripts/evaluate-harness.py) inclut ce scénario.
La commande suivante l’exécute seul sur Linux ARM64 avec Rust 1.97.1.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml \
  --offline --locked --lib restart_uses_only_a_durably_accepted_argentic_checkpoint -- --nocapture
```

Les 85 tests de l’hôte autonome filtrés hors shell passent via Cargo.
Clippy passe sur toutes les cibles du runtime avec `-D warnings`.

Cette vérification couvre la mort de l’hôte et un effet local terminé.
La perte d’alimentation reste à vérifier.

### Appel MCP distant sans réponse

Le test `restart_fences_an_unconfirmed_remote_mcp_effect` termine une
première activation, puis autorise un appel MCP dans la même instance.
Il tue l’hôte soit au point `mcp.dispatch.before`, soit après que le
pair HTTP simulé a compté l’appel et retenu sa réponse. Le pair compte
respectivement zéro et un appel, avant et après réouverture. Dans les
deux cas, le run est interrompu, la projection indique
`terminationUncertain` et le Start explicite depuis le point précédent
est refusé. L’hôte ne démarre aucun run supplémentaire et le secret
MCP de test est absent de la base.

**Écart majeur avant correction.** Les deux coupures donnaient le même
état public.
Dans `transport/agsdl_raw.rs`, `HttpDelivery::handoff` distingue la
remise du corps à la couche HTTP dans le processus. Cette information
alimente le drapeau `tool_in_flight` et disparaît avec le processus.
`agsdl_host_projection030.rs` déduit l’incertitude de la
présence d’une activation physique lors de l’interruption. Le journal
permettait de refuser une reprise risquée, mais laissait l’opérateur
sans preuve locale pour distinguer l’absence d’envoi d’un effet
potentiellement appliqué. Un nouvel appel dans un Start indépendant
reste une nouvelle action autorisée selon sa politique.

Sur Linux ARM64, trois répétitions des deux coupures sur `4eac2fa`
ont pris 3,62 s, 3,05 s et 3,06 s, avec un pic RSS de 66 700 Kio
selon GNU `time`.
Avant chaque coupure, le fournisseur simulé a reçu deux requêtes de
4 027 et 4 600 octets de JSON.
Le [corpus local](../scripts/evaluate-harness.py) inclut ce scénario.
Pour l’exécuter seul, sélectionner
`restart_fences_an_unconfirmed_remote_mcp_effect` dans la commande
Cargo de la section précédente. Les 79 tests du runtime filtrés par
`mcp`, `fmt` et Clippy passent sur ce runner.

Le runtime conserve désormais une intention d’envoi MCP HTTP dans
SQLite, après l’autorisation finale et avant que le corps puisse partir.
L’écriture partage le délai de transmission. Un refus de SQLite arrête
l’envoi avant tout appel distant. Une réponse terminale corrélée solde
l’intention. La lecture native
`standalone::Host::read_agent_mcp_http_intents` exige la source du run
et renvoie les identifiants locaux de l’activation et de la tentative.
Les paramètres, les jetons et les réponses du serveur restent absents
de ce journal. Un point de reprise reste inéligible tant que son
instance contient une intention sans issue confirmée.

Dans `7ad3ebc`, le test distingue trois coupures. Avant la validation de l’intention,
le serveur et le journal indiquent zéro tentative. Après la validation
et avant la remise à HTTP, le journal indique une intention et le
serveur n’a rien reçu. Après réception côté serveur, une intention reste
présente et le serveur compte un appel. Le run reste interrompu et la
reprise est refusée dans les trois cas. Une intention persistée signale
une transmission possible. Confirmer l’effet exige une preuve du pair
MCP. Une base créée par un runtime antérieur peut ne conserver aucune
preuve de ses anciens appels.

Sur le même runner, les trois coupures ont pris 4,18 s, 4,13 s et
4,22 s sur trois répétitions, avec un pic RSS de 67 072 Kio. Les
requêtes du fournisseur sont restées à 4 027 et 4 600 octets de JSON
par coupure. Le scénario contient une coupure de plus que celui de
`4eac2fa`, ce qui empêche d’attribuer l’écart de durée à SQLite.
Dans `agent_mcp_uses_per_tool_rules_and_joins_after_stop`, un trigger
SQLite rejette l’insertion. Le pair reçoit zéro appel pendant cet
échec. Après retrait du trigger, un nouvel appel reçoit une réponse
et l’API native confirme que l’intention a été soldée.
`restart_uses_only_a_durably_accepted_argentic_checkpoint` vérifie
aussi qu’une intention encore présente rend inéligible un point déjà
accepté. Les 79 tests MCP et les 86 tests de l’hôte autonome hors
shell passent sur Linux ARM64. Les deux sélections se recouvrent.

OpenCode, révision `dc390b6a040e`, exploite le nom et l’identifiant
des outils enregistrés dans
`packages/core/src/session/runner/llm.ts`, dans `settleStaleToolCalls`.
Le test `durably fails local tools left running by a prior process before continuing`
dans `packages/core/test/session-runner.test.ts` enregistre un appel
local inachevé et vérifie que le runner enregistre une erreur
d’interruption avant le prochain tour. Cette preuve porte sur la
transition locale et ne prouve pas l’issue d’un appel HTTP distant.

## Pannes de stockage SQLite

L’ajout de la table des intentions MCP et sa première insertion
partagent une transaction dans `Bridge::record_http_intent`. Le
scénario `schema` de `restart_fences_an_unconfirmed_remote_mcp_effect`
tue l’hôte après le DDL et avant l’insertion. À la réouverture, il
vérifie l’absence de la table incomplète et de tout appel au pair.
Le point de reprise déjà écrit existe toujours et le run interrompu
reste inéligible à la reprise.

`sqlite_full_refuses_first_mcp_dispatch_and_preserves_prior_work` fixe
`max_page_count` sur toutes les connexions du pool, après avoir supprimé
les pages libres d’une base de test dédiée. Le DDL de production
renvoie le code SQLite 13, `SQLITE_FULL`. Dans le même état, un agent
tente son premier appel MCP. Le fournisseur reçoit un retour d’erreur,
le serveur MCP reçoit zéro appel et la table reste absente. Une fois
le quota relevé, l’hôte termine le run et se ferme. Après réouverture,
`PRAGMA quick_check` renvoie `ok`, le point de reprise d’un run
antérieur garde exactement le même contenu et un nouvel appel MCP
aboutit une fois. Le test utilise un quota SQLite sur une base
temporaire. L’épuisement du volume, les erreurs de synchronisation
du fichier et les migrations du stockage embarqué Macro restent à
vérifier séparément.

Sur Linux ARM64, trois répétitions sous quota ont duré 2,92 s, 3,10 s
et 2,84 s. Le pic RSS observé est de 69 628 Kio. Le quota était de
131 pages. Les requêtes avant et après le refus contenaient 4 037 et
4 326 octets de JSON. Le code 13 vient de la sonde SQL du test. Le
message d’erreur transmis au modèle reste générique. Il faudra un
diagnostic d’hôte distinct pour attribuer ce retour à un défaut
d’écriture à partir des traces de production.

Le corpus des quatre coupures a duré 6,19 s, 7,50 s et 6,16 s,
avec un pic RSS de 66 676 Kio. Les volumes avant chaque coupure
étaient de 4 027 et 4 600 octets de JSON. Ces durées incluent
quatre cycles d’arrêt forcé et de réouverture par répétition.

Les deux scénarios figurent dans `scripts/evaluate-harness.py`. Pour
les exécuter seuls, sélectionner
`sqlite_full_refuses_first_mcp_dispatch_and_preserves_prior_work` ou
`restart_fences_an_unconfirmed_remote_mcp_effect` dans la commande
Cargo de la section de reprise. Les 80 tests MCP, les trois tests
SQLite, `fmt` et Clippy passent sur Linux ARM64.

Pi, révision `e23f1932cad1`, marque la version avant de migrer les
lignes par lots dans `packages/chord/src/store/table-migration.ts`.
Le test `resume an archive exported during a migration: rows already stamped are not patched again`
dans `packages/chord/test/store/import-migration.test.ts` importe
une archive contenant deux versions de lignes et vérifie que le
traitement ne s’applique qu’à l’ancienne. La comparaison porte sur
la reprise d’une évolution de schéma. Argentic vérifie ici une seule
transaction de DDL, sans transformation de lignes par lots.

## Publications partielles sous saturation

Le test `stop_delivers_partial_publication_to_the_host` provoque deux
échecs d’écriture en fin de patch. Chaque patch publie son premier
fichier, puis le système refuse le second dans un répertoire en lecture
seule. Le canal à une place contient déjà le premier rapport quand le
deuxième run atteint le verdict `cancelled`. Seul le premier rapport
arrive au consommateur. Sur `b48d398`, le lecteur de diagnostics perd
la preuve du deuxième échec après réouverture.

Dans `aff1aee`, après la fin des workers, l’adaptateur conserve une ligne
dans la base privée par activation qui a connu un échec. Le résumé du deuxième run
enregistre une publication en échec, un changement appliqué et deux
changements prévus. La lecture vérifie l’identité de la source, du run
et de l’activation. Les chemins,
les contenus et le texte du fournisseur restent hors de ce stockage.
Les compteurs incluent les échecs dont le détail dépasse le budget du
rapport. L’insertion et la création du schéma optionnel se font dans une
transaction. Le validateur accepte aussi le schéma antérieur.

Dans cette version, une panne avant la collecte du résumé peut laisser
une publication sans preuve. Le journal de publication ci-dessous couvre
cette fenêtre au niveau du processus.

Codex `8727186a0a0e` vérifie le changement partiel dans
`codex-rs/apply-patch/tests/fixtures/scenarios/015_failure_after_partial_success_leaves_changes`.
Le test `test_apply_patch_scenarios` dans
`codex-rs/apply-patch/tests/suite/scenarios.rs` compare le contenu réel du
workspace à l’état attendu. Ce test porte sur l’outil de patch. Le
scénario Argentic couvre aussi Stop, le consommateur saturé et la
réouverture de la base.

Les mesures utilisent Rust 1.97.1, Linux ARM64, un processus non
privilégié et un fournisseur simulé. Le délai de Stop inclut la fin du
superviseur. Les percentiles sont calculés au rang arrondi vers le
haut sur trois répétitions, avec le pic RSS mesuré par GNU time. La
variante du test sur `b48d398` tente de lire directement SQLite après
réouverture et relève l’absence de la table.

| Révision | Résumés retrouvés après réouverture | Stop p50 / p95 | Durée du scénario | Pic RSS |
| --- | ---: | ---: | ---: | ---: |
| `b48d398` | 0 / 3 | 244 / 273 ms | 1,51 à 1,58 s | 68 960 à 69 972 Kio |
| Correction | 3 / 3 | 253 / 279 ms | 1,49 à 1,55 s | 64 124 à 65 200 Kio |

Le [corpus local](../scripts/evaluate-harness.py) inclut ce scénario. La
régression exige une écriture confirmée sur deux, la fin du superviseur
dans le délai de test et la récupération du résumé de la bonne
activation. Les mesures de latence caractérisent ce runner.
Les quatre tests ciblés du runtime et les quatre tests de mutation et
de rapports du harnais passent. Le runner Bubblewrap confirme le
scénario de saturation, les 14 tests shell du runtime et les 24 tests
de `workspace_tools`.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib \
  stop_delivers_partial_publication_to_the_host -- --nocapture
```

## Coupure pendant la publication du workspace

Le harnais planifie les changements et valide les permissions avant de
publier. Le worker inscrit l’intention dans SQLite avec `synchronous=FULL`
avant le premier effet. Les outils de fichiers natifs et la publication du
workspace par le shell utilisent cette frontière. L’intention contient les
identifiants de corrélation et le nombre de changements prévus. La
confirmation retire l’intention et ajoute les compteurs d’un éventuel
échec dans la même transaction. Le canal en mémoire continue de livrer les
détails disponibles après la fin physique.

Le journal refuse une nouvelle publication pour la même instance si une
intention reste ouverte. La préparation et la lecture d’un point de
reprise vérifient également ce registre. Une absence de confirmation
reste compatible avec zéro changement, un état partiel ou une application
intégrale. L’hôte expose ce constat via
`read_argentic_publication_intents`. L’hôte ne rejoue aucune intention au
redémarrage. Chaque transaction du worker dispose d’un budget d’attente
d’une seconde. En cas d’échec, la trace utilise les identifiants natifs
et les compteurs connus.

`restart_fences_an_unconfirmed_workspace_publication` lance un vrai
sous-processus avec un fournisseur simulé. Le parent le tue au point de
coupure, rouvre la base et examine les deux fichiers et le journal. Le
test essaie de reprendre le point enregistré avant le patch et exige un
refus. `publication_journal_errors_fence_workspace_writes` vise séparément
les erreurs SQLite à l’ouverture et à la clôture de l’intention. Cette
régression exige zéro fichier quand l’ouverture échoue et vérifie que
l’intention non clôturée empêche une nouvelle écriture dans l’activation
suivante de la même instance. Le test shell retient le worker juste après
la confirmation de l’intention. Les deux fichiers à publier sont encore
absents à cette frontière.

| Coupure | Fichiers appliqués sur deux | Intentions retrouvées | Reprise du point précédent |
| --- | ---: | ---: | --- |
| Avant l’intention | 0 | 0 | Refusée |
| Après l’intention | 0 | 1 | Refusée |
| Entre les deux écritures | 1 | 1 | Refusée |
| Après confirmation | 2 | 0 | Refusée |

Sur Linux ARM64 avec Rust 1.97.1, le fournisseur simulé reçoit 4 219
octets pour la première activation et 4 787 pour l’activation du patch
à chacun des quatre points. Les trois répétitions du corpus reproduisent
les quatre résultats en 5,69 à 5,87 s, avec un pic RSS de 64 568 à 64 960 Kio.
Chaque barrière est attendue au plus 15 secondes. Le scénario concurrent
à graine 41 livre encore six écritures et huit arrêts physiques, avec
89 842 octets fournisseur et des délais Stop p50/p95 de 1 015/4 225 ms
sur cette exécution.

Les six tests ciblés du runtime et les quatre tests de mutation et de
rapports du harnais passent. Bubblewrap vérifie les 14 tests shell du
runtime, la saturation du canal de rapports et les 24 tests d’outils.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib \
  -- restart_fences_an_unconfirmed_workspace_publication \
  publication_journal_errors_fence_workspace_writes --nocapture --test-threads=1
```

OpenCode `dc390b6a040e` propose une restauration explicite des fichiers
dans `packages/core/src/session/revert.ts`. Le test `restores the other
files when removing one path fails` dans `packages/core/test/snapshot.test.ts`
vérifie la restauration d’un fichier éligible malgré une suppression
impossible. Ce scénario vérifie la restauration à partir d’un instantané
Git. La coupure de processus et la présence d’une intention ouverte sont
les critères du test Argentic.

### Synchronisation du répertoire avant confirmation

Sur `5b1b987`, la trace du scénario de coupure montre trois `fsync`
de fichiers temporaires suivis de `linkat` et `unlinkat`. Aucun des trois
changements ne synchronise le répertoire du workspace avant la clôture
du journal. Après une coupure d’alimentation, le contenu et l’entrée
de répertoire peuvent donc avoir des états de persistance différents.

Sur Unix, le worker ouvre un descripteur synchronisable depuis le
répertoire parent déjà validé. Il synchronise ce répertoire après
la création, le remplacement ou la suppression, puis confirme le
résultat dans SQLite. Si l’ouverture du descripteur échoue, l’opération
s’arrête avant l’écriture. Une erreur de synchronisation après l’effet
laisse l’intention ouverte et interrompt le reste du patch. Les compteurs
du rapport décrivent alors les changements visibles au moment de l’erreur.

`directory_sync_failure_keeps_publication_intent_open` injecte `EIO`
sur la synchronisation du répertoire pour chacun des trois types de
changement. Le test vérifie l’effet visible, l’intention toujours ouverte
et le second fichier intact. Il fait partie du corpus local.

```sh
strace -qq -f -yy -e trace=fsync,fdatasync,linkat,renameat,unlinkat \
  -o /tmp/argentic-publication-sync.log "$runtime_test_bin" --exact \
  standalone::tests::argentic_tests::restart_fences_an_unconfirmed_workspace_publication
```

Après la correction, la trace observe un `fsync` du parent après chacune
des trois créations. Les trois répétitions des quatre coupures donnent
les mêmes états en 5,35 à 5,55 s et 64 364 à 64 896 Kio de RSS au pic.
Le scénario concurrent à graine 41 livre six écritures et huit arrêts
physiques en 9,66 s. Les délais de Stop p50/p95 sont de 880/3 796 ms
sur cette exécution. Le scénario de coupure et celui de charge conservent
leurs volumes fournisseur. Les neuf tests ciblés, les 39 tests sous
Bubblewrap, `fmt` et Clippy passent.

Les mesures portent sur Linux ARM64 et ext4. Une coupure d’alimentation
en machine virtuelle avec un disque jetable reste à vérifier. Le runner
dispose de QEMU, mais la session n’a pas accès à `/dev/kvm` ni à l’image
du noyau dans `/boot`. La synchronisation sur macOS reste à vérifier
sur un runner natif. Windows conserve sa procédure de publication et
demande une solution de synchronisation propre à sa plateforme. Les
effets réseau et les autres effets externes du shell relèvent de leurs
propres garanties.

## Empreinte durable des sessions longues

**Coût majeur confirmé.** Dans `69d2505`, `stage_checkpoint` conserve
le JSON entier de la conversation à chaque activation terminée. La
lecture choisit déjà la dernière activation démarrée dans l’instance.
Le plafond d’une ligne laisse s’accumuler les copies précédentes. Tant
que l’historique grandit régulièrement, leur somme augmente comme le
carré du nombre d’activations. Même après compaction de l’historique,
chaque copie ajoute de l’espace à la base.

`long_session_retains_only_its_latest_checkpoint_payload` exécute
seize activations en série dans une instance partagée. Le fournisseur
simulé soumet un résultat de 8 Kio environ à chaque activation.
Sur la base `69d2505`, la régression échoue sur le nombre de
conversations stockées. Elle mesure 16 copies pour un total de
2 167 288 octets, dont 262 388 pour la dernière. La base alloue
3 555 pages, dont 361 libres. Les requêtes du fournisseur totalisent
2 099 994 octets de JSON.

La transaction de staging retient désormais le contenu du dernier point
de l’instance et vide les anciennes copies quand l’insertion réussit.
Le contrôleur désigne la dernière activation démarrée. Les lignes
précédentes conservent leurs identifiants et permettent de vérifier
qu’aucun point n’a manqué dans la chaîne. La mise à jour réutilise le
schéma existant et intervient à l’écriture d’un nouveau point dans
l’instance. Les pages libérées sont réutilisables par SQLite. Le coût
des lignes de preuve et des autres journaux dépend toujours du nombre
d’activations.

Sur le même scénario, SQLite conserve 262 388 octets de conversation,
soit 87,9 % de moins. La base alloue 3 096 pages, dont 361 libres.
Le fournisseur reçoit les mêmes 2 099 994 octets de JSON. Après
réouverture, l’API native retrouve le premier et le dernier résultat
dans la conversation restaurée et refuse le premier point devenu
inactif. Le [corpus local](../scripts/evaluate-harness.py) inclut
ce cas. Pour l’exécuter seul, sélectionner
`long_session_retains_only_its_latest_checkpoint_payload` dans la
commande Cargo de la section de reprise.

Sur Linux ARM64, la mesure finale dure 29,69 s avec un pic RSS de
112 552 Kio. Les 88 tests de l’hôte autonome hors shell, `fmt` et
Clippy passent. Le plafond de stockage est vérifié par le nombre de
copies et leur taille, indépendamment du temps d’exécution.

Dans Codex, révision `8727186a0a0e`, `rollout/src/recorder.rs`
ajoute les enregistrements à un journal JSONL. Le test
`append_rollout_item_to_path_assigns_next_paginated_ordinal` dans
`rollout/src/recorder_tests.rs` vérifie la continuité d’ordonnancement
après l’ajout. `append_rollout_item_materializes_compressed_rollout`
dans `rollout/src/compression_tests.rs` vérifie la relecture des éléments
après un ajout sur un journal compressé. Codex garde un historique
rejouable par événements. Le point Argentic a un seul état relisible
par instance et conserve ses preuves dans le journal du moteur.

## Plafond des messages transmis

Au démarrage, `prune_start_history` ramène l’historique chargé dans
la limite de 32 Mio en retirant des échanges anciens par blocs.
Quand la fenêtre du modèle est configurée, `Instance::request`
réserve aussi la sortie minimale avant d’ouvrir le flux. Le test
`starting_work_prunes_complete_old_exchanges_to_make_room_for_the_mission`
vérifie la conservation de la mission et des paires appel-résultat.

**Dépassement confirmé sur `82e1a8a`.** Le contrôle de 32 Mio portait
sur l’historique avant l’ajout du plan, des extensions de requête et du
pilotage. `history_limit_includes_admitted_steering_before_delivery`
utilise un modèle sans fenêtre configurée et une instruction de
pilotage avec référence. Le fournisseur simulé recevait deux listes
de messages, estimées à 33 550 428 et 33 558 716 octets. La deuxième
dépassait le plafond de 33 554 432 octets.

Le runtime vérifie désormais la liste complète avant chaque requête
principale de l’agent.
Dans le scénario, il transmet la première requête, refuse la seconde
avec `HistoryLimit` et ne confirme pas la livraison du pilotage.
La mesure utilise le compteur des messages du harnais. Elle ne
comprend pas l’encodage JSON ni les définitions d’outils sur le fil.

Sur Linux ARM64, trois répétitions du cas synthétique ont duré
0,06 s, 0,05 s et 0,05 s, avec un pic RSS de 80 120 Kio. Les
40 tests de la boucle, les 19 tests des protocoles fournisseur
et les 88 tests de l’hôte autonome hors shell passent.
`fmt` et Clippy passent pour le harnais. Le
[corpus local](../scripts/evaluate-harness.py) inclut cette régression.

```sh
cargo +1.97.1 test --manifest-path crates/argentic-harness/Cargo.toml \
  --offline --locked --test engine history_limit_includes_admitted_steering_before_delivery -- --nocapture
```

OpenCode, révision `dc390b6a040e`, estime le contexte après
préparation des instructions, des messages et des outils dans
`packages/core/src/session/compaction.ts`. Le test
`auto compaction estimates current content against the buffered prompt ceiling`
dans `packages/core/test/session-compaction.test.ts` vérifie les
seuils autour de la fenêtre d’entrée et la réserve de sortie. Il
porte sur un seuil de déclenchement de compaction. Le cas Argentic
exerce un refus avant transport avec une fenêtre de modèle inconnue.

## Données de référence de la mission en cours

**Perte de données confirmée sur `fffa7a9`.** Le runtime ajoutait
les références AgSDL et la mission en deux messages utilisateur
successifs. Le harnais protégeait seulement le dernier message.
À mesure des échanges, `older_ranges` pouvait classer la référence
de l’activation en cours parmi les messages anciens.

`resumed_work_keeps_its_current_reference_during_compaction` termine
un run, rouvre l’hôte et reprend son point avec une ressource AgSDL
différente dans l’entrée. Le fournisseur reçoit d’abord la référence
actuelle. Après deux réponses synthétiques, le test sur la base
observe deux demandes de résumé. L’une contient la référence actuelle
et la requête principale suivante omet la référence d’origine.
Les requêtes principales avant et après compaction mesurent
10 603 et 18 521 octets de JSON.

Le runtime marque désormais la mission et sa référence comme un bloc
à conserver. Le harnais retire ou résume uniquement les plages
extérieures à ce bloc. Le test d’intégration vérifie le contenu et le
rôle exacts des deux messages après compaction et la présence du
dernier échange. `starting_work_rejects_an_oversized_current_reference`
exerce la limite dure et vérifie que le fournisseur ne reçoit aucun
message quand la mission et sa référence sont trop grandes.

Sur Linux ARM64, trois répétitions ont duré 2,16 s, 2,19 s et 2,08 s,
avec un pic RSS de 67 176 Kio. Les deux appels de résumé portent
sur des échanges antérieurs. Les requêtes principales avant et
après compaction mesurent 10 603 et 24 689 octets. L’augmentation
correspond à la conservation des données courantes. Les deux cas
figurent dans le [corpus local](../scripts/evaluate-harness.py).

Les 41 tests de la boucle, les 19 tests fournisseur et les 89 tests
de l’hôte autonome hors shell passent. Le test `content_reader`
avec `ARGENTIC_REQUIRE_NATIVE_READER=1` vérifie la lecture confinée
des ressources et la conservation des instructions de skill.
`fmt` et Clippy passent pour les deux crates.

```sh
cargo +1.97.1 test --manifest-path crates/argentic-runtime/Cargo.toml \
  --offline --locked --lib resumed_work_keeps_its_current_reference_during_compaction -- --nocapture
```

OpenCode, révision `dc390b6a040e`, calcule une plage récente à
garder dans `splitConversation` et `recentStart` de
`packages/core/src/session/compaction.ts`. Le test
`compaction keeps no tail when the newest message alone exceeds keep`
dans `packages/core/test/session-compaction.test.ts` vérifie le cas
où un seul message dépasse le budget de cette plage. Pour Argentic,
la limite dure s’applique au bloc de mission désigné par l’hôte.

## Progression et arrêt des runs concurrents

`stalled_argentic_streams_leave_other_runs_progressing` bloque huit
flux SSE après leur premier fragment. Le scénario utilise la graine
41 pour calculer l’ordre de lancement et les deux groupes de Stop.
Il lance six Starts pendant les quatre premiers Stop. Les six runs
terminent alors que les quatre autres flux restent ouverts.
Chaque requête ne contient que le marqueur de son run et chaque run
rapide écrit le fichier qui lui est attribué. À la fin, le serveur
simulé a observé la fermeture des huit flux et SQLite conserve huit
preuves de fin physique. L’hôte ne signale plus de run actif.

`AgentOperator030::admit_turn` prend le verrou partagé pour
l’admission. `Instance::request` le relâche après le premier poll
de l’ouverture du flux. Le test vérifie la progression au-delà de
cette frontière. Côté Codex, la révision `8727186a0a0e` réserve la
capacité des sous-agents dans
`codex-rs/core/src/agent/control/residency.rs`. Le test
`residency_slot_reservation_unloads_oldest_idle_v2_agent` dans
`codex-rs/core/src/agent/control/residency_tests.rs` exerce une
limite de deux résidents et vérifie l’éviction d’un agent inactif.
Cette limite est propre à une session. Le scénario Argentic
exerce des runs autonomes partageant un même hôte.

Le délai de Start va de l’appel Rust au reçu. Le délai de Stop inclut
la fin du superviseur et la fermeture du flux côté fournisseur.
La durée de la phase mixte couvre les six fins et les quatre premiers
Stop. Les percentiles sont calculés dans chaque répétition au rang
arrondi vers le haut. Les garanties restent bornées à la charge
injectée. Le scénario ne détermine pas de plafond global de
travaux en vol ni le comportement d’un consommateur de diagnostics
lent.
Sur Linux ARM64, le même test a été exécuté trois fois par révision
avec Rust 1.97.1 et un fournisseur simulé. Le test seul a été appliqué
à une extraction de `21e7f1c`, la base issue de la PR #56. La seconde
série utilise `3cc55ac` avec le même test. Chaque répétition produit
six écritures, huit arrêts physiques et 89 842 octets de JSON côté
fournisseur.

| Révision | Durée du scénario | Start p50 / p95 | Stop p50 / p95 | Phase mixte | Pic RSS |
| --- | ---: | --- | --- | ---: | ---: |
| `21e7f1c` | 13,38 s | 866 / 1 063 ms | 1 293 / 5 090 ms | 8 063 ms | 81 540 Kio |
| `21e7f1c` | 13,68 s | 898 / 1 052 ms | 1 232 / 5 422 ms | 8 497 ms | 82 852 Kio |
| `21e7f1c` | 12,00 s | 894 / 1 041 ms | 861 / 4 924 ms | 7 542 ms | 82 132 Kio |
| `3cc55ac` | 7,59 s | 588 / 720 ms | 666 / 3 042 ms | 4 548 ms | 83 668 Kio |
| `3cc55ac` | 10,06 s | 707 / 859 ms | 975 / 3 875 ms | 6 103 ms | 83 064 Kio |
| `3cc55ac` | 10,21 s | 698 / 843 ms | 1 025 / 4 055 ms | 6 181 ms | 84 240 Kio |

Le débit observé sur la phase mixte passe de 0,71–0,80 à
0,97–1,32 run réussi par seconde. Ces nombres caractérisent ce
runner et cette graine. Le scénario vérifie chaque Start et chaque
Stop avec le délai de test de 15 s. Le [corpus local](../scripts/evaluate-harness.py)
inclut cette vérification.
Les 90 tests de l’hôte autonome hors shell, `fmt` et Clippy passent.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml \
  --offline --locked --lib stalled_argentic_streams_leave_other_runs_progressing -- --nocapture
```

### Admission des rafales de Start

Sur `29d74cc`, `Host::start_with_context` crée une tâche pour chaque
tentative. Le verrou d’admission et la base ordonnent les écritures. Les
tâches qui attendent leur tour restent en mémoire avec les données du
Start. Le verrou ne donne donc aucune limite au nombre de Starts en vol.

L’hôte autonome permet de fixer un plafond avec
`with_max_in_flight_starts`. Il réserve une place avant de créer le
worker. À saturation, `START_BUSY` permet au client de retenter, y
compris pour une demande déjà connue. Le worker garde sa place jusqu’à
la fin de l’attachement et la libère avant d’envoyer la réponse. Cette
durée couvre aussi la relecture après un COMMIT incertain.

Le scénario `start_burst_is_bounded_until_a_detached_start_attaches`
suspend un Start après COMMIT avec une capacité de un. Il abandonne
la réponse, envoie 64 demandes et vérifie que le seul run enregistré
reste celui du premier Start. Après l’attachement, la même demande
récupère le reçu de ce run. L’arrêt et la fermeture terminent ensuite
normalement. Le plafond est optionnel et porte sur les tentatives de
Start.

Sur trois exécutions Linux ARM64, les 64 refus ont pris moins d’une
milliseconde à chaque fois avec un seul run durable. Le processus de
test a terminé en 0,33 à 0,36 s avec un pic RSS de 51 620 à 52 164 Kio.
La régression vérifie les 64 refus en moins de trois secondes. Les
quatre tests ciblés sur Start, les 14 tests shell sous Bubblewrap,
`fmt` et Clippy passent.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml \
  --offline --locked --lib -- start_burst_is_bounded concurrent_start_retry_keeps \
  start_retry_reconciles cancelling_start_before_attachment --test-threads=1 --nocapture
```

### Capacité des runs attachés

Sur `0f46a6c`, une place de Start revient dès que le superviseur est
attaché. Chaque nouveau Start peut donc créer un autre superviseur
pendant que les runs existants attendent une décision. La consommation
de connexions, de tâches et d’état continue de croître sous cette charge.

L’hôte autonome peut fixer un plafond de runs avec
`with_max_active_runs`, avant la première réservation. Une nouvelle
demande reçoit `RUN_CAPACITY` à saturation, avant la première écriture
de son run. La recherche d’un reçu et la préparation de la capture
précèdent ce contrôle. Un Start déjà enregistré reste rejouable et une
réconciliation reprend la réservation initiale, même au plafond. Le
plafond de Starts en vol couvre les ressources de préparation des
demandes concurrentes. Pour la suite du test de charge, mesurer aussi
les activations simultanées d’un même run et le délai des Stop pendant
une rafale de nouvelles demandes.

Après COMMIT, la réservation garde sa place jusqu’à la fin du superviseur.
Un rejet après rollback avéré ou une interruption durable avant
attachement la restitue. Si le superviseur termine en erreur, l’hôte
conserve la place par précaution jusqu’à la réouverture. Ce choix évite
de dépasser le plafond lorsque le Stop d’un MCP reste incertain.
Plusieurs fins incertaines peuvent épuiser la capacité pour la durée
de vie de l’hôte. Réexaminer ce choix si l’hôte peut produire en cours
d’exécution une preuve de fin physique pour ces cas.

Le scénario `run_capacity_holds_through_start_and_releases_at_supervisor_completion`
fixe une capacité de un. Il présente 16 Starts concurrents après le
COMMIT du premier, rejoue son reçu puis déclenche Stop. Il vérifie
encore le refus quand l’état durable est terminal et que le superviseur
n’a pas publié sa fin, puis réessaie la même demande après Stop.
`run_capacity_is_returned_after_start_commit_rolls_back` injecte une
contrainte SQLite différée qui échoue au COMMIT et vérifie que la même
demande peut reprendre la place. Les scénarios de perte du résultat du
COMMIT et de terminaison MCP incertaine vérifient que la place reste
réservée pendant le doute.

Sur cinq essais Linux ARM64 avec une place, les 16 refus prennent
217 à 264 ms au total. Stop prend 122 à 144 ms, avec le dernier essai
d’admission pendant la suspension du superviseur inclus dans la mesure.
Le pic RSS est de 54 756 à 56 032 Kio. Les cinq essais retrouvent un
seul run avant Stop et deux reçus durables après réadmission. Le test
impose les 16 refus et un délai de huit secondes pour tolérer la
variabilité des runners.

Le scénario `stalled_argentic_streams_leave_other_runs_progressing` a
été relancé en alternant les deux binaires sur Linux ARM64, trois fois
par binaire, avec le plafond désactivé. À la graine 41, chaque essai
produit six effets, huit preuves d’arrêt physique et 89 842 octets de
requêtes vers le fournisseur simulé. Le débit porte sur les six runs
qui terminent pendant la phase mixte.

| Révision | Durée | Start p50 / p95 | Stop p50 / p95 | Débit de la phase mixte | Pic RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| `0f46a6c` | 9,28–10,57 s | 722–754 / 893–904 ms | 912–1 034 / 3 204–3 929 ms | 0,97–1,10 run/s | 83 716–85 132 Kio |
| Version livrée | 9,68–9,89 s | 694–729 / 840–874 ms | 960–1 072 / 3 618–3 749 ms | 1,02–1,06 run/s | 82 408–85 028 Kio |

Sur Linux ARM64, les sept tests ciblés passent. Les 116 tests de
l’hôte autonome et du shell passent sur le runner Bubblewrap, dont
les 14 tests filtrés par `shell` et le scénario MCP. `fmt` et Clippy
passent.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  run_capacity_ start_retry_reconciles agent_mcp_uses_per_tool_rules \
  --test-threads=1 --nocapture
```

Codex `8727186a0a0e097f5e4496ba830f5d59c235b88c` expose dans
`codex-rs/core/src/agent/host/admission.rs` une garde d’admission
détenue jusqu’à la fin d’une tâche, avec refus explicite à saturation.
Le test `spawn_agent_limit_shared_across_clones` du fichier
`codex-rs/core/src/agent/control_tests.rs` vérifie le partage du
plafond entre deux références au contrôleur. Ce test porte sur les
sous-agents d’une session. Il ne couvre ni le COMMIT SQLite d’un Start
Argentic ni la preuve d’arrêt d’un MCP.

### Travaux simultanés d’un même run

Sur `7bb9230`, le superviseur sélectionne au plus 256 effets par
passage. Cette limite cadence le dispatch. Le passage suivant peut
admettre d’autres travaux alors que les premiers attendent toujours
une réponse. La concurrence d’une route `each` ne couvre que ses
propres livraisons.

Le plafond natif facultatif `with_max_active_work_per_run` compte
ensemble les travaux d’agent, les appels et les approbations détenus
par le superviseur. Chaque run a son propre décompte. À saturation, le
superviseur laisse les nouveaux Starts dans le journal SQLite et
examine les effets qui peuvent faire avancer les travaux en cours.
La transaction vérifie le même ordre de dispatch. Un signal dont le
destinataire attend encore son Start reste en attente avec lui.
La place d’un agent ou d’un appel revient après sa jonction et sa
clôture par le moteur. Pour une approbation, elle revient après
la fin physique enregistrée par le contrôleur.

Le corpus fait partir huit branches depuis un même résultat, puis
termine une branche et demande Stop. Il compare le mode historique
sans plafond au mode plafonné à deux. Il compte les requêtes vers
le fournisseur synthétique, les admissions SQLite et les preuves de
retrait des Starts avant toute exécution. Le scénario de signaux
vérifie aussi qu’un travail actif reçoit son signal alors qu’une
autre instance attend, puis que cette instance reçoit le sien. La
référence de mesure est une archive de `7bb9230` avec le seul test
de fan-out sans plafond recopié depuis le corpus. Les deux binaires
utilisent Rust 1.97.1, le même SQLite et le même fournisseur de test.

| Mesure sur cinq essais alternés | `7bb9230`, sans plafond | Plafond de deux |
| --- | ---: | ---: |
| Travaux actifs au pic | 8 | 2 |
| Starts retirés avant admission | 0 | 5 |
| Requêtes au fournisseur, octets | 36 927 | 16 317 |
| Admission de la première vague, p50 / p95 | 2 947 / 3 080 ms | 1 267 / 1 278 ms |
| Stop et jonction, p50 / p95 | 1 630 / 1 698 ms | 763 / 829 ms |
| Durée du scénario, p50 / p95 | 5,67 / 5,92 s | 3,49 / 3,61 s |
| Pic RSS, min / max | 70 120 / 70 900 Kio | 67 916 / 69 480 Kio |

La première vague représente huit admissions sur la base et deux avec
le plafond. Rapporté à la durée médiane de cette vague, le débit est
respectivement de 2,71 et 1,58 admission par seconde. Après le premier
résultat, la branche suivante atteint le fournisseur en 677 à 803 ms
avec le plafond, une fois la place libérée. Les p95 utilisent le rang
supérieur sur cinq essais. Le test exige le pic de deux, l’admission
d’une branche après libération d’une place et cinq retraits durables.
Il borne les attentes de requête et de jonction à 15 secondes.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  active_work_budget_fanout active_work_budget_steers --test-threads=1 --nocapture
```

Deep Agents `87f6080d9f3375e0b41aa07a71ce0a8f1027dd9a` utilise
un sémaphore par REPL dans
`libs/partners/quickjs/langchain_quickjs/_repl.py`.
`test_async_task_global_limits_concurrency_per_repl` mesure le pic
de travaux pour trois plafonds.
`test_registry_keeps_slot_of_cancelled_eval_until_js_stops` vérifie
qu’une annulation ne rend pas sa place à une évaluation JS encore
active. Ces tests, dans
`libs/partners/quickjs/tests/unit_tests/test_repl_middleware.py`,
couvrent le cycle de vie du REPL. Argentic vérifie en plus les Starts
en attente dans SQLite et leur retrait durable au Stop du run.

Sur Linux ARM64, la sélection Bubblewrap passe 59 tests et conserve
le test ignoré des 1 001 événements. L’image ne contient pas Python.
Les deux tests qui lancent le faux Codex échouent dans cette image et
passent sur l’hôte Linux avec Python. Les 14 tests shell passent
aussi lors du lancement isolé. `fmt` et Clippy passent.

Le plafond limite les travaux qui s’exécutent en parallèle. Une
route interne peut encore créer des Starts en attente. L’admission
des messages externes a son propre contrôle de capacité.

### File durable des messages externes

Sur `46b1a12`, un run qui a atteint son plafond de travaux actifs
continue d’accepter des messages externes. Le moteur conserve chaque
message accepté dans l’événement `Deliver` et dans l’état du run.
Même une seule instance bloquée suffit à faire croître ces deux
représentations.

L’hôte peut configurer un plafond de messages en attente et un
plafond d’octets UTF-8 de leur JSON d’origine, par run. La limite
s’applique aux livraisons dans une instance, aux Starts qui attendent
un exécuteur et aux signaux encore en attente. Un transfert durable
vers l’exécuteur rend la place. Un signal la rend lorsque le moteur
a enregistré son traitement. Les contrôles utilisent le même état
SQLite que l’acceptation, sous `BEGIN IMMEDIATE`. Ils ne nécessitent
aucune migration.

Une nouvelle livraison reçoit `DELIVERY_BUSY` quand la file est
pleine. Un message qui dépasse à lui seul le plafond des octets
reçoit `INPUT_LIMIT`. Le moteur vérifie les reçus existants avant
le plafond. Une réponse perdue reste récupérable et une nouvelle
charge associée au même identifiant reste un conflit. Stop ne passe
pas par ce contrôle.

Le corpus maintient une requête fournisseur ouverte avec un plafond
d’un travail actif. Il prépare deux messages en attente, dont un dont
la réponse est perdue après COMMIT, puis soumet 18 livraisons
concurrentes. Le plafond de quatre messages et 32 Kio contrôle aussi
les messages comportant des caractères UTF-8 sur plusieurs octets.
Le test vérifie les refus par nombre et par octets, le rejeu, la
réutilisation d’un identifiant refusé après libération d’une place,
la fermeture du flux au Stop et le rejeu du journal sur disque.

Cinq paires d’essais alternent une archive de `46b1a12` contenant le
test de référence et le binaire livré. Les deux utilisent Rust 1.97.1
et le même fournisseur simulé. Les valeurs de latence des livraisons
sont les médianes des p50 et p95 calculés sur les 18 appels de chaque
essai, y compris les refus. La taille du journal mesure uniquement
le JSON des événements `Deliver` et la taille de l’état mesure
`state_json`, au pic de file avant Stop.

| Mesure | `46b1a12`, sans plafond de file | Plafond de quatre messages et 32 Kio |
| --- | ---: | ---: |
| Messages en attente | 20 | 4 |
| Refus de la rafale | 0 | 16 |
| JSON de l’état | 216 730 octets | 48 026 octets |
| JSON des événements `Deliver` | 92 431 octets | 18 868 octets |
| Latence des 18 appels, p50 / p95 | 682 / 1 062 ms | 508 / 589 ms |
| Débit de réponse à la rafale, médiane | 16,9 appels/s | 30,4 appels/s |
| Stop et jonction, médiane | 1 444 ms | 345 ms |
| Octets envoyés au fournisseur simulé | 11 860 | 11 860 |
| Pic RSS, min / max | 80 676–83 932 Kio | 72 316–73 756 Kio |

Les dix essais gardent deux requêtes fournisseur au total. Le test
impose quatre messages en attente et seize refus dans le mode
plafonné. Il borne la rafale et l’attente de fermeture du flux à
15 secondes.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  delivery_backlog --test-threads=1 --nocapture
```

Deep Agents `87f6080d9f3375e0b41aa07a71ce0a8f1027dd9a` refuse les
résultats externes à saturation dans
`libs/talon/deepagents_talon/background.py`, méthode `deliver`.
`test_inspect_cancel_ownership_and_capacity` dans
`libs/talon/tests/unit_tests/test_background.py` vérifie la capacité
des tâches d’arrière-plan. Le parallèle porte sur le refus explicite
et la restitution de capacité. La table Talon est en mémoire et ce
test ne couvre pas la récupération d’un reçu après COMMIT.

Sur Linux ARM64, 21 tests passent sur Bubblewrap, dont les 14 tests
shell. Le test `supervisor_reconciles_lost_operator_and_delivery_commit_acks_before_retry`
nécessite Python pour lancer le faux Codex. Il échoue dans l’image
Bubblewrap sans Python et passe sur l’hôte Linux. `fmt` et Clippy passent.

Le plafond couvre les messages externes en attente. La rétention
du journal après traitement et les Starts issus d’une route interne
restent à mesurer sur plusieurs cycles d’admission et de drainage.

### Lecture du journal sur les runs longs

Sur `9180df4`, le superviseur appelle `read_tx` pour choisir un
effet et pour revérifier sa sélection sous le verrou d’admission.
Chaque lecture charge et décode l’état, tous les événements et les
effets historiques. Plus le run a traité de messages, plus il
retravaille des entrées déjà réglées avant un nouveau travail.

Le dispatch relit désormais l’état, les effets `pending` et
`uncertain`, ainsi que les Starts réglés des travaux encore
physiques. Ces Starts permettent de détecter une admission dont le
propriétaire n’est plus présent. La lecture vérifie la référence
exacte au travail physique et refuse une preuve absente ou
incohérente. L’ordre SQLite des effets conservés est identique.
Les chemins d’arrêt, de traitement d’un résultat et de routage qui
consultent seulement l’état ne chargent plus les deux tables du
journal. Les inspections complètes servent toujours à vérifier le
rejeu et les preuves de retrait d’un Start dans une course avec Stop.

Le test de persistance vérifie qu’un Start incertain, puis réglé
mais encore physique, figure dans la lecture de dispatch. Après
la fin physique, le journal complet conserve l’événement et le
reçu. Le scénario de boîte aux lettres accepte 18 messages de
12 Kio dans des instances distinctes sur un même run, arrête un
19e flux et vérifie le journal après réouverture.

Trois paires d’essais alternent une archive de `9180df4` avec le test
recopié et la version livrée, compilées avec Rust 1.97.1. Une mesure de
cycle va de la mise en file d’un nouveau message à sa première requête
vers le fournisseur, après la fin physique de son prédécesseur. Les
p50 et p95 du tableau sont les médianes de trois essais sur les six
premiers et les six derniers cycles.

| Mesure | `9180df4` | Lecture filtrée |
| --- | ---: | ---: |
| Premiers cycles, p50 / p95 | 721 / 793 ms | 560 / 656 ms |
| Derniers cycles, p50 / p95 | 1 234 / 1 467 ms | 1 079 / 1 201 ms |
| Stop et jonction, médiane | 792 ms | 502 ms |
| Scénario complet, médiane | 19,97 s | 16,23 s |
| Débit du scénario, réouverture et rejeu compris | 0,90 résultat/s | 1,11 résultat/s |
| Pic RSS, min / max | 87 164–88 600 Kio | 85 136–87 056 Kio |

Chaque essai termine 18 travaux. Avant Stop, il conserve 37 événements
pour 264 510 octets de JSON. Les 19 requêtes envoyées au fournisseur
simulé totalisent 307 287 octets dans chaque essai. Les trois valeurs
du p95 en fin de run sont comprises entre 1 194 et 1 244 ms après la
correction, et celles de Stop entre 479 et 547 ms. Sur ce runner, une
médiane supérieure à 1 350 ms pour ce p95 ou à 650 ms pour Stop sur
trois nouveaux essais déclenche un réexamen.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  replay_conflict_claim_once_and_uncertain_settlement \
  long_mailbox_run_keeps_completed_journal_replayable --test-threads=1 --nocapture
```

Codex `8727186a0a0e097f5e4496ba830f5d59c235b88c` propose une lecture
bornée du journal dans `codex-rs/rollout/src/seekable_reader.rs`.
Les tests `prefix_bounds_support_sized_unsized_and_concatenated_frames`
et `read_snapshots_preserve_bytes_and_report_cancellation` du
fichier `seekable_reader_tests.rs` couvrent respectivement les
limites de lecture et les octets retenus lors de la compression.
Le parallèle porte sur le coût et la fidélité des lectures.
Argentic sélectionne ses effets sur l’état et les preuves SQLite.

Sur Linux ARM64, 56 tests passent sur Bubblewrap, dont les 14 tests
shell, les courses d’arrêt, le cas d’un effet revendiqué sans
propriétaire et le rejeu après réouverture. Deux tests avec le
faux Codex passent séparément sur l’hôte Linux avec Python.
`fmt` et Clippy passent.

L’état sérialisé contient encore l’historique nécessaire au
réducteur. La croissance du journal sur disque et le coût restant
de ses lectures, notamment à l’admission externe et à la
réconciliation Stop, restent à quantifier sur plusieurs cycles longs.

### Taille sur disque des grandes entrées

Sur `55cb234`, le journal SQLite conserve le JSON accepté et son
reçu. L’état sérialisé conserve aussi une copie du JSON de chaque
événement. Les entrées externes volumineuses augmentent donc le
volume de l’état réécrit à chaque transition.

Pour les nouveaux événements `Enter` et `Deliver` d’au moins
1 Kio, l’état garde le reçu et une empreinte SHA-256 du JSON exact.
Le journal garde les octets d’origine. La lecture complète
reconstitue l’ancien format après avoir vérifié l’empreinte et le
reçu. Le rejeu après réponse perdue vérifie leur concordance sous
la même transaction. Le schéma SQLite accueille les copies
intégrales des anciens états et les empreintes des nouveaux.
Les lecteurs bruts de `state_json` et les vérificateurs de rejeu
antérieurs doivent reconnaître cette représentation pour restituer
les nouvelles entrées.

La vérification d’un échec de chemin rejoue l’historique et vérifie
les empreintes des entrées qu’il contient. Les preuves natives de
résultat, de routage et de jonction gardent leur forme actuelle
dans l’état. Le contrôle de Stop lit l’état et la file des effets.
Le test de panne modifie le JSON d’un `Deliver`
après le démarrage du flux fournisseur, vérifie la fermeture du
flux et le verdict annulé, puis vérifie que le rejeu refuse la
divergence.

La mesure utilise le même scénario sur `55cb234` et sur la version
corrigée. Seul le test de la base reçoit l’instrumentation du nouveau
scénario. Chaque essai termine trente travaux avec des entrées de
12 Kio, arrête le travail suivant et vérifie le journal après
réouverture. Le test relève la taille de l’état SQLite juste avant
Stop et celle du fichier SQLite après la dernière fermeture. Le
délai entre deux requêtes successives inclut la livraison et la fin
du travail précédent. Le test calcule ses percentiles sur les six
premiers et les six derniers travaux. GNU `time` mesure la durée et
le pic RSS du processus de test. Le fournisseur simulé tourne sur
la boucle locale.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  long_mailbox_run_keeps_completed_journal_replayable --test-threads=1 --nocapture
```

Les médianes portent sur trois essais par version en alternance,
sur Linux ARM64 avec Rust 1.97.1.

| Mesure | `55cb234` | Version corrigée |
| --- | ---: | ---: |
| État avant Stop, octets | 889 268 | 493 125 |
| Fichier SQLite fermé, octets | 22 736 896 | 21 950 464 |
| Taille des 61 entrées du journal, octets | 432 330 | 432 330 |
| Corps JSON des 31 requêtes fournisseur, octets | 501 363 | 501 363 |
| Début du run, p50 / p95 | 541 / 684 ms | 520 / 631 ms |
| Fin du run, p50 / p95 | 1 796 / 2 035 ms | 1 657 / 1 851 ms |
| Stop, délai jusqu’au verdict | 682 ms | 510 ms |
| Durée du scénario | 36,68 s | 33,20 s |
| Travaux terminés par seconde sur le scénario | 0,818 | 0,904 |
| Pic RSS, Kio | 116 700 | 112 624 |

La version corrigée donne un p95 de fin compris entre 1 808 et
1 854 ms, un Stop entre 499 et 516 ms et un pic RSS entre 112 448 et
114 872 Kio. Les pics RSS de la base vont de 110 960 à 117 164 Kio.
Les délais incluent le coût de la sérialisation et les lectures de
journal retirées du chemin transactionnel de livraison et de Stop.
Sur ce runner, sur trois nouveaux essais, une médiane supérieure à
2 000 ms pour le p95 final ou à 600 ms pour Stop déclenche un
réexamen. Les limites de réexamen du stockage sont de 525 000 octets
pour l’état avant Stop et de 22 300 000 octets pour le fichier fermé.
Ces seuils laissent une marge au-dessus des valeurs observées et
restent en dessous des médianes de la base.

À ce stade, la première inspection d’une livraison relit le journal
sous le verrou d’admission. La réconciliation Stop parcourt encore
les effets du run. La croissance cumulée des preuves reste à mesurer
sur des runs plus longs et concurrents.

Codex `8727186a0a0e097f5e4496ba830f5d59c235b88c` vérifie la lecture
des journaux compressés dans `load_rollout_items_reads_compressed_rollout`
et la reprise dans `resume_materializes_compressed_rollout_path`,
dans `codex-rs/rollout/src/compression_tests.rs`. La comparaison
porte sur la restitution du contenu après changement de représentation.
Codex compresse son fichier de journal. Argentic remplace une copie
dans son état et vérifie le journal SQL à la lecture.

Le runner Linux ARM64 Bubblewrap valide 59 tests ciblés, dont les
14 tests shell, le Stop sur journal altéré, le rejeu des deux formats
et les preuves de routage. Trois tests ignorés demandent le corpus
R6 externe. `fmt` et Clippy passent. Les mesures de ce scénario
portent sur un fournisseur simulé. macOS, Windows et les modèles
réels restent à vérifier pour ce changement.

### Livraison et démarrage sur un journal long

Sur `92fdaf8`, la première inspection d’une livraison hydrate le
journal complet sous le verrou d’admission. Le superviseur le relit
au démarrage du travail. Une divergence dans un ancien `Deliver`
peut bloquer une livraison portant un autre identifiant. Avec un
plafond de file, la livraison relit aussi tous les effets pour
distinguer les messages en attente des travaux remis à un exécuteur.

La livraison vérifie maintenant la capture et l’état sous le même
verrou. La transaction de livraison relit l’événement correspondant
à l’identifiant demandé pour vérifier son reçu et son empreinte.
Le plafond de file consulte seulement les Starts des activations
externes encore en cours ou en attente. `EXPLAIN QUERY PLAN` confirme
une recherche par clé primaire pour chaque Start ciblé. Le
démarrage de l’agent utilise la vue du superviseur et vérifie que le
Start exact est toujours en attente avant de préparer la politique.
Le rejeu continue de vérifier l’ensemble du journal.

Le scénario `unrelated_delivery_and_stop_survive_damaged_input_history`
altère un événement `Deliver` déjà accepté, pendant que le fournisseur
simulé traite le message d’origine. Il demande deux fois le même reçu,
avec les octets d’origine puis avec les octets altérés. Il exige un
refus dans les deux cas. Il livre ensuite un message indépendant,
vérifie son reçu par répétition, puis vérifie que le fournisseur ne
reçoit que ce message. Stop ferme ce deuxième flux. Après fermeture,
le rejeu désigne l’empreinte divergente du premier message.
Le même test sur une archive de `92fdaf8` atteint les deux refus du
reçu altéré, puis échoue avec `CORRELATION` sur la nouvelle livraison.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  unrelated_delivery_and_stop_survive_damaged_input_history \
  delivery_backlog_bounds_disk_growth_without_losing_receipts \
  long_mailbox_run_keeps_completed_journal_replayable --test-threads=1 --nocapture
```

Les mesures utilisent trois paires d’essais en alternance, avec
Rust 1.97.1 sur Linux ARM64 et un fournisseur simulé sur la boucle
locale. GNU `time` mesure la durée totale et le pic RSS du processus
de test. Les deux versions exécutent les mêmes scénarios de charge.

| Rafale plafonnée à quatre messages | `92fdaf8` | Version corrigée |
| --- | ---: | ---: |
| Messages acceptés en attente / refus | 4 / 16 | 4 / 16 |
| Latence des 18 réponses de la rafale, p50 / p95 | 481 / 602 ms | 438 / 550 ms |
| Débit de réponse à la rafale | 29,8 appels/s | 32,5 appels/s |
| Stop, délai jusqu’au verdict | 314 ms | 273 ms |
| Taille de l’état / du journal `Deliver` | 29 696 / 18 868 octets | 29 696 / 18 868 octets |
| JSON transmis au fournisseur simulé | 11 860 octets | 11 860 octets |
| Pic RSS | 72 588 Kio | 71 356 Kio |

Les p95 corrigés s’étendent de 522 à 552 ms. Une médiane au-dessus
de 575 ms sur trois nouveaux essais avec ce runner déclenche un
réexamen. Le seuil se situe au-dessus des trois essais corrigés et
sous le plus court des trois essais de la base.

| Run de trente travaux | `92fdaf8` | Version corrigée |
| --- | ---: | ---: |
| Début du run, p50 / p95 | 478 / 649 ms | 501 / 601 ms |
| Fin du run, p50 / p95 | 1 665 / 1 842 ms | 1 607 / 1 777 ms |
| Stop, délai jusqu’au verdict | 470 ms | 549 ms |
| Durée du scénario | 33,86 s | 32,62 s |
| Travaux terminés par seconde | 0,886 | 0,920 |
| Pic RSS | 111 492 Kio | 112 148 Kio |
| État avant Stop | 493 125 octets | 493 125 octets |
| Fichier SQLite fermé | 21 950 464 octets | 21 942 272 octets |
| Taille des 61 entrées du journal | 432 330 octets | 432 330 octets |
| JSON des 31 requêtes fournisseur | 501 363 octets | 501 363 octets |

Le p95 de fin corrigé va de 1 739 à 1 855 ms et recoupe celui
de la base, de 1 809 à 1 855 ms. Le Stop corrigé prend de 473 à
552 ms, contre 461 à 474 ms sur la base. Il ferme le flux dans
chaque essai. La médiane de Stop augmente de 79 ms et reste sous
le seuil de réexamen de 600 ms. Le p95 final reste sous le seuil
de 2 000 ms. Ces seuils laissent une marge de 48 ms pour Stop et
de 145 ms pour le p95 par rapport aux maximums observés. Il faut
mesurer séparément la demande Stop et la jonction physique pour
attribuer l’écart de latence.

Le parallèle Codex reste la révision
`8727186a0a0e097f5e4496ba830f5d59c235b88c`, dans
`codex-rs/rollout/src/seekable_reader_tests.rs`. Le test
`prefix_bounds_support_sized_unsized_and_concatenated_frames` vérifie
la portée d’une lecture. Le test Argentic vérifie les limites d’une
lecture de preuves SQLite sur les chemins de livraison et d’admission
au travail. Il couvre en plus la corrélation des reçus et l’arrêt.

Les 61 tests ciblés passent sur Linux ARM64 avec Bubblewrap, dont
14 tests shell. Les six ordres de livraison après perte de réponse
et les interruptions aux frontières de livraison et d’admission
passent avec `ARGENTIC_OPERATOR_EXHAUSTIVE=1` sur l’hôte Linux.
`fmt` et Clippy passent. Les mesures portent sur un fournisseur
simulé. macOS, Windows et les modèles réels restent à vérifier
pour ce changement. La matrice `ci.yml` prévoit des runners macOS
ARM64 et Windows x64 pour exécuter les suites sur cette révision.

La réconciliation Stop conserve son parcours des effets. Le chemin
de retrait d’un Start devenu caduc réinspecte encore le journal complet
pour retrouver la preuve de non-admission. Les mesures couvrent le
démarrage et le drainage ordinaires de la file.

### Réconciliation de Stop avec un superviseur actif

Sur `7a7f39c`, la réconciliation charge tous les effets du run et
décode les effets réglés ou incertains avant de déterminer qui les
possède. Le scénario `unrelated_delivery_and_stop_survive_damaged_input_history`
altère en plus le type d’un Start dont le travail a déjà fini.
Le JSON reste valide. La version de référence enregistre le Stop,
puis renvoie `CORRELATION` pendant la réconciliation de cet ancien
effet. Le défaut prive l’appelant de l’accusé d’un arrêt déjà accepté.

La réconciliation conserve la vérification des Starts qui ont pu
ne jamais être admis, puis interroge le registre du superviseur.
Quand sa tâche est active, elle lui laisse l’annulation coopérative,
la jonction des descendants et la notification de fin. Elle relit
l’état SQLite pour savoir si une preuve de fin physique manque.
Quand aucune tâche de supervision n’est active, la procédure de
récupération parcourt les effets. Elle revérifie l’état du registre
avant chaque annulation, car une réservation peut s’attacher pendant
la lecture. Sur `934c4c9`, ce chemin pouvait échouer si un effet
historique était illisible. Le premier test rétablissait donc l’effet après
l’accusé de Stop et la fermeture du flux. Le rejeu signale ensuite
l’entrée altérée par l’autre injection du scénario.

Codex `8727186a0a0e097f5e4496ba830f5d59c235b88c` teste la confirmation
de la fin d’un processus distant dans
`codex-rs/core/src/unified_exec/process_tests.rs`, avec
`remote_terminate_confirmed_updates_state_on_success_only`. Une erreur
du serveur d’exécution laisse l’état du processus ouvert. Le parallèle
porte sur la preuve de fin du propriétaire physique. Le test Codex
exerce un processus distant. Le scénario Argentic passe par la
réconciliation SQLite et la jonction d’un flux fournisseur.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  unrelated_delivery_and_stop_survive_damaged_input_history \
  long_mailbox_run_keeps_completed_journal_replayable --test-threads=1 --nocapture
```

Les mesures portent sur trente travaux suivis d’un Stop pendant le
flux suivant. `stopAckMs` mesure le délai de l’appel de Stop à son
retour. `joinAfterAckMs` mesure le reste du délai jusqu’à la fin du
superviseur et à la lecture du verdict. La jonction peut commencer
pendant l’appel de Stop. Le test vérifie séparément la fermeture
du flux, la réouverture et le rejeu du journal. Les deux binaires
exécutent le même scénario instrumenté, trois fois en alternance,
sur Linux ARM64 avec Rust 1.97.1 et un fournisseur simulé local.

| Médiane, scénario de trente travaux | `7a7f39c` | Version corrigée |
| --- | ---: | ---: |
| Appel de Stop jusqu’à l’accusé | 132 ms | 96 ms |
| Après l’accusé, jusqu’au verdict et à la jonction du superviseur | 391 ms | 397 ms |
| Stop, délai total | 523 ms | 494 ms |
| Début du run, p50 / p95 | 531 / 644 ms | 526 / 638 ms |
| Fin du run, p50 / p95 | 1 572 / 1 795 ms | 1 587 / 1 782 ms |
| Durée du scénario | 32,86 s | 32,53 s |
| Travaux terminés par seconde | 0,913 | 0,922 |
| Pic RSS | 111 016 Kio | 109 968 Kio |
| Taille des 61 entrées du journal | 432 330 octets | 432 330 octets |
| JSON des 31 requêtes fournisseur | 501 363 octets | 501 363 octets |

L’accusé prend de 85 à 113 ms après correction, contre 131 à 137 ms
sur la base. Les délais après accusé se recoupent, de 379 à 416 ms
après correction et de 375 à 400 ms sur la base. Le Stop complet
prend de 464 à 530 ms après correction. Sur ce runner, une médiane
au-dessus de 125 ms pour l’accusé sur trois répétitions déclenche un
réexamen. Le seuil se situe 12 ms au-dessus du maximum corrigé et
6 ms sous le minimum de la base. Le seuil de 600 ms reste celui
du Stop complet.

Le runner Linux ARM64 Bubblewrap valide 50 tests, dont les 14 tests
shell, `durable_handoff_excludes_no_admission_even_after_stop` pour
la jonction sans superviseur, et les courses de notification et de
StopWork avec un superviseur actif. La sélection couvre aussi
l’expiration et l’arrêt entre sélection et revendication d’un Start.
`ARGENTIC_OPERATOR_EXHAUSTIVE=1` fait passer par les six frontières
de coupure de `operator_schedule_crash_during_stop`. `fmt` et Clippy
passent. macOS, Windows et les modèles réels restent à vérifier sur
cette révision.

Le scénario concurrent `stalled_argentic_streams_leave_other_runs_progressing`
passe séparément sur le même runner avec la graine `41`. Il confirme
les six effets attendus des runs rapides et les huit fins physiques
des runs bloqués. Sur cet essai, le p50 et le p95 des Stop sont de
703 et 2 981 ms. Le seuil du scénario de trente travaux concerne un
seul run et la mesure concurrente demande une série distincte.

### Récupération de Stop après la fin du superviseur

Sur `934c4c9`, Stop rend son accusé et termine le travail avec le
superviseur actif. La fermeture de l’hôte échoue ensuite avec
`CORRELATION` si un ancien Start réglé a un type illisible. Le
scénario `unrelated_delivery_and_stop_survive_damaged_input_history`
conserve cet effet jusqu’au retour de `shutdown`, qui repasse par
la récupération sans superviseur.

La récupération ouvre une lecture SQLite authentifiée avant de
consulter le registre des tâches. Une remise à l’exécuteur inscrit
sa tâche avant de régler l’effet dans SQLite. La récupération
sélectionne tous les effets incertains, y compris ceux dont la tâche
est absente, afin de bloquer toute admission tardive. Pour les
effets réglés, elle lit uniquement ceux dont une tâche attend encore
sa jonction ou conserve un échec de nettoyage. Elle vérifie les
identifiants des lignes retenues et vérifie de nouveau le registre
du superviseur avant chaque annulation. Une annulation ou une
jonction locale sans reçu physique laisse le travail en attente.

Le test de panne confirme la fermeture de l’hôte et vérifie que
l’effet illisible est encore dans le journal après celle-ci. Le test
le restaure pour vérifier ensuite, isolément, le diagnostic de
rejeu sur l’entrée altérée. `durable_handoff_excludes_no_admission_even_after_stop`
retient le nettoyage d’une tâche réglée et vérifie que la récupération
attend sa libération. `uncertain_without_tombstone_does_not_prove_no_admission`
vérifie qu’une tentative tardive est refusée après la récupération,
alors que la fin physique reste à établir. Le test du registre
`failed_cleanup_never_produces_an_agent_join_witness` confirme que
l’échec est encore sélectionné après la fin de la tâche parente.

Codex `8727186a0a0e097f5e4496ba830f5d59c235b88c` teste le choix
des processus à retirer dans
`codex-rs/core/src/unified_exec/process_manager_tests.rs`, avec
`pruning_does_not_evict_live_process_while_exited_process_is_finalizing`.
Le parallèle porte sur la gestion distincte d’une exécution et de
sa finalisation. Codex teste la sélection d’une entrée sous plafond
de processus. Argentic teste la jonction et la lecture du journal
durable lors de l’arrêt de l’hôte.

La sélection parcourt les identifiants du registre en mémoire.
La lecture SQL du contenu se limite aux effets incertains et aux
effets réglés sélectionnés. `EXPLAIN QUERY PLAN` confirme l’index
`engine_flow030_outbox_pending` pour les premiers et la clé
primaire pour les seconds. Le coût de parcours du registre et le
pic mémoire d’un hôte ayant accumulé beaucoup de runs terminés
restent à mesurer.

Les 52 tests ciblés passent sur Linux ARM64 avec Bubblewrap. La
sélection couvre les 14 tests shell, les coupures de Stop en mode
exhaustif, les remises d’appel en cours et les runs concurrents à
la graine `41`. `fmt` et Clippy passent. La vérification macOS,
Windows et avec un modèle réel reste à faire sur cette révision.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  unrelated_delivery_and_stop_survive_damaged_input_history \
  durable_handoff_excludes_no_admission_even_after_stop \
  uncertain_without_tombstone_does_not_prove_no_admission \
  failed_cleanup_never_produces_an_agent_join_witness \
  long_mailbox_run_keeps_completed_journal_replayable --test-threads=1 --nocapture
```

Les mesures portent sur trente travaux terminés et un flux arrêté.
Le chronomètre de fermeture part après le verdict, la jonction du
superviseur et l’observation de la fermeture du flux. Il s’arrête au
retour de `shutdown`, avant la fermeture du pool SQLite. Trois paires
d’essais alternent `934c4c9` et le correctif, avec le même test
instrumenté, Rust 1.97.1, Linux ARM64 et un fournisseur simulé local.

| Médiane du scénario | `934c4c9` | Version corrigée |
| --- | ---: | ---: |
| Fermeture après verdict | 120 ms | 77 ms |
| Stop, délai total | 506 ms | 477 ms |
| Début du run, p50 / p95 | 487 / 570 ms | 496 / 575 ms |
| Fin du run, p50 / p95 | 1 537 / 1 802 ms | 1 509 / 1 688 ms |
| Durée du scénario | 31,79 s | 31,09 s |
| Travaux terminés par seconde | 0,944 | 0,965 |
| Pic RSS | 111 372 Kio | 111 976 Kio |
| Taille des 61 entrées du journal | 432 330 octets | 432 330 octets |
| JSON des 31 requêtes fournisseur | 501 363 octets | 501 363 octets |

Les trois fermetures corrigées prennent de 76 à 78 ms, contre
102 à 131 ms sur la base. Sur ce runner, une médiane de fermeture
supérieure à 90 ms sur trois répétitions déclenche un réexamen.
Ce seuil se situe 12 ms au-dessus du maximum corrigé et 12 ms
sous le minimum de la base. Les plages de délai de Stop et de pic
RSS se recoupent entre les deux séries.

### Attachement et sélection des nettoyages dans le registre

Sur `0a784c6`, une tâche pouvait encore s’attacher après que le
parent avait pris sa liste finale de nettoyages. Le test
`cleanup_attachment_closes_before_parent_join_completes` retient un
premier nettoyage, annule le parent, puis attend que ce dernier
ait pris la liste. La version de référence accepte un deuxième
attachement alors que le premier est toujours retenu. Le second
ne figure donc pas dans la jonction dont dépend la preuve de fin.

Le registre vérifie maintenant que le parent a été admis et reste
actif sous le même verrou que l’annulation et la prise de la liste.
Le lancement du processus Codex et celui de la commande de contrôle
de résultat se font dans cette section synchrone. L’observation d’un
steer est lancée après cette vérification. Le lecteur de contenu
démarre ses entrées-sorties après acceptation de l’attachement et
reçoit un refus si le parent est déjà arrêté. Le test vérifie ce
refus pendant la jonction puis après celle-ci, ainsi que l’attente
du nettoyage déjà admis.

La recherche utilisée par la récupération Stop sélectionne dans
un index ordonné les tâches du run dont la jonction est en cours
ou a échoué. Le registre retire les tâches de cet index après une
jonction réussie. Les preuves de fin et les identifiants à usage
unique restent dans la table de requêtes. Le test de charge compare
512 sélections avant et après 16 000 tâches terminées. Il vérifie
l’isolation entre deux runs et le refus de réutiliser un identifiant.

Codex `8727186a0a0e097f5e4496ba830f5d59c235b88c` teste la distinction
entre sortie d’un processus et fin de sa finalisation dans
`codex-rs/core/src/unified_exec/process_manager_tests.rs`, avec
`pruning_does_not_evict_live_process_while_exited_process_is_finalizing`.
Ce test porte sur le retrait d’une entrée sous plafond de processus.
Argentic vérifie ici le transfert d’un nettoyage au parent et la
sélection des jonctions encore en attente pendant Stop.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  cleanup_attachment_closes_before_parent_join_completes \
  stop_selection_after_retiring_many_streams --test-threads=1 --nocapture
```

Les mesures alternent cinq paires d’essais avec le même test et
Rust 1.97.1 sur Linux ARM64. Les durées de sélection mesurent le
verrouillage du registre, la recherche d’un run et la collecte d’un
identifiant. GNU `time` mesure la durée totale et le pic RSS du
processus de test. Le scénario travaille en mémoire et ne contacte
aucun fournisseur.

| Médiane des cinq essais | `0a784c6` | Version corrigée |
| --- | ---: | ---: |
| Sélection avant charge, p50 / p95 | 0,784 / 0,832 µs | 0,400 / 0,432 µs |
| Sélection après 16 000 fins, p50 / p95 | 899,904 / 925,200 µs | 0,400 / 0,432 µs |
| Durée du scénario | 0,71 s | 0,23 s |
| Pic RSS | 53 404 Kio | 54 940 Kio |

Après la charge, les p95 de la version corrigée sont compris entre
416 et 432 ns. Une médiane du p95 supérieure à 2 µs sur cinq
répétitions avec ce runner déclenche un réexamen. Le seuil laisse
une marge de plus de quatre fois le maximum corrigé. Les entrées
terminées restent en mémoire pour les reçus et le refus des
réutilisations. La mesure de mémoire d’un hôte de longue durée
et le coût des lancements synchrones sous le verrou restent à établir.

Les 52 tests ciblés passent sur Linux ARM64 avec Bubblewrap, dont
14 tests shell, les cas de refus et de jonction du lecteur de contenu
et les courses de steer et de Stop pendant la finalisation. Trois
tests supplémentaires passent avec le faux app-server Codex Python
sur l’hôte Linux. `fmt` et Clippy passent. Les tests de la commande
de contrôle de résultat avec Seatbelt requièrent macOS ARM64.
Windows et les modèles réels restent à vérifier sur cette révision.

### Mémoire des reçus de jonction

Sur `4b9e560`, les entrées terminées libèrent les opérations, le
contexte et les handles de nettoyage. Chaque entrée garde la taille
de la structure active et un récepteur Tokio. Le même coût de
structure s’applique à une annulation effectuée avant admission.

Le registre représente désormais séparément une annulation avant
admission, un travail actif et un reçu de jonction. Le reçu garde
l’empreinte SHA-256 binaire de la tentative d’agent, si elle existe,
et le message d’échec éventuel. Le registre publie ce reçu après la
jonction des nettoyages. Les appelants déjà en attente reçoivent le
même résultat par leur canal. Une annulation vérifie l’admission
et choisit le résultat sous le même verrou que Start.

`joined_agent_receipt_requires_the_original_attempt_on_retry`
vérifie la jonction après la fin du parent et la répétition de son
reçu. Une autre tentative portant le même identifiant de travail
est refusée. `failed_cleanup_never_produces_an_agent_join_witness`
vérifie la restitution de l’échec après la fin et sa présence dans
l’index de récupération. Le cas de charge crée 100 000 identifiants
sur le même registre, avec 50 000 tâches jointes et 50 000
annulations avant admission. Il vérifie qu’un identifiant de chaque
catégorie reste réservé et que l’index des jonctions est vide.

Le test Codex `pruning_prefers_exited_processes_outside_recently_used`,
dans `codex-rs/core/src/unified_exec/process_manager_tests.rs` à la
révision `8727186a0a0e097f5e4496ba830f5d59c235b88c`, vérifie la priorité
de retrait d’un processus terminé lorsque le registre est plein.
Le parallèle porte sur le coût des données après la fin. Argentic
compacte les reçus et réserve les identifiants jusqu’à la fin du
processus pour empêcher les reprises tardives.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  joined_agent_receipt_requires_the_original_attempt_on_retry \
  failed_cleanup_never_produces_an_agent_join_witness \
  retired_request_receipts_scale_without_reopening_ids --test-threads=1 --nocapture
```

Cinq paires d’essais alternent `4b9e560` et le correctif, avec le
même test sous Rust 1.97.1 sur Linux ARM64. GNU `time` mesure le pic
RSS du processus de test et sa durée totale. Le scénario exerce le
registre en mémoire, avec zéro requête fournisseur.

| Médiane des cinq essais | `4b9e560` | Version corrigée |
| --- | ---: | ---: |
| Taille de la structure d’une entrée | 472 octets | 56 octets |
| Pic RSS | 141 024 Kio | 41 160 Kio |
| Durée du scénario | 0,99 s | 0,65 s |
| Requêtes traitées par seconde | 101 010 | 153 846 |

Les pics RSS corrigés vont de 41 156 à 41 244 Kio. Ceux de la base
vont de 140 848 à 141 108 Kio. Sur ce runner, une médiane au-dessus
de 48 Mio sur cinq répétitions déclenche un réexamen. Le seuil
laisse environ 19 % de marge au-dessus du pic corrigé le plus élevé.
Le registre conserve un identifiant par requête et la mémoire
continue donc de croître avec leur nombre. L’essai quantifie la
réduction du coût par entrée. Le pic d’un hôte en production dépend
aussi de ses runs, de SQLite et des intégrations. Le coût des
lancements concurrents sous le verrou reste à mesurer.

Les 54 tests ciblés passent sur Linux ARM64 avec Bubblewrap, dont
14 tests shell, les coupures de Stop en mode exhaustif et le cas de
concurrence à la graine `41`. Trois tests complémentaires passent
avec le faux app-server Codex Python sur l’hôte Linux. `fmt` et
Clippy passent. macOS, Windows et les modèles réels restent à
vérifier sur cette révision.

### Lancements de ressources et Stop concurrent

Sur `516aa54`, le registre des tâches garde son verrou global entre
la vérification du parent et l’attachement du nettoyage. Le lancement
d’un app-server Codex ou d’un contrôle de résultat peut avoir lieu
dans cette section. Dans le test
`concurrent_launch_does_not_block_an_independent_stop`, un lanceur
retient sa réservation pendant 150 ms si le Stop d’un autre run ne
répond pas. Les six Stop attendent ce délai sur la base de référence.

Le registre inscrit maintenant une réservation de nettoyage sous le
même verrou que l’annulation du parent. Le lancement se fait hors du
verrou global des tâches. Une réservation acquise avant l’annulation
peut rendre son worker après le début du Stop. La jonction attend ce
worker. Si le lancement échoue avant l’attachement, l’abandon de la
réservation débloque la jonction. Le registre refuse toute nouvelle
réservation pour le parent en cours d’arrêt.

`stop_waits_for_an_unresolved_cleanup_reservation` vérifie l’absence
de reçu tant que la réservation est ouverte, puis sa publication
après l’abandon. Sous Unix,
`stop_joins_a_process_from_a_reservation_made_before_cancellation`
lance un processus local au moyen d’une réservation antérieure à
l’annulation. Le test confirme la fin physique avant le succès de
Stop. Le cas de latence isole le verrou du registre. La commande de
contrôle de résultat garde le verrou d’admission de l’hôte pendant le
lancement pour respecter l’ordre avec le contrôle des permissions.

Codex `8727186a0a0e097f5e4496ba830f5d59c235b88c` teste l’arrêt d’un
démarrage admis dans `codex-rs/core/tests/suite/agent_execution.rs`,
avec `tree_shutdown_cancels_admitted_session_startup`. Il retient
l’initialisation d’un serveur MCP requis, puis vérifie l’annulation
de la session. Le parallèle porte sur le suivi d’un démarrage déjà
admis lors de l’arrêt. Argentic exerce ici la jonction d’un
sous-processus local et l’isolation entre deux runs du même registre.

```sh
cargo +1.97.1 test --config 'profile.test.package.argentic-runtime.debug=0' \
  --manifest-path crates/argentic-runtime/Cargo.toml --offline --locked --lib -- \
  concurrent_launch_does_not_block_an_independent_stop \
  stop_waits_for_an_unresolved_cleanup_reservation \
  stop_joins_a_process_from_a_reservation_made_before_cancellation \
  --test-threads=1 --nocapture
```

Cinq paires d’essais alternent `516aa54` et le correctif, avec le
même test sous Rust 1.97.1 sur Linux ARM64. Le mode
`ARGENTIC_PERF_REPORT_ONLY=1` recueille aussi les mesures de la base,
dont l’assertion d’indépendance échoue en mode normal. Le temps
mesuré va de l’appel de `cancel_owned` au retour de la jonction
du run indépendant. Le scénario de latence n’ouvre ni processus
ni connexion fournisseur.

| Médiane des cinq essais | `516aa54` | Version corrigée |
| --- | ---: | ---: |
| Stop indépendant, p50 | 150,453 ms | 0,009 ms |
| Stop indépendant, p95 | 150,632 ms | 0,136 ms |
| Stop avant la fin de l’attente injectée | 0 sur 6 | 6 sur 6 |
| Pic RSS | 26 196 Kio | 27 108 Kio |

Les p95 corrigés vont de 97 à 208 µs. Une médiane du p95 supérieure
à 1 ms sur cinq répétitions avec ce runner déclenche un réexamen.
Le seuil laisse près de cinq fois le maximum corrigé et détecte
le retour de l’attente injectée au niveau du registre.

Les 60 tests ciblés passent sur Linux ARM64 avec Bubblewrap, dont
14 tests shell, les jonctions de processus, les refus d’attachement
du lecteur de contenu et les courses de Stop. Quatre tests passent
avec le faux app-server Codex Python sur l’hôte Linux, dont le cas
des instances et des runs multiples. `fmt` et Clippy passent. Le
contrôle de résultat sous Seatbelt reste à vérifier sur macOS ARM64.
Windows et les modèles réels restent aussi à vérifier.

### Ressources du superviseur après la fin

Sur `e53bbf1`, le registre relâche le handle de la tâche à la fin du run
et garde son verrou de dispatch, son émetteur de réveil et son jeton
d’annulation. Le scénario concurrent capture une référence faible au
verrou des huit runs bloqués. Après chaque Stop, il attend à la fois
depuis un appel déjà en attente et depuis un nouvel appel. Il vérifie
ensuite la libération du verrou, en plus de la fermeture du flux SSE.
Le test appliqué à `e53bbf1` échoue à cette vérification au premier
Stop qui termine.

Après la correction, le scénario observe huit verrous libérés sur huit
et retrouve les huit preuves de fin physique. Le registre publie le
résultat en libérant les ressources du superviseur. Les lecteurs tardifs
peuvent encore retrouver le diagnostic `MCP_TERMINATION_UNCERTAIN`.
Un reçu opérateur durable reste rejouable après la fin, comme le vérifie
`operator_pause_defers_a_pending_start_and_stop_withdraws_it` après une
réussite et après un Stop. Chaque run garde une entrée de résultat en
mémoire. Les tests comptent la libération des ressources de dispatch.
Le prochain critère de réexamen est le coût cumulé de ces entrées dans
la mesure de mémoire d’un hôte de longue durée.

Sur Linux ARM64, 177 tests ciblés de l’hôte autonome, de l’opérateur,
des appels natifs et de l’attachement passent au premier lancement.
Trois tests de filtrage d’identifiants échouent au lancement direct
du binaire, qui omet `CARGO_PKG_DESCRIPTION`. Tous trois passent via
Cargo, qui fournit cette donnée de test. La sélection conserve un
test ignoré de 1 001 événements de travail. `fmt` et Clippy passent.

## Vérification shell sur Linux ARM64

Le lancement direct sur l’hôte échouait à l’initialisation de Bubblewrap.
Le compte hébergeait 1 279 tâches. Une commande `true` avec les options
de namespace du harnais réussissait avec la limite de l’hôte et
retournait `Resource temporarily unavailable` avec `RLIMIT_NPROC=1024`.
La charge de l’UID hôte explique cet échec de mise en place.

Le runner local `argentic-phase2-bwrap:ubuntu24.04` utilise Ubuntu 24.04
ARM64, l’UID non privilégié 65 532, Bubblewrap `0.9.0-1ubuntu0.3`, Curl
`8.5.0-2ubuntu10.16` et `ca-certificates` `20261130ubuntu0.24.04.1`.
L’image vérifiée a l’identifiant
`sha256:9c1cf0a0d99cde6a60264cc6c84712be28a4fc1aff51f801df711af3ffc6f692`.
Les options Docker `seccomp=unconfined`, `apparmor=unconfined` et
`systempaths=unconfined` permettent les espaces de noms imbriqués dans ce
conteneur. L’exécution utilise `--network none` et `--cap-drop=ALL`, avec
seulement les deux binaires de test montés en lecture seule. La commande
minimale Bubblewrap réussit avec `RLIMIT_NPROC=1024`. Le magasin de
certificats Ubuntu permet l’initialisation du proxy TLS du harnais.

Pour `5fbd34e`, avec `ARGENTIC_REQUIRE_BWRAP=1`, les 24 tests du binaire
`workspace_tools` passent en 5,77 s. Les 14 tests du runtime filtrés par
`shell` passent en 8,82 s. Les cas incluent le contrôle des connexions
par le proxy et la fermeture du namespace avant la fin physique.
Les suites ont tourné en série sur des serveurs locaux. macOS et Windows
restent à vérifier pour la phase 2.

Après l’ajout du contrôle sur la requête préparée, les mêmes suites
ont repassé dans cette image avec `ARGENTIC_REQUIRE_BWRAP=1`.
`workspace_tools` termine ses 24 tests en 5,99 s. La sélection
`shell` du runtime termine ses 14 tests en 8,78 s.

Après la correction de la rétention du superviseur, les 14 tests
shell du runtime passent dans la même image en 10,47 s. Les 24 tests
de `workspace_tools` passent en 7,18 s.

Le décodage de l’historique inactif avait une limite sur les messages
conservés, mais aucune sur la taille du JSON après décompression. Le
décodeur est maintenant borné. Lorsqu’une sérialisation dépasse cette
limite, l’historique reste dans sa représentation en mémoire.
