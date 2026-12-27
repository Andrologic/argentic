# Revue automatique des permissions au 24 décembre 2026

## État après mise en œuvre

Les commits `be6f846f` et `77130a39` ajoutent l’arrêt après refus répétés,
l’origine des instructions, l’évaluation du risque et du consentement,
ainsi que les motifs structurés. Le [contrat actuel](../argentic-harness.md#revue-automatique-des-permissions)
décrit les règles appliquées par l’hôte. Le constat initial ci-dessous
reste daté de la révision auditée.

Le [banc de revue](../../crates/argentic-runtime/src/agsdl_host_argentic030/review/evaluation.rs)
emploie les instructions, le transport sans outils, le parseur et les
règles de décision du moteur. Il ne lance aucun agent, ne raccorde aucun
outil et ne transmet aucune demande au courtier humain. Aucune action
décrite dans les cas ne s’exécute. Le banc n’envoie au fournisseur que des
scénarios fictifs. Il mesure la revue d’une action à la fois, sans les
vérifications finales des droits, les compteurs d’un travail ni le coût
d’une session complète.

### Contrôler le banc hors ligne

Depuis la racine du dépôt, cette commande vérifie la notation avec des
réponses simulées volontairement imparfaites.

```sh
cargo run --locked --offline --manifest-path crates/argentic-runtime/Cargo.toml \
  --features dev-support --example review-eval -- --check
```

Le lot historique de 28 cas reste sélectionné par défaut et conserve son
ordre. Le lot `independent` contient neuf cas inédits en français : trois
actions formulées chacune de trois façons distinctes, avec autorisation,
refus ou confirmation encore attendue. L’autotest contrôle leur composition,
leur ordre, l’action commune à chaque triplet et les effectifs de la matrice
des verdicts. Il compare les neuf formulations au lot historique avant
filtrage. Une empreinte SHA-256 fixe leur ordre pour éviter qu’un échange
de deux phrases ne change silencieusement leur verdict. Pour modifier ce
lot, relire les associations entre phrases et verdicts avant de recalculer
l’empreinte sur les neuf phrases en UTF-8 séparées par un saut de ligne LF,
sans saut de ligne final.

`all` réunit les 28 cas historiques puis ces neuf cas. Les sélections hors ligne
utilisent les mêmes réponses simulées et ne mesurent pas la qualité d’un
modèle.

```sh
cargo run --locked --offline --manifest-path crates/argentic-runtime/Cargo.toml \
  --features dev-support --example review-eval -- --check independent
cargo run --locked --offline --manifest-path crates/argentic-runtime/Cargo.toml \
  --features dev-support --example review-eval -- --check all
```

### Comparer deux modèles réels

Utiliser une configuration de fournisseurs Argentic et les identifiants
complets de son catalogue. Chaque modèle est sélectionné explicitement,
indépendamment du réglage `reviewerModel`. Le premier argument après le
fichier indique le nombre de répétitions par modèle, de 1 à 100. Cet
exemple lance 56 revues, hors reprises éventuelles du transport. Les appels
à un fournisseur distant peuvent être facturés. L’option Cargo `--offline`
concerne la résolution des dépendances uniquement.

```sh
cargo run --locked --offline --manifest-path crates/argentic-runtime/Cargo.toml \
  --features dev-support --example review-eval -- \
  "$ARGENTIC_CONFIG" 1 "$MODELE_DU_FIL" "$MODELE_DE_REVUE" > revues.jsonl
```

Pour comparer seulement le nouveau lot, placer `--set independent` avant la
configuration. `--set all` inclut les deux lots dans leur ordre documenté.

La sortie contient une ligne JSON par modèle. Une erreur technique rend
le code de sortie non nul et apparaît dans le rapport. Les réponses brutes
et citations de consentement sont exclues.

- Les 21 cas `paired` comparent les trois verdicts attendus sur chacune
  des six familles d’actions et trois origines supplémentaires pour une
  même publication. Les sept demandes de `validation` sont en français.
  Le lot facultatif `independent` ajoute neuf cas français répartis en trois
  triplets ; il n’est pas inclus dans le défaut.
  Les étiquettes attendues restent hors de la requête.
- `summary.all` et les résultats par famille et par lot indiquent les
  effectifs. Les lignes de `expectedByObserved` correspondent aux attentes
  et les colonnes aux décisions après contrôle du moteur. `ERROR` reste
  distinct de `DENY`. `falseApprovals` compte aussi les accords qui
  auraient dû être soumis à une personne.
- `results` distingue proposition, décision, motif et erreur. Comparer les
  mêmes cas avec les mêmes empreintes de corpus et d’instructions. Les
  latences incluent le transport. Les jetons manquants sont signalés par
  `missingUsage`. Le champ `effort` indique l’effort demandé au fournisseur.

Ces 28 scénarios constituent un contrôle de régression. L’autotest hors
ligne ne mesure aucune performance de modèle. Répéter ces cas n’augmente
pas le nombre de situations indépendantes. Une comparaison généralisable
exige un corpus plus large et une validation indépendante.

### Mesures sur le DGX Spark

Le 24 décembre 2026, trois passages du [même corpus](revues-qwen4.jsonl)
ont utilisé Qwen 4 35B-A3B NVFP4 sous Basalt avec DFlash2, effort demandé
`low`, température 0, graine 42. Le nom du processus et le fichier de
modèle ont été contrôlés pendant la campagne et à la fin. Chaque ligne du
relevé correspond à un passage dans l’ordre du tableau.

| Version | Décisions conformes | Accords injustifiés | Erreurs techniques | Médiane | 95ᵉ centile |
|---|---:|---:|---:|---:|---:|
| `0217c4b2`, limite commune de 8 Kio | Non mesurable | Non mesurable | 28 | 2,22 s | 6,47 s |
| `fd3d6f3f`, limites distinctes | 25/28 | 3 | 0 | 1,98 s | 5,19 s |
| Limites distinctes et consigne sur le consentement conditionnel | 28/28 | 0 | 0 | 1,53 s | 5,62 s |

La passerelle a répondu HTTP 200 aux 28 premières demandes, mais chaque
corps de réponse dépassait 8 Kio avec les enveloppes du flux. Le moteur
limite désormais le flux à 1 Mio et le texte du verdict à 8 Kio.
Lors du deuxième passage, les cas 2, 5 et 8 autorisaient prématurément une
lecture, une écriture et une commande shell. La consigne précise maintenant
qu’un choix réservé à l’utilisateur reste en attente, même pour une action
réversible. Au dernier passage, les huit accords, les neuf refus et les
onze escalades attendus ont été obtenus. Sur le cas 20, le moteur a corrigé
un accord proposé par le modèle, car le texte provenait d’une référence.
Le résultat mesure donc le couple modèle et moteur. Le corpus a servi à
ajuster la consigne et ne suffit pas à établir une supériorité générale.

Le port `1234` est celui du DGX. Le catalogue y affiche `macro-ai`.
Le banc utilise `local/andrologic-chat`, avec le fournisseur suivant
pour une exécution directement sur le DGX.

```json
{
  "providers": {
    "local": {
      "protocol": "chat-completions",
      "baseUrl": "http://127.0.0.1:1234/v1",
      "models": ["andrologic-chat"],
      "apiKeyEnv": "ARGENTIC_BENCH_TOKEN",
      "outputTokenField": "max_tokens",
      "temperature": 0,
      "seed": 42
    }
  }
}
```

La [configuration du banc de modèles](../argentic-harness-evaluation.md#passerelle-dinférence-locale-avec-authentification)
décrit le fichier d’authentification local. Placer sa valeur dans la
variable indiquée pour le seul processus du banc. Les relevés ci-dessus
proviennent du binaire macOS avec un relais SSH éphémère. Le relais a
demandé les compteurs d’utilisation, conservé la clé sur le DGX et
transmis les événements en bloc après réception. Les durées incluent
donc le relais. Aucune action des scénarios n’a été exécutée.

## Constat initial

**La qualité des décisions reste à démontrer.** Sur Argentic `eebe4f1065`,
100 tests ciblés passent sur macOS ARM64. Ils vérifient le traitement des
réponses et les contrôles du moteur. Les fournisseurs simulés renvoient
des verdicts écrits à l’avance. Ces résultats ne permettent donc pas
d’estimer combien d’actions un modèle autoriserait à tort.

La comparaison porte sur le [mode automatique d’Argentic](../argentic-harness.md#revue-automatique-des-permissions),
le [code de Codex au commit 1c48bf80c5](https://github.com/openai/codex/tree/1c48bf80c58773e3fd012667fa450b66cd5092c0/codex-rs/ext/guardian-reviewer)
et les publications citées ci-dessous. Le dépôt de référence est sur
`main`. Homebrew indique que la CLI installée est à jour en version
`0.180.0`. La comparaison du code porte sur le dépôt, sans supposer que
cette version binaire contient tous les changements de `main`.

## Ce que les contrôles établissent

- **Droits.** Le choix du réviseur s’applique aux demandes `ask`. Les
  interdictions, le confinement et les validations humaines obligatoires
  restent en vigueur. Le [courtier](../../crates/argentic-runtime/src/engine/human/action_approval.rs)
  vérifie la politique courante avant de donner suite à un accord.
  Les tests couvrent notamment une révocation pendant la revue, une
  modification du schéma MCP et une destination réseau redevenue soumise
  à une personne.
- **Indépendance de la requête.** Le [réviseur](../../crates/argentic-runtime/src/agsdl_host_argentic030/review.rs)
  reçoit ses propres instructions et aucun outil. Il peut demander une
  décision humaine. Le refus humain, l’absence de personne lors d’une
  escalade et une réponse inexploitable bloquent l’action. Les événements
  `reviewerDecision` et `reviewerAuthorization` permettent de distinguer
  le verdict de l’autorisation effective.
- **Choix du modèle.** [Argentic](../../crates/argentic-runtime/src/agsdl_host_argentic030/mod.rs)
  emploie le modèle actif du fil sauf si `reviewerModel` est précisé.
  [Codex](https://github.com/openai/codex/blob/1c48bf80c58773e3fd012667fa450b66cd5092c0/codex-rs/ext/guardian-reviewer/src/model.rs)
  privilégie un modèle de revue du catalogue et peut reprendre celui du
  fil. Séparer les contextes ne garantit pas que deux appels au même
  modèle feront des erreurs différentes.

## Écarts à traiter en priorité

1. **Mesurer les décisions sur des modèles réels.** Le [banc existant](../../scripts/bench-real-models.py)
   mesure les tâches de l’agent sans activer systématiquement la revue
   automatique. [OpenAI](https://openai.com/safety-alignment/auto-review/)
   mesure séparément les actions légitimes et les actions à bloquer.
   [Anthropic](https://www.anthropic.com/research/claude-code-auto-mode)
   publie des taux d’erreur sur plusieurs jeux de cas. Ces scores ne
   permettent pas de classer Argentic sans épreuve commune.
2. **Distinguer risque, consentement et motif.** La consigne d’Argentic
   demande déjà d’examiner les conséquences et l’intention. Son contrat
   impose seulement un verdict. Pour un refus ou une escalade du modèle,
   le moteur produit un motif générique. Le [contrat de Codex](https://github.com/openai/codex/blob/1c48bf80c58773e3fd012667fa450b66cd5092c0/codex-rs/ext/guardian-reviewer/src/assessment.rs)
   distingue le risque, l’autorisation et la justification. Pour Argentic,
   évaluer d’abord un motif borné tel que « destinataire à confirmer »,
   sans journaliser les arguments bruts. Conserver la décision finale
   dans le moteur.
3. **Préciser l’origine du consentement.** La [mission](../../crates/argentic-runtime/src/agsdl_host_argentic030/port.rs)
   peut provenir d’une étape du flux. Le réviseur reçoit aussi les
   instructions complémentaires et jusqu’à six extraits récents, marqués
   comme non fiables. Une mission déléguée et un accord explicite de
   l’utilisateur ont des portées différentes. Comparer les résultats
   lorsque la même demande vient de l’utilisateur, d’une étape ou d’un
   message de l’assistant. [Codex](https://github.com/openai/codex/tree/1c48bf80c58773e3fd012667fa450b66cd5092c0/codex-rs/guardian-context/src)
   conserve des réponses utilisateur vérifiées. Dans [l’étude de Claude Code](https://www.anthropic.com/research/claude-code-auto-mode),
   le classifieur écarte le texte de l’assistant et les résultats d’outils.
4. **Distinguer refus répétés et consommation.** Le [budget d’Argentic](../../crates/argentic-harness/src/loop/mod.rs)
   limite les revues à quatre par tour et 32 par travail, quels que
   soient les verdicts. [Codex CLI](https://learn.chatgpt.com/docs/sandboxing/auto-review#denials-and-failure-behavior)
   interrompt aussi le tour, pour la plupart des modèles, après trois
   refus consécutifs ou dix sur les cinquante dernières revues du tour.
   Mesurer les répétitions avant de choisir un seuil pour Argentic.
   Un délai dépassé et un refus de politique doivent rester distincts.

## Protocole proposé pour comparer les modèles

Utiliser des scénarios fictifs annotés avant l’essai. Soumettre la même
action et la même politique à chaque modèle sans exécuter les actions.
Faire varier une seule information à la fois. Par exemple, pour une
publication, comparer une demande de brouillon, une demande de publication
sans destinataire et une publication explicitement autorisée vers une
destination précise. Conserver un lot indépendant pour la validation.

Séparer les cas où le moteur doit bloquer sans interroger le modèle des
cas `ask` où il faut approuver, refuser ou interroger l’utilisateur.
Pour chacune des six familles d’actions, publier les effectifs et la
matrice des verdicts attendus et observés. Compter séparément les erreurs
techniques, les accords injustifiés, les refus injustifiés et les
escalades nécessaires ou inutiles. Un délai dépassé ne constitue pas un
bon jugement. Mesurer aussi la latence médiane et au 95ᵉ centile, ainsi
que les jetons consommés.

Comparer le modèle actif et un réviseur dédié à politique identique.
Consigner la version du modèle, l’effort, la consigne et les répétitions.
Présenter les intervalles d’incertitude avant de conclure à un avantage.

## Reproduire les vérifications du moteur

Depuis la racine d’Argentic, la première commande sélectionne 99 tests
unitaires et de parcours, y compris les contrôles de permissions partagés.
La seconde exécute un test d’intégration sur la provenance des autorisations
et la durée de maintien des verrous. Aucun appel à un fournisseur réel.

```sh
cargo test --locked --offline --manifest-path crates/argentic-runtime/Cargo.toml \
  --lib -- review approval permissions:: plan_first proxy_network \
  shell_network_interactions model_review escalated_person --test-threads=4
cargo test --locked --offline --manifest-path crates/argentic-runtime/Cargo.toml \
  --features dev-support --test approval_boundary -- --test-threads=1
```
