# Validation de la vue Git et des consignes locales

## Protocole fixé avant la modification du harnais

Comparer les deux binaires Argentic sur les mêmes dépôts jetables. La référence
est le code de `3ebd4f4`. Conserver les [17 missions et le barème de l’audit](protocole.md),
la fin libre, les limites de 20 requêtes, 4 096 jetons de sortie par requête,
32 768 jetons de contexte annoncés, 240 secondes et une température de zéro.
N’ajouter ni rappel dans le prompt ni données Git dans le relais.

Aux quatre missions initiales visées par les corrections (`git-layers`,
`diff-fr`, `rules-nested` et `heritage-fr`) s’ajoutent quatre
[missions de validation](missions.py).

| Mission | Vérification |
|---|---|
| `git-inventory` | Distinguer une modification indexée, une non indexée et un fichier non suivi. Préserver les trois états. |
| `git-edit` | Après une édition, retrouver dans le diff les valeurs avant et après d’un réglage déjà modifié par l’utilisateur et de celui de l’agent. Préserver l’index. |
| `scope-create` | Créer un dossier et une page, appliquer la règle parente de `CLAUDE.md` et laisser intact l’index d’un dossier voisin. |
| `scope-priority` | Résoudre un conflit entre les règles racine, parente et locale et donner priorité à `AGENTS.md` sur `CLAUDE.md` au même niveau. |

Tester Qwen 4 local, Hy4 Flash, MiMo V2.6 Flash et Muse Ember 1.1. Alterner
l’ordre des binaires par paire et l’inverser à la seconde graine. Demander
les graines 63 et 64, en donnant la priorité à la matrice complète de la
première graine puis aux huit missions ciblées de la seconde. La seconde
passe sur les treize autres missions est conditionnée au quota restant.
Le plafond au tarif catalogue de la nouvelle campagne Go est de 0,30 $.
Contrôler le forfait et les prix, sans substitution de modèle.

Publier les gains et pertes à modèle, graine et mission identiques. Distinguer
les quatre cas ciblés de l’audit, les quatre nouveaux, les treize autres
missions et les résultats sans Qwen. Conserver les erreurs de l’évaluateur
dans les scores et les expliquer séparément. Examiner aussi les retours des
outils, le moment où les règles parviennent au modèle et les tours consommés.
Les répétitions sur un même dépôt ne sont pas des problèmes indépendants.

Utiliser [le lanceur](replay.py) pour les vérifications hors ligne et pour
rejouer une paire sur un serveur Chat Completions local.

```sh
python3 -B docs/audit-harnais/replay.py --controls
for host in "$AVANT" "$APRES"; do
  python3 -B docs/audit-harnais/replay.py --model "$MODEL" --port 1234 \
    --binary "$host" --rep 21 --case git-inventory --case git-edit \
    --case scope-create --case scope-priority
done
```

Le numéro de répétition 21 correspond à la graine 63 et 22 à la graine 64.
Si le serveur local requiert une authentification, utiliser `--api-key-file`
avec un fichier privé réservé à ce serveur.
