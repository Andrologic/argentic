# Effet du chemin affiché dans le prompt

Complément exploratoire du 20 décembre, après les [essais de restitution
et de listes](regressions.md). Dans les arguments des commandes déjà
recueillies, les quatre familles citent parfois le chemin du dépôt hôte.
Plusieurs commandes commencent par un changement vers ce répertoire
suivi de `&&`. Un rejeu contrôlé échoue sur le chemin hôte et réussit
depuis `/workspace`. La comparaison suivante est fixée avant de la lancer.

Comparer l’hôte de `488e9b3` au [prototype Linux](prototypes/racine.patch).
Le second affiche `/workspace` au lieu du chemin absolu de la racine
dans la seule ligne de présentation des outils de fichiers. Limiter le
changement au prompt standard, à une seule racine et au shell disponible.
Les chemins d’accès, les politiques et les commandes exécutées demeurent
inchangés. Vérifier que la première requête est identique après
normalisation de cette seule valeur.

Utiliser [quatre missions](racine.py) en mode libre, avec deux graines
inédites, 91 et 92. L’inventaire Git, la sortie du script et le diagnostic
d’échec proviennent de la série principale. Ajouter un dépôt français
avec un script en sous-dossier à lancer depuis la racine. Garder les
quatre familles, la température, le contexte et les limites de la
[série principale](protocole-regressions.md). Inverser les versions et
l’ordre des modèles à la seconde graine. Les 16 essais locaux et les 48
essais Go représentent 32 paires. Conserver le plafond cumulé de
**0,15 $ catalogue**, y compris les séries antérieures. Arrêter en cas
de frais hors forfait ou de provision insuffisante. Garder les mesures
partielles à part et indiquer les paires manquantes.

Compter séparément la présence du chemin hôte dans une commande et
l’erreur de changement de répertoire observée dans la réponse du shell.
Un chemin de secours jamais emprunté ne constitue pas un échec. Compter
au plus une occurrence par essai pour chacun de ces deux indicateurs.
Vérifier sur les deux binaires le résultat d’une commande imposée sur la
racine annoncée, les chemins acceptés par les outils et les rôles
personnalisés.

Conserver le score historique et les critères de restitution du premier
protocole. Sur la mission inédite, exiger en plus le succès observé du
script en commande directe. Comparer les tours, les appels au shell,
les jetons et les réponses. Pour recommander le changement, exiger une
baisse des erreurs de répertoire dans deux familles hors Qwen, sans perte
de réussite sur les quatre missions ni hausse globale d’entrée de plus
de 5 %. Si les erreurs sont trop rares, conserver la piste comme telle.
