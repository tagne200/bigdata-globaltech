# BG-50 — Diagnostic et correction du skew sur P00042

## 1. Objectif

Identifier le déséquilibre de répartition des commandes sur la clé `product_id`, puis comparer deux stratégies de correction :
- Le salting.
- Le Broadcast Join.

La jointure classique sert de référence.

## 2. Sources

Livraison J1 :
- Commandes : `/data/bronze/commandes/ingest_date=2026-02-01`
- Produits : `/data/bronze/produits/ingest_date=2026-02-01`

Les lignes signalées comme corrompues sont exclues.

Le référentiel produits est ramené à une ligne par `product_id` pour éviter de multiplier les commandes lors des jointures.

## 3. Diagnostic du skew

| Indicateur | Valeur |
|---|---:|
| Produit le plus fréquent | P00042 |
| Commandes de P00042 | 25 286 |
| Médiane des commandes par produit | 79 |
| Ratio maximum / médiane | 320,08 |

### Répartition des commandes sur huit partitions

| Partition | Nombre de lignes |
|---|---:|
| 0 | 9 026 |
| 1 | 7 768 |
| 2 | 8 659 |
| 3 | 11 070 |
| 4 | 14 800 |
| 5 | 31 602 |
| 6 | 6 236 |
| 7 | 11 983 |

La partition 5 concentre le plus grand nombre de lignes.

Le ratio maximum / médiane des tailles de partitions est d'environ 3,14.

Le ratio de 320,08 concerne la fréquence des clés produit, et non les tailles de partitions.

Le profilage antérieur du projet relevait 25 041 commandes pour P00042, une médiane de 78 et un ratio d'environ 321. Les différences de périmètre doivent être prises en compte.

## 4. Méthodes comparées

### Jointure classique

Jointure interne sur `product_id`, sans broadcast automatique et avec AQE désactivé.

### Salting

P00042 est réparti entre huit sous-clés calculées par hachage de `order_id`.

Le référentiel du produit concerné est répliqué sur ces huit sous-clés pour permettre la jointure.

Répartition mesurée :

| Salt | Commandes |
|---|---:|
| 0 | 3 163 |
| 1 | 3 084 |
| 2 | 3 121 |
| 3 | 3 178 |
| 4 | 3 093 |
| 5 | 3 267 |
| 6 | 3 091 |
| 7 | 3 289 |

La distribution est nettement plus équilibrée entre les huit sous-clés.

### Broadcast Join

Le petit référentiel produits est diffusé aux exécuteurs Spark avec `F.broadcast()`.

Cette méthode évite de redistribuer la grande table des commandes pour la jointure.

## 5. Protocole expérimental

- Apache Spark sur YARN.
- Huit partitions de shuffle.
- AQE désactivé.
- Broadcast automatique désactivé.
- Trois répétitions par méthode.
- Une exécution d'échauffement par méthode.
- Mêmes sources et même calcul métier.
- Mesure de la durée de jointure et d'agrégation par famille de produits.
- Vérification de l'égalité des résultats métier.

## 6. Résultats

| Méthode | Essai 1 | Essai 2 | Essai 3 | Médiane |
|---|---:|---:|---:|---:|
| Classique | 1,48 s | 1,10 s | 0,81 s | 1,10 s |
| Salting | 1,32 s | 1,07 s | 1,51 s | 1,32 s |
| Broadcast | 0,73 s | 0,76 s | 0,61 s | 0,73 s |

Résultats métier :
- Commandes jointes : 100 876.
- Résultats agrégés identiques pour les trois méthodes.
- Vérification d'égalité : OK.

## 7. Analyse

Le salting répartit correctement la clé fortement déséquilibrée, mais n'améliore pas le temps d'exécution dans cette expérience.

Par rapport à la jointure classique, sa médiane augmente de 20 %.

Le Broadcast Join est le plus rapide :
- Médiane : 0,73 seconde.
- Réduction du temps de 33,6 % par rapport à la jointure classique.

Cette amélioration est cohérente avec l'utilisation d'un petit référentiel produits diffusé aux exécuteurs.

## 8. Limites

Les mesures sont réalisées sur un volume J1 limité, avec trois répétitions.

La charge du cluster, les effets de cache et l'ordre des essais peuvent influencer les durées.

Le salting ajoute un coût de hachage et de réplication du produit déséquilibré.

Le diagnostic des fréquences par clé ne constitue pas à lui seul une mesure des durées des tâches Spark.

Le programme vérifie l'égalité des résultats agrégés par famille, mais pas encore chaque ligne jointe individuellement.

## 9. Conclusion

Les deux stratégies de correction ont été implémentées et comparées à la jointure classique.

Le salting équilibre la distribution de P00042, mais ne réduit pas la durée dans ce contexte.

Le Broadcast Join obtient la meilleure performance observée, avec une médiane de 0,73 seconde.

Pour ce jeu de données et ce référentiel de petite taille, le Broadcast Join constitue le choix le plus performant parmi les configurations testées.
