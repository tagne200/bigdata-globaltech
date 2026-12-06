# BG-49 — Résultats du nouveau benchmark (v2)

Généré automatiquement à partir des durées observées sur Spark/YARN ; une chauffe par configuration, puis trois essais retenus.

## Toutes les mesures (en secondes)

| Partitions | Lecture | Chauffe (hors médiane) | Essai 1 | Essai 2 | Essai 3 | Médiane |
|---:|---|---:|---:|---:|---:|---:|
| 1 | CSV + inferSchema | 43.500 | 5.407 | 2.979 | 2.310 | **2.979** |
| 1 | CSV + schéma explicite | 2.498 | 1.848 | 1.489 | 1.707 | **1.707** |
| 1 | Parquet + schéma explicite | 2.753 | 2.336 | 1.622 | 1.153 | **1.622** |
| 2 | CSV + inferSchema | 2.720 | 2.434 | 2.091 | 2.339 | **2.339** |
| 2 | CSV + schéma explicite | 2.322 | 1.821 | 1.476 | 1.500 | **1.500** |
| 2 | Parquet + schéma explicite | 1.408 | 1.479 | 1.456 | 1.455 | **1.456** |
| 4 | CSV + inferSchema | 2.348 | 1.807 | 2.178 | 1.801 | **1.807** |
| 4 | CSV + schéma explicite | 1.181 | 1.255 | 1.168 | 1.180 | **1.180** |
| 4 | Parquet + schéma explicite | 0.959 | 0.918 | 1.225 | 1.138 | **1.138** |

## Décomposition des leviers, à 2 partitions

Les écarts ci-dessous sont descriptifs ; les comparaisons CSV/Parquet incluent aussi les différences de préparation Bronze et de format.

| Rang par impact absolu | Levier | Écart observé (s) |
|---:|---|---:|
| 1 | Suppression de l'inférence CSV | +0.839 |
| 2 | Variation de partitionnement en mode Parquet (écart max-min) | +0.484 |
| 3 | CSV explicite vers Parquet explicite (format + pipeline Bronze) | +0.044 |

Écart positif pour les deux premiers leviers : la deuxième option est plus rapide ; écart négatif : elle est plus lente. Pour le partitionnement, l'écart est une amplitude, pas un gain causal.

## Configuration la plus rapide

**Parquet + schéma explicite ; 4 partition(s) ; médiane 1.138 s** parmi les configurations testées.

## Contrôle métier et limites

- Les **27 mesures** et les **9 chauffes** ont été comparées à la même référence.
- Référence BG-47 : **10 pays, 95 280 commandes valides, 113 094 928,92 €**.
- Un seul exécuteur avec **un seul cœur** : une augmentation du nombre de partitions ne donne pas de parallélisme supplémentaire pour les tâches sur cet exécuteur, elle peut surtout changer les coûts de shuffle et d'ordonnancement.
- La vérification métier est réalisée sur les agrégats par pays ; elle ne remplace pas le contrôle exhaustif du CSV brut de BG-47.
- Trois essais par configuration restent sensibles à la charge de YARN et aux effets de cache.

La médiane historique de **3,79 s** pour Parquet à une partition n'avait pas deux essais consignés : elle n'est **pas utilisée** dans ces résultats v2.

Fichier source des observations : `docs/BG-49-mesures-v2.csv`.
