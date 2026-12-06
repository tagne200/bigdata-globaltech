# BG-49 — Benchmark Spark : version naïve vs optimisée

## 1. Objectif

Comparer les performances d'un même calcul de chiffre d'affaires par pays avec Apache Spark, en faisant varier :

- Le format de lecture : CSV avec `inferSchema` ou Parquet avec schéma explicite.
- Le nombre de partitions : 1, 2 et 4.
- Le nombre de répétitions : 3 par configuration.

L'objectif est d'identifier une configuration performante sans modifier les résultats métier.

## 2. Sources de données

**Livraison :** J1

- CSV : `/data/landing/batch/J1/commandes/*.csv`
- Parquet Bronze : `/data/bronze/commandes/ingest_date=2026-02-01`

Les deux sources contiennent **101 200 enregistrements**. La comparaison des colonnes métier a confirmé leur équivalence après harmonisation des prix.

Les 56 lignes présentant des anomalies de format sont exclues dans les deux versions.

## 3. Règles métier

Le calcul reprend les principales règles de BG-47 :

- Quantité entière strictement positive.
- Prix unitaire strictement positif.
- Normalisation des pays.
- Statuts autorisés : `SHIPPED`, `COMPLETED`, `RETURNED`.
- Exclusion des commandes annulées.
- Arrondi du prix unitaire au centime avant multiplication.
- Calcul des montants en centimes entiers.
- Aucune déduplication et aucun filtre de période.

Les anomalies de format sont identifiées lors de la lecture des données et exclues avant le calcul.

### Validation de référence BG-47

| Indicateur | Valeur obtenue |
|---|---:|
| Pays | 10 |
| Commandes valides | 95 280 |
| Chiffre d'affaires total | 113 094 928,92 € |
| Contrôle métier | OK |

Les 18 exécutions produisent les mêmes résultats métier au sein du benchmark.

## 4. Environnement et protocole

**Moteur :** Apache Spark 3.5.3 avec YARN.

**Ressources configurées :**

- 1 exécuteur Spark.
- 1 cœur par exécuteur.
- 1 Go de mémoire pour l'exécuteur.
- 1 Go de mémoire pour le driver.
- `spark.sql.shuffle.partitions=2`.
- Exécution adaptative désactivée.

Chaque mesure englobe la préparation de la lecture, le repartitionnement explicite, le calcul du chiffre d'affaires et l'action `collect()`.

Les essais ont été exécutés successivement dans une même application Spark.

La mesure retenue pour chaque configuration est la **médiane de trois exécutions**.

## 5. Résultats

| Partitions | CSV naïf — médiane | Parquet optimisé — médiane |
|---|---:|---:|
| 1 | 5,93 s | 3,79 s |
| 2 | 3,36 s | 1,85 s |
| 4 | 4,62 s | 1,95 s |

### Mesures individuelles disponibles

**CSV naïf**

| Partitions | Essai 1 | Essai 2 | Essai 3 |
|---|---:|---:|---:|
| 1 | 42,07 s | 5,93 s | 3,59 s |
| 2 | 4,66 s | 2,76 s | 3,36 s |
| 4 | 2,89 s | 6,28 s | 4,62 s |

**Parquet optimisé**

| Partitions | Essai 1 | Essai 2 | Essai 3 |
|---|---:|---:|---:|
| 1 | Non relevé | Non relevé | 3,10 s |
| 2 | 1,50 s | 2,09 s | 1,85 s |
| 4 | 2,88 s | 1,95 s | 1,70 s |

La médiane Parquet à 1 partition, **3,79 s**, a bien été affichée dans le journal d'exécution.

## 6. Analyse

### Influence du format

Parquet est plus rapide que CSV dans les trois configurations testées.

À deux partitions, le temps médian passe de **3,36 s** pour CSV à **1,85 s** pour Parquet, soit une réduction d'environ **44,9 %**.

Le format Parquet présente notamment un avantage pour la lecture des colonnes nécessaires au traitement. Le CSV avec `inferSchema` implique un travail supplémentaire d'inférence des types.

### Influence du partitionnement

Le meilleur nombre de partitions observé est **2** pour la lecture Parquet.

Passer de 2 à 4 partitions augmente légèrement sa médiane, de 1,85 à 1,95 seconde.

Le partitionnement implique des coûts de redistribution des données. Un nombre plus élevé de partitions ne garantit donc pas un meilleur temps d'exécution, particulièrement avec un seul cœur d'exécuteur.

### Variabilité des mesures

La première exécution CSV a duré 42,07 secondes, soit beaucoup plus que les répétitions suivantes.

Cet écart peut notamment être lié à des effets d'initialisation, de première lecture et à la charge de l'environnement. Les données disponibles ne permettent pas d'en isoler précisément la cause.

L'utilisation de la médiane limite l'influence de cette mesure exceptionnellement élevée.

## 7. Limites méthodologiques

Les deux versions utilisent des formats différents, des procédures de lecture différentes et une exclusion des anomalies de format.

Le benchmark mesure donc l'effet de ces choix combinés ; il ne permet pas d'attribuer tout le gain au seul format Parquet.

Les mesures sont réalisées sur un volume d'environ 101 200 lignes et avec des ressources limitées.

Le repartitionnement explicite ajoute un coût de *shuffle* à chaque exécution.

Les configurations ont été testées dans un ordre fixe, ce qui peut introduire des effets de cache ou de réchauffement.

Enfin, la vérification des agrégats de référence ne constitue pas un test exhaustif de toutes les catégories d'anomalies de BG-47.

## 8. Conclusion

Sur ce jeu de données et dans cet environnement, la meilleure configuration mesurée est :

**Lecture Parquet avec schéma explicite et 2 partitions : médiane de 1,85 seconde.**

Elle obtient un temps médian inférieur d'environ 44,9 % à celui de la meilleure configuration CSV observée.

Le benchmark montre l'intérêt du stockage colonnaire et de la mesure empirique du partitionnement, tout en conservant les résultats métier attendus.

Ce choix doit être réévalué en cas de changement du volume de données, des ressources Spark ou de la charge du cluster.