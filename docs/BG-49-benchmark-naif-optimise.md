# BG-49 — Benchmark Spark : corrections après revue

## 1. Objectif et retour du reviewer

Comparer trois modes de lecture pour le **même chiffre d'affaires par pays**, en
mesurant leur performance avec **1, 2 et 4 partitions** :

1. **CSV + `inferSchema`** : inférence automatique puis lecture structurée.
2. **CSV + schéma explicite** : mêmes fichiers CSV sans inférence automatique.
3. **Parquet Bronze + schéma explicite** : lecture colonnaire d'un jeu de données préparé.

L'ajout du deuxième mode distingue le coût de `inferSchema` d'une comparaison
plus générale CSV/Parquet ; l'effet strict du format n'est toutefois pas
complètement isolé, car Parquet vient du pipeline Bronze.

## 2. Sources et périmètre métier

**Livraison J1** :

- CSV : `/data/landing/batch/J1/commandes/*.csv`.
- Parquet Bronze : `/data/bronze/commandes/ingest_date=2026-02-01`.

Les sources contiennent environ **101 200 commandes** après retrait des en-têtes.
**56 lignes mal formées** sont exclues par le contrôle `_corrupt_record`,
dans les deux lecteurs CSV et dans le Parquet Bronze.

La méthode métier commune reprend les règles pertinentes de BG-47 : quantité
entière positive, prix unitaire positif, normalisation des pays, statuts
`SHIPPED`, `COMPLETED`, `RETURNED`, exclusion des annulées, arrondi du prix
unitaire au centime avant multiplication, calcul en centimes entiers, sans
déduplication ni filtre de période.

### Référence de contrôle BG-47

| Indicateur | Valeur attendue |
|---|---:|
| Pays | 10 |
| Commandes valides | 95 280 |
| Chiffre d'affaires | 113 094 928,92 € |

Chaque échauffement et chaque essai sont contrôlés, par **égalité exacte des
agrégats (pays, montant, nombre)**, avec la même référence. Le benchmark
s'arrête en cas de divergence.

## 3. Protocole reproductible v2

- Moteur : Apache Spark 3.5.3 sur YARN.
- 1 exécuteur, **1 cœur** par exécuteur, 1 Go de mémoire exécuteur, 1 Go driver.
- `spark.sql.shuffle.partitions=2`, AQE désactivé.
- Redistribuer les données avec `repartition(1)`, `repartition(2)` ou `repartition(4)`.
- **1 échauffement par configuration**, non compté dans la médiane.
- **3 essais chronométrés par configuration** : 3 modes × 3 nombres de partitions
  × 3 essais = **27 mesures**, plus 9 échauffements.
- Mesurer la préparation de la lecture (dont l'inférence le cas échéant), le
  repartitionnement, le calcul du CA par pays et le `collect()`.
- Conserver les **36 temps individuels** dans `docs/BG-49-mesures-v2.csv` ;
  générer automatiquement un tableau avec les essais et les médianes dans
  `docs/BG-49-resultats-v2.md`.

**Limite importante du parallélisme :** avec un seul cœur pour l'unique
exécuteur, plusieurs partitions ne sont pas traitées en parallèle par ce
même exécuteur. Augmenter leur nombre peut surtout changer le coût des tâches,
du shuffle et de l'ordonnancement. La meilleure valeur est empirique et dépend
de l'environnement ; un benchmark à plusieurs cœurs pourrait conclure autrement.

## 4. Correction des mesures manquantes

Le benchmark initial comparait deux modes, soit **18 essais**.
Son rapport mentionnait une médiane **Parquet / 1 partition = 3,79 s**, mais
**deux des trois temps individuels n'avaient pas été conservés**. Le seul
essai consigné était **3,10 s**. Cette ancienne médiane n'est donc **pas
indépendamment vérifiable** et **ne sert plus de résultat de référence**.

La v2 **refait complètement** la comparaison : les trois temps de Parquet
avec une partition, comme ceux des huit autres configurations, sont enregistrés
et leur médiane recalculée directement à partir de ces observations.

### Résultats v2 et justificatifs

Le benchmark v2 a été **exécuté avec succès sur YARN** : **27 essais mesurés**
et **9 échauffements**, tous conformes à la référence BG-47 (10 pays,
95 280 commandes valides, **113 094 928,92 €**).
Les temps de tous les essais figurent dans [le relevé détaillé](BG-49-resultats-v2.md)
et [les observations CSV](BG-49-mesures-v2.csv). Ces deux fichiers sont joints
au commit comme preuves reproductibles.

| Partitions | CSV avec `inferSchema` | CSV avec schéma explicite | Parquet Bronze |
|---:|---:|---:|---:|
| 1 | 2,979 s | 1,707 s | 1,622 s |
| 2 | 2,339 s | 1,500 s | 1,456 s |
| 4 | 1,807 s | 1,180 s | **1,138 s** |

**Correction de l'ancienne médiane non documentée :** Parquet / 1 partition
présente désormais trois essais traçables : **2,336 s**, **1,622 s** et
**1,153 s**, soit une médiane **1,622 s**. L'ancienne valeur 3,79 s n'est pas
utilisée dans la v2.

## 5. Les trois leviers analysés

1. **Inférence de schéma** : à partitionnement constant, comparer CSV avec
   `inferSchema` à CSV avec schéma explicite.
2. **Format et préparation des données** : à partitionnement constant,
   comparer CSV à schéma explicite à Parquet Bronze explicite. Ce contraste
   n'isole pas le seul codec ou le seul format, car les données Parquet ont déjà
   été préparées dans le pipeline Bronze.
3. **Partitionnement** : à mode de lecture constant, comparer 1, 2 et 4
   partitions. Avec un seul cœur, plus de partitions ne signifie pas plus de
   tâches exécutées simultanément.

À **2 partitions**, les écarts de temps médians observés classent les trois
leviers comme suit : **(1) suppression de l'inférence CSV : 0,839 s**,
**(2) partitionnement Parquet, amplitude entre 1 et 4 partitions : 0,484 s**,
**(3) CSV explicite vers Parquet Bronze : 0,044 s**. Le classement est
**descriptif, non causal** : le troisième contraste inclut la préparation
Bronze et le deuxième compare des configurations de partitionnement, pas un
changement d'algorithme isolé. Les détails figurent dans le rapport v2.

## 6. Variabilité, limites et conclusion

Le premier essai CSV historique a duré **42,07 s**, alors que les autres
étaient nettement plus rapides. Cette valeur pouvait inclure des coûts de
démarrage ou de première lecture : **la cause exacte n'a pas été démontrée**.
Une chauffe préalable évite que la première exécution de chaque configuration
entre dans les trois essais retenus, sans supprimer toute variabilité.

Les temps restent sensibles à la charge YARN, aux caches, à l'ordre fixe des
configurations et aux ressources limitées. Les contrôles comparatifs portent
sur les agrégats, et ne remplacent pas l'intégralité des contrôles de format
sur les lignes CSV brutes de BG-47.

**Conclusion :** sur cet environnement et parmi les neuf configurations
mesurées, **Parquet Bronze avec 4 partitions** obtient la meilleure médiane :
**1,138 s**. À 4 partitions, le passage de CSV `inferSchema` (1,807 s) à
CSV avec schéma explicite (1,180 s) réduit le temps médian de **34,7 %**.
Le passage de ce CSV explicite au Parquet Bronze (1,138 s) apporte un écart
supplémentaire de **3,6 %**. Ces comparaisons restent descriptives et ne
prouvent pas que le seul format Parquet explique l'écart.

La chauffe initiale de **43,500 s** en mode `csv_infer` / 1 partition est
exclue des médianes. Avec **un seul cœur pour l'exécuteur**, les 4 partitions
n'offrent pas quatre traitements simultanés : les écarts peuvent notamment
refléter le découpage des tâches, la gestion du shuffle et les variations de
l'environnement. Un nouveau benchmark serait nécessaire pour généraliser
ces résultats à d'autres volumes ou ressources Spark.
