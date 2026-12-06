
# BG-51 — Cache justifié et compression Parquet (Snappy vs ZSTD)

## 1. Objectif

Évaluer l'intérêt de la mise en cache des données Spark et comparer deux codecs de compression Parquet : Snappy et ZSTD.

## 2. Jeu de données

Source : `/data/bronze/commandes/ingest_date=2026-02-01`

Les lignes corrompues sont exclues. Dix colonnes métier sont conservées.

## 3. Protocole expérimental

Environnement : Apache Spark sur YARN.

### Cache
- Trois traitements sans cache.
- Matérialisation du cache avec MEMORY_AND_DISK.
- Trois réutilisations avec cache.
- Comparaison des temps et du coût total, matérialisation comprise.

### Compression
- Écriture en Parquet Snappy et Parquet ZSTD.
- Mesure de la durée d'écriture.
- Mesure de la taille réelle sur HDFS.
- Trois lectures par codec.
- Vérification de l'égalité des données avec une empreinte calculée sur les dix colonnes.

## 4. Résultats du cache

Nombre de commandes : 101 144.

| Indicateur | Valeur |
|---|---:|
| Sans cache — essai 1 | 1,365 s |
| Sans cache — essai 2 | 3,913 s |
| Sans cache — essai 3 | 0,891 s |
| Médiane sans cache | 1,365 s |
| Matérialisation du cache | 3,771 s |
| Avec cache — essai 1 | 0,992 s |
| Avec cache — essai 2 | 0,661 s |
| Avec cache — essai 3 | 0,694 s |
| Médiane avec cache | 0,694 s |
| Total sans cache | 6,169 s |
| Total avec cache (matérialisation incluse) | 6,119 s |

### Analyse

Le cache réduit le temps médian des réutilisations de 49,11 %.

En revanche, la matérialisation du cache coûte 3,771 secondes.

Sur trois réutilisations, le gain total observé est de
0,050 seconde, soit environ 0,81 %.

Le programme indique donc que le cache est rentable dans
cette exécution, mais l'avantage total est très faible.

La forte variation des durées sans cache, notamment
l'essai à 3,913 secondes, ne permet pas de conclure à une
rentabilité systématique.

Le cache est particulièrement pertinent lorsque les
mêmes données sont réutilisées suffisamment souvent pour
amortir leur coût initial de matérialisation.


## 5. Résultats de compression

| Indicateur | Snappy | ZSTD |
|---|---:|---:|
| Taille HDFS (Mio) | 2,047 | 1,196 |
| Écriture (s) | 3,417 | 1,206 |
| Lecture 1 (s) | 0,900 | 0,855 |
| Lecture 2 (s) | 0,804 | 0,737 |
| Lecture 3 (s) | 0,663 | 0,702 |
| Médiane lecture (s) | 0,804 | 0,737 |
| Vérification des données | OK | OK |

Économie d'espace avec ZSTD : 41,58 % par rapport à Snappy.

Les données sont identiques après compression et relecture.

## 6. Analyse

### Cache

La mise en cache est pertinente lorsque les mêmes données sont réutilisées plusieurs fois.

Dans cette expérience, le gain médian est de 49,11 % et la mise en cache est rentable sur trois réutilisations, coût de matérialisation compris.

### Compression

ZSTD réduit fortement la taille de stockage par rapport à Snappy.

Sur cette exécution, ses temps d'écriture et de lecture sont également plus faibles.

Cependant, les mesures sont sensibles à l'échauffement du moteur Spark, au cache système et à la charge du cluster.

Un seul temps d'écriture par codec ne permet pas de généraliser la comparaison des performances d'écriture.

## 7. Conclusion

BG-51 démontre que :
- La mise en cache peut être justifiée par des réutilisations répétées.
- Le coût initial du cache doit être intégré au calcul de rentabilité.
- ZSTD réduit ici le stockage de 41,58 % par rapport à Snappy.
- Les deux codecs préservent les données métier.

Ces conclusions concernent le jeu de données et la configuration testés.
