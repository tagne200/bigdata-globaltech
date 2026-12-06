# BG-48 — Comparaison Hadoop MapReduce et Apache Spark

## 1. Objectif

Comparer deux implémentations du même traitement de données : le calcul du chiffre d'affaires brut par pays, accompagné de compteurs de qualité.

- **BG-46 :** Hadoop Streaming avec Mapper, Combiner et Reducer Python.
- **BG-47 :** Apache Spark avec l'API DataFrame et les fonctions natives PySpark.

La comparaison porte sur les temps d'exécution, les volumes traités et la simplicité du code.

## 2. Méthodologie

Les deux traitements utilisent les mêmes fichiers CSV J1 présents dans HDFS, avec les mêmes règles métier : contrôle du format, des quantités, des prix, des pays et des statuts ; exclusion des commandes annulées ; calcul monétaire en centimes entiers.

Chaque traitement a été exécuté trois fois sur YARN.

La médiane est retenue comme indicateur principal de durée. Les chiffres d'affaires et les compteurs ont également été vérifiés.

## 3. Comparaison des performances

| Exécution | Hadoop MapReduce | Apache Spark |
|---|---:|---:|
| 1 | 83 s | 41,03 s |
| 2 | 81 s | 36,87 s |
| 3 | 60 s | 48,65 s |
| **Médiane** | **81 s** | **41,03 s** |

Les durées classées de MapReduce sont 60, 81 et 83 secondes. Sa médiane est de 81 secondes.

Les durées classées de Spark sont 36,87, 41,03 et 48,65 secondes. Sa médiane est de 41,03 secondes.

La durée médiane observée de Spark est inférieure d'environ **49,3 %** à celle de MapReduce, soit un facteur de vitesse d'environ **1,97**.

## 4. Comparaison des résultats métier

| Indicateur | MapReduce | Spark |
|---|---:|---:|
| Lignes lues | 101 203 | 101 203 |
| En-têtes CSV | 3 | 3 |
| Commandes valides | 95 280 | 95 280 |
| Commandes annulées | 5 088 | 5 088 |
| Lignes invalides | 832 | 832 |
| Pays en sortie | 10 | 10 |
| CA total | 113 094 928,92 € | 113 094 928,92 € |

Les deux implémentations produisent les mêmes montants pour chacun des dix pays.

**Contrôle de conservation :**

3 + 5 088 + 832 + 95 280 = 101 203 lignes.

## 5. Comparaison de la simplicité du code

Les lignes de code ont été comptées selon une même règle : lignes non vides, commentaires et documentation inclus, fichiers de tests exclus.

| Fichier | Lignes non vides |
|---|---:|
| MapReduce — Mapper | 87 |
| MapReduce — Reducer | 43 |
| MapReduce — Script Bash | 66 |
| **Total MapReduce** | **196** |
| **Total Spark** | **182** |

Spark utilise un programme principal unique, tandis que Hadoop Streaming nécessite plusieurs composants explicites.

Le traitement MapReduce représente 130 lignes de Python métier et 66 lignes de script Bash.

Le programme Spark représente 182 lignes non vides.

La différence globale est de 14 lignes en faveur de Spark, soit environ 7,1 %.

Ce résultat doit être nuancé : le lancement de Spark repose sur une commande `spark-submit`, qui n'est pas comptabilisée comme fichier de code. Le nombre de lignes ne suffit pas, à lui seul, à évaluer la lisibilité ou la maintenabilité.

## 6. Analyse technique

### Hadoop MapReduce

Le Mapper lit et valide les commandes, puis émet des paires pays/montant. Le Combiner effectue une pré-agrégation locale avant le transfert des données. Le Reducer réalise l'agrégation finale.

Sur J1, le Combiner réduit les 95 280 enregistrements intermédiaires à 30 enregistrements transmis au Reducer.

Les compteurs Hadoop permettent de suivre les anomalies de qualité.

### Apache Spark

Spark utilise des transformations DataFrame, des expressions SQL natives et un `groupBy` pour calculer les agrégats.

Les compteurs de qualité sont produits par des agrégations distribuées. La sortie est enregistrée en Parquet dans HDFS.

Les deux traitements utilisent la même source brute, sans dédoublonnage ni filtrage de période.

## 7. Limites de la comparaison

Cette étude constitue un benchmark exploratoire et non une mesure de performance exhaustive.

Les principales limites sont :

- Les exécutions ont été réalisées à des moments différents.
- Les durées des deux programmes ne couvrent pas exactement les mêmes étapes de démarrage et de restitution des résultats.
- Spark utilise un exécuteur configuré avec un cœur et 1 Go de mémoire, tandis que MapReduce lance trois tâches Map et une tâche Reduce.
- Les effets de cache, de démarrage du cluster et de charge système n'ont pas été contrôlés systématiquement.
- Trois mesures par technologie restent un échantillon limité.
- Le nombre de lignes de code ne mesure pas directement la complexité de maintenance.

Une comparaison plus rigoureuse nécessiterait un chronométrage externe commun, des essais alternés et des conditions de ressources mieux harmonisées.

## 8. Conclusion

Les deux implémentations ont produit des résultats métier identiques sur les données J1.

Dans les conditions observées, Spark présente une durée médiane inférieure à MapReduce : **41,03 secondes contre 81 secondes**.

Spark permet également d'exprimer la validation et les agrégations dans un programme principal unique, tandis que MapReduce rend explicites les étapes Mapper, Combiner et Reducer.

Cette expérimentation montre l'intérêt des API DataFrame pour développer des traitements analytiques, sans conclure que Spark est systématiquement plus rapide pour toutes les charges de travail.