# Panne d'un DataNode (BG-57) : mesures brutes

- **Commande** : `bash scripts/panne_datanode.sh avant | pendant | apres`
- **Cluster** : 3 DataNodes vivants, réplication par défaut 3
- **Détection d'un DataNode mort** : battement toutes les 3 s, revérification toutes les 300 s,
  soit 2 x 300 + 10 x 3 = **630 s** de silence avant que le NameNode déclare le nœud mort.

## 1. Avant la panne (2026-12-06 16:01:46)

Fichier de test `/tmp/bg57/fichier_300mo.bin` (300 Mo aléatoires) écrit en 4460 ms. Copies de chaque bloc :

```
bloc 0 (blk_1073771450) : 134217728 octets, 3 copies vivantes
bloc 1 (blk_1073771451) : 134217728 octets, 3 copies vivantes
bloc 2 (blk_1073771452) : 46137344 octets, 3 copies vivantes
```

Lecture : lisible en 3507 ms, md5 identique à l'original.

État de tout HDFS :

```
Status: HEALTHY
Number of data-nodes:	3
Total blocks (validated):	12606 (avg. block size 61484 B)
Under-replicated blocks:	0 (0.0 %)
Average block replication:	3.0
Missing blocks:		0
Corrupt blocks:		0
```

## 2. Pendant la panne : datanode2 arrêté (début des mesures 2026-12-06 16:03:10)

### 2.1 Dans la première minute (le NameNode ne sait pas encore que le nœud est arrêté)

- DataNodes vus vivants par le NameNode : 3
- Lecture du fichier de test : lisible en 17139 ms, md5 identique à l'original
- Écriture d'un nouveau fichier de 64 Mo : réussie en 5372 ms

Copies du fichier écrit pendant la panne, juste après l'écriture :

```
bloc 0 (blk_1073771454) : 67108864 octets, 2 copies vivantes
```

Les mêmes, 15 s plus tard :

```
bloc 0 (blk_1073771454) : 67108864 octets, 2 copies vivantes
```

### 2.2 Après la détection

- Dernier signal du DataNode reçu à 16:03:02 (heure de Paris)
- Affiché mort par `hdfs dfsadmin -report` à 16:13:44, soit **642 s** après son dernier signal
- Ses blocs retirés par le NameNode (copies du fichier de test < 3) vers 16:18:11, soit **909 s** après son dernier signal
- Blocs sous-répliqués dans tout HDFS : 12606
- DataNodes vivants : 2, morts : 1
- Lecture du fichier de test : lisible en 2962 ms, md5 identique à l'original
- Lecture du fichier écrit pendant la panne : lisible en 1884 ms, md5 identique à l'original

Copies du fichier de test une fois les blocs du nœud retirés :

```
bloc 0 (blk_1073771450) : 134217728 octets, 2 copies vivantes
bloc 1 (blk_1073771451) : 134217728 octets, 2 copies vivantes
bloc 2 (blk_1073771452) : 46137344 octets, 2 copies vivantes
```

État de tout HDFS :

```
Status: HEALTHY
Number of data-nodes:	2
Total blocks (validated):	12606 (avg. block size 61484 B)
Under-replicated blocks:	12606 (100.0 %)
Average block replication:	2.0
Missing blocks:		0
Corrupt blocks:		0
```

## 3. Retour à la normale : datanode2 redémarré (début des mesures 2026-12-06 16:20:59)

- DataNode de nouveau vivant pour le NameNode après **2 s** (3 vivants : oui)
- Plus aucun bloc sous-répliqué après **153 s** (blocs sous-répliqués restants : 0)
- Lecture du fichier de test : lisible en 2487 ms, md5 identique à l'original
- Lecture du fichier écrit pendant la panne : lisible en 1850 ms, md5 identique à l'original

Copies du fichier de test :

```
bloc 0 (blk_1073771450) : 134217728 octets, 3 copies vivantes
bloc 1 (blk_1073771451) : 134217728 octets, 3 copies vivantes
bloc 2 (blk_1073771452) : 46137344 octets, 3 copies vivantes
```

Copies du fichier écrit pendant la panne :

```
bloc 0 (blk_1073771454) : 67108864 octets, 3 copies vivantes
```

État de tout HDFS :

```
Status: HEALTHY
Number of data-nodes:	3
Total blocks (validated):	12606 (avg. block size 61484 B)
Under-replicated blocks:	0 (0.0 %)
Average block replication:	3.0
Missing blocks:		0
Corrupt blocks:		0
```
