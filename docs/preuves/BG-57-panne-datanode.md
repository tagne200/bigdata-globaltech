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

## 4. Panne pendant un job Spark

Rejeu de l'ingestion bronze de J1 sur YARN (idempotent, BG-25). Le job « reference » tourne avec
3 DataNodes ; pendant le job « panne », le script arrête datanode2 en plein job.

### Job « reference » : 17:18:41 à 17:19:13, 32 s, code retour 0

- Application YARN : application_1796551111068_0008
- Lignes mentionnant un DataNode injoignable (exceptions comprises) dans les journaux YARN : 0
- Tâches relancées par Spark : 0

```
BILAN source=commandes livraison=J1 ingest_date=2026-02-01 lues=101200 mal_formees=56 ecrites=101200 total_table=101200
BILAN source=produits livraison=J1 ingest_date=2026-02-01 lues=592 mal_formees=0 ecrites=592 total_table=592
BILAN source=clients livraison=J1 ingest_date=2026-02-01 lues=5127 mal_formees=0 ecrites=5127 total_table=5127
BILAN source=logs_web livraison=J1 ingest_date=2026-02-01 lues=50000 mal_formees=0 ecrites=50000 total_table=50000
```

### Job « panne » : 17:24:28 à 17:25:00, 32 s, code retour 0

- Application YARN : application_1796551111068_0009
- Lignes mentionnant un DataNode injoignable (exceptions comprises) dans les journaux YARN : 3 (un seul événement, voir ci-dessous)
- Tâches relancées par Spark : 0

```
BILAN source=commandes livraison=J1 ingest_date=2026-02-01 lues=101200 mal_formees=56 ecrites=101200 total_table=101200
BILAN source=produits livraison=J1 ingest_date=2026-02-01 lues=592 mal_formees=0 ecrites=592 total_table=592
BILAN source=clients livraison=J1 ingest_date=2026-02-01 lues=5127 mal_formees=0 ecrites=5127 total_table=5127
BILAN source=logs_web livraison=J1 ingest_date=2026-02-01 lues=50000 mal_formees=0 ecrites=50000 total_table=50000
```

Chronologie (heure de Paris). Sources : script, journal du DataNode (`docker compose logs datanode2`),
journaux YARN de l'exécuteur (`yarn logs -applicationId application_1796551111068_0009`) et `docker inspect` :

| Heure | Événement | Source |
|---|---|---|
| 17:24:28 | Lancement du job | script |
| 17:24:39 | Application à l'état RUNNING | script (`yarn application -status`) |
| 17:24:47,9 | `shutdownDatanode command received (upgrade=false). Shutting down Datanode...` | journal du DataNode |
| 17:24:49,0 | `Exiting Datanode`, puis `SHUTDOWN_MSG` | journal du DataNode |
| 17:24:49 | L'exécuteur lit `commandes_J1_part-0001.csv` : `Failed to connect to /172.18.0.2:9866 ... add to deadNodes and continue`, puis lit une autre copie | journal YARN de l'exécuteur |
| 17:24:49,2 | Docker relance le conteneur (`RestartCount` = 1, `restart: unless-stopped`) | `docker inspect` |
| 17:24:52,9 | DataNode réenregistré, rapport de blocs envoyé au NameNode : **environ 4 s d'absence** | journal du DataNode |
| 17:25:00 | Fin du job, code retour 0, lignes `BILAN` identiques à la référence | script |

La première version du script vérifiait la présence du DataNode avec `hdfs dfsadmin -getDatanodeInfo`. Chaque appel démarre une JVM (2 à 3 s), c'est trop lent pour voir une absence de 4 s. Ce contrôle a été retiré ; les heures ci-dessus viennent des journaux.
