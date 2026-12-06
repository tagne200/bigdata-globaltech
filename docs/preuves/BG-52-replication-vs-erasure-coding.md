# Réplication 3 contre erasure coding XOR-2-1 (BG-52)

- **Date** : 2026-12-06 11:50 (heure de Paris)
- **Commande** : `bash scripts/bench_erasure_coding.sh 128`
- **Cluster** : 3 DataNodes vivants, blocs de 128 Mo, réplication par défaut 3

## 1. Politiques supportées par le cluster (`hdfs ec -verifyClusterSetup`)

- **XOR-2-1-1024k** : 3 racks are required for the erasure coding policies: XOR-2-1-1024k. The number of racks is only 1. 
- **RS-3-2-1024k** : 5 DataNodes are required for the erasure coding policies: RS-3-2-1024k. The number of DataNodes is only 3. 

## 2. Gros fichier de 128 Mo (médiane de 3 essais)

| Politique | Espace physique | Surcoût | Écriture | Lecture | Intégrité (md5) | Pannes de DataNode tolérées |
|---|---|---|---|---|---|---|
| Réplication 3 | 384.0 Mo | x3.00 | 1999 ms | 1374 ms | identique | 2 |
| XOR-2-1 | 192.0 Mo | x1.50 | 1739 ms | 1388 ms | identique | 1 |

Essais bruts (ms) : réplication écriture 2468/1963/1999, lecture 1374/1424/1315 ;
XOR-2-1 écriture 1862/1659/1739, lecture 1388/1372/1647.

Gain d'espace de XOR-2-1 sur ce fichier : 50 %.

## 3. Fichiers réels du projet (échantillon J1)

| Fichier | Taille | Réplication 3 | XOR-2-1 |
|---|---|---|---|
| commandes_J1_part-0001.csv | 4.12 Mo | x3.00 | x1.51 |
| commandes_J1_part-0003.csv | 0.10 Mo | x3.00 | x2.00 |
| access_J1_part-0001.log | 9.37 Mo | x3.00 | x1.53 |
| clients_J1.csv | 0.73 Mo | x3.00 | x2.00 |
| produits_J1.csv | 0.05 Mo | x3.00 | x2.00 |

## 4. Placement des blocs (`hdfs fsck -files -blocks -locations`)

Réplication 3 : chaque bloc est copié en entier sur 3 DataNodes.

```
0. BP-560120640-172.18.0.7-1795024967697:blk_1073771439_30615 len=134217728 Live_repl=3  [DatanodeInfoWithStorage[172.18.0.3:9866,DS-af7d9a30-4f41-4c86-a54e-34adcd853ec1,DISK], DatanodeInfoWithStorage[172.18.0.7:9866,DS-
 Average block replication:	3.0
```

XOR-2-1 : un groupe de blocs = 2 blocs internes de données + 1 de parité, un par DataNode.

```
0. BP-560120640-172.18.0.7-1795024967697:blk_-9223372036854775760_30619 len=134217728 Live_repl=3  [blk_-9223372036854775760:DatanodeInfoWithStorage[172.18.0.3:9866,DS-af7d9a30-4f41-4c86-a54e-34adcd853ec1,DISK], blk_-922
 Total block groups (validated):	1 (avg. block group size 134217728 B)
 Minimally erasure-coded block groups:	1 (100.0 %)
 Over-erasure-coded block groups:	0 (0.0 %)
 Under-erasure-coded block groups:	0 (0.0 %)
 Unsatisfactory placement block groups:	0 (0.0 %)
```

## 5. Lecture avec des DataNodes arrêtés (`docker compose stop datanodeN`)

| DataNodes arrêtés | Politique | Résultat |
|---|---|---|
| 1 | replication | lisible en 24264 ms, md5 identique à l'original |
| 1 | xor-2-1 | lisible en 1709 ms, md5 identique à l'original |
| 2 | replication | lisible en 1677 ms, md5 identique à l'original |
| 2 | xor-2-1 | ILLISIBLE |
