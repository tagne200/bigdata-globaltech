# Validation du runbook sur le cluster (BG-60)

- **Date** : 6 décembre 2026, de 18:20 à 18:56 (heure de Paris)
- **Méthode** : les commandes de la partie 3 de `docs/runbook.md`, lancées telles qu'écrites, dans l'ordre, sur le cluster YARN, avec l'échantillon J1.
- **Résultat** : toutes les lignes `BILAN` sont identiques aux valeurs attendues du runbook.

## 1. Contrôle avant exécution

```
== HDFS
  [OK]     DataNodes vivants : 3/3, morts : 0
  [OK]     NameNode hors du mode sans échec (safemode OFF)
  [OK]     fsck : HEALTHY, 0 bloc manquant, 0 bloc corrompu
  [ALERTE] 1 blocs sous-répliqués (un DataNode est absent ou vient de revenir)  ->  runbook, fiche 5.2
== Quotas (BG-26)
  [OK]     /data/bronze : 4082 Mo libres sur 4096 Mo (99 %)
  [OK]     /data/landing/capteurs : 49879 noms libres sur 50000 (99 %)
  [OK]     /data/landing/batch : 988 noms libres sur 1000 (98 %)
== YARN
  [OK]     NodeManagers actifs : 2/2
  [OK]     Aucune application YARN en cours ou en attente
  [OK]     Aucune application YARN en échec depuis le démarrage du ResourceManager
== Dernières exécutions (table d'audit /data/audit/runs)
  [INFO]   table d'audit encore vide (aucun job gold lancé sur ce cluster)
```

L'alerte est traitée dans la partie 3 ci-dessous. Elle ne bloque pas le pipeline : 0 bloc manquant.

## 2. Pipeline

| Étape | Ligne `BILAN` obtenue sur le cluster | Conforme au runbook |
|---|---|---|
| 1. Dépôt | commandes 3 fichiers, produits 1, clients 1, logs_web 1 (`[OK]` x4) | oui |
| 2. Bronze | `commandes lues=101200 mal_formees=56` ; `produits lues=592` ; `clients lues=5127` ; `logs_web lues=50000` | oui |
| 3a. Silver produits | `lues=592 versions=581 rejets=2 doublons=9 ecrites=581 produits=500 courantes=500` | oui |
| 3b. Silver clients | `lues=5127 propres=5000 rejets=0 doublons=127 (exacts=127 anciens=0) ecrites=5000` | oui |
| 3c. Silver commandes | `lues=101200 propres=97829 rejets=2172 doublons=1199 (exacts=1000 statut=199) ecrites=97829` | oui |
| 3d. Silver logs web | `lues=50000 propres=49809 rejets=191 ecrites=49809 rejets_ecrits=191` | oui |
| 4. Gold | `fait_ventes=97829 ecrites=97829 sans_prix_catalogue=0 ca_eur=110419389.40 ca_controle_eur=110419389.40 dim_produit=581 dim_client=5000 incidents_web=1` | oui |

Ligne écrite dans la table d'audit par le job gold : `gold SUCCES 2026-12-06 18:33, 39,4 s, 97829 lignes lues, 97829 écrites`.

## 3. Alerte trouvée par le contrôle, diagnostic et correction (fiche 5.2)

Une fois amélioré pour nommer le fichier en cause, le contrôle affiche :

```
  [ALERTE] 1 bloc(s) sous-répliqué(s)  ->  runbook, fiche 5.2
           /spark-logs/application_1796551111068_0009 : 3 copies demandées, il en manque
```

`application_1796551111068_0009` est le job lancé pendant l'arrêt de `datanode2` dans le test de BG-57. Son journal Spark était en cours d'écriture au moment de la panne. Le journal du driver le montre (`job_panne.log`, 17:24:48) :

```
WARN DataStreamer: Error Recovery for ...:blk_1073771529_30715 in pipeline [172.18.0.2:9866, 172.18.0.3:9866, ...]
java.io.IOException: Failed to replace a bad datanode on the existing pipeline due to no more good datanodes being available to try.
ERROR AsyncEventQueue: Listener EventLoggingListener threw an exception      (228 fois)
```

Le job a réussi, mais son journal Spark s'est arrêté à 17:24:48, et son dernier bloc est resté à 2 copies. Correction appliquée, celle de la fiche 5.2 (réécrire le fichier) :

```
hdfs dfs -cp -f /spark-logs/application_1796551111068_0009 /spark-logs/application_1796551111068_0009.copie
hdfs dfs -rm -skipTrash /spark-logs/application_1796551111068_0009
hdfs dfs -mv /spark-logs/application_1796551111068_0009.copie /spark-logs/application_1796551111068_0009
```

## 4. Contrôle final

```
  [OK]     DataNodes vivants : 3/3, morts : 0
  [OK]     NameNode hors du mode sans échec (safemode OFF)
  [OK]     fsck : HEALTHY, 0 bloc manquant, 0 bloc corrompu
  [OK]     Aucun bloc sous-répliqué
  [OK]     /data/bronze : 4082 Mo libres sur 4096 Mo (99 %)
  [OK]     /data/landing/capteurs : 49879 noms libres sur 50000 (99 %)
  [OK]     /data/landing/batch : 988 noms libres sur 1000 (98 %)
  [OK]     NodeManagers actifs : 2/2
  [OK]     Aucune application YARN en cours ou en attente
  [OK]     Aucune application YARN en échec depuis le démarrage du ResourceManager
           gold SUCCES  2026-12-06 18:33        39.4    97829   97829
  [OK]     Dernière exécution auditée : SUCCES

ÉTAT : OK, le pipeline peut être lancé.
```
