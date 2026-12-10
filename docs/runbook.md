# Runbook d'exploitation du cluster GlobalTech (BG-60)

Ce document sert à **faire tourner** la plateforme et à **réagir** quand quelque chose casse. L'installation (Docker Desktop, première construction de l'image) est dans [`demarrage.md`](demarrage.md).

Toutes les commandes se lancent dans **PowerShell, à la racine du dépôt**. Celles qui commencent par `docker compose exec spark-client` s'exécutent dans le cluster.

| Partie | Quand l'ouvrir |
|---|---|
| [1. Carte du cluster](#1-carte-du-cluster) | Pour savoir ce qui tourne et où regarder |
| [2. Démarrer, arrêter, vérifier](#2-démarrer-arrêter-vérifier) | Début et fin de séance |
| [3. Lancer le pipeline](#3-lancer-le-pipeline) | Traiter une livraison de bout en bout |
| [4. Contrôle avant chaque exécution](#4-contrôle-avant-chaque-exécution) | Avant tout job : une seule commande |
| [5. Fiches réflexes](#5-fiches-réflexes) | Quand une alerte ou une erreur apparaît |
| [6. Rejouer, repartir de zéro](#6-rejouer-repartir-de-zéro) | Après une correction, ou pour tout effacer |

---

## 1. Carte du cluster

| Service | Rôle | Interface | En cas d'arrêt |
|---|---|---|---|
| `namenode` | Annuaire de HDFS (quels blocs, sur quels nœuds) | http://localhost:9870 | Plus aucun accès à HDFS : fiche 5.1 |
| `datanode1` à `datanode3` | Stockent les blocs (3 copies de chaque bloc) | onglet « Datanodes » de :9870 | Un seul arrêté : aucune perte (fiche 5.2) |
| `resourcemanager` | Distribue le calcul YARN | http://localhost:8088 | Plus aucun job ne démarre |
| `nodemanager1`, `nodemanager2` | Exécutent les tâches Spark (2 cœurs, 2 Go chacun) | onglet « Nodes » de :8088 | Jobs plus lents ou bloqués (fiche 5.6) |
| `spark-history` | Historique des jobs Spark terminés | http://localhost:18080 | Aucun effet sur les jobs |
| `spark-client` | Point d'entrée : `spark-submit`, `hdfs`, scripts. Le dépôt y est monté dans `/opt/project` | aucune | Aucune commande possible |
| `hdfs-init` | Prépare HDFS à chaque démarrage (dossiers, droits, quotas), puis s'arrête | aucune | « Exited (0) » est **normal** |

**Données persistantes.** HDFS est stocké dans 4 volumes Docker (`namenode`, `datanode1` à `datanode3`). Ils survivent à `docker compose down`, mais **pas** à `docker compose down -v` (partie 6).

**Où sont les données dans HDFS** ([ADR-002](adr/002-arborescence-hdfs.md), droits dans l'[ADR-006](adr/006-droits-quotas-hdfs.md)) :

| Dossier | Contenu | Qui y accède |
|---|---|---|
| `/data/landing/batch/Jx/` | Livraisons copiées depuis `data/` | data_eng |
| `/data/landing/capteurs/` | Fichiers du flux de capteurs | data_eng |
| `/data/bronze/`, `/data/silver/`, `/data/rejects/` | Couches de données et rejets | data_eng |
| `/data/gold/` | Modèle en étoile, indicateurs, tables du streaming | data_eng (écriture), analyst (lecture) |
| `/data/audit/runs/` | Une ligne par exécution du job gold | data_eng |
| `/checkpoints/capteurs/` | État du streaming, pour la reprise | compte de service seulement |

---

## 2. Démarrer, arrêter, vérifier

### Démarrer

```powershell
docker compose up -d
docker compose ps
docker compose logs hdfs-init
docker compose exec spark-client bash scripts/smoke_test.sh
```

- `docker compose ps` : tous les services sont « Up », sauf `hdfs-init` qui est « Exited (0) ».
- `docker compose logs hdfs-init` : se termine par « Droits et quotas HDFS en place », puis « HDFS initialise ». Si « ATTENTION : droits et quotas HDFS non appliqués » apparaît, voir la fiche 5.8.
- Le smoke test se termine par `SMOKE TEST OK : cluster opérationnel`.

Après un redémarrage du PC, le NameNode reste quelques secondes en mode sans échec (safemode) : attendre 30 s avant le premier job.

### Arrêter

```powershell
docker compose stop        # arrête les conteneurs, garde tout
docker compose down        # supprime les conteneurs, garde les volumes (donc HDFS)
```

Avant d'arrêter, vérifier qu'aucun flux de streaming ne tourne (fenêtre PowerShell ouverte sur `capteurs.py`). Un arrêt brutal ne fait pas perdre de données, mais le flux reprendra au dernier lot validé (fiche 5.5).

### Vérifier l'état

```powershell
docker compose exec spark-client bash scripts/etat_cluster.sh
```

Le détail de ce contrôle est dans la partie 4.

---

## 3. Lancer le pipeline

Ordre obligatoire : **dépôt, puis bronze, puis les 4 silver, puis gold**. Le streaming est indépendant. Les silver lisent toutes le bronze, donc leur ordre entre elles est libre. La gold lit les 4 silver.

Chaque job affiche une ligne `BILAN ...` et s'arrête avec le **code 1** si un contrôle de comptage échoue (fiche 5.4). Les comptages attendus ci-dessous sont ceux de l'**échantillon J1** (`data/echantillon/J1`).

| # | Étape | Commande | Ligne `BILAN` attendue sur l'échantillon J1 |
|---|---|---|---|
| 0 | Contrôle | `docker compose exec spark-client bash scripts/etat_cluster.sh` | `ÉTAT : OK` |
| 1 | Dépôt dans HDFS | `docker compose exec spark-client bash scripts/deposer_livraison.sh J1 data/echantillon/J1` | 4 lignes `[OK]` : commandes 3 fichiers, produits, clients et logs_web 1 fichier chacun |
| 2 | Bronze | `docker compose exec spark-client spark-submit src/bronze/ingestion.py --livraison J1` | commandes `lues=101200 mal_formees=56` ; produits `592` ; clients `5127` ; logs_web `50000` |
| 3a | Silver produits | `docker compose exec spark-client spark-submit src/silver/produits.py` | `lues=592 versions=581 rejets=2 doublons=9 produits=500` |
| 3b | Silver clients | `docker compose exec -e PSEUDO_SEL spark-client spark-submit src/silver/clients.py` | `lues=5127 propres=5000 rejets=0 doublons=127` |
| 3c | Silver commandes | `docker compose exec spark-client spark-submit src/silver/commandes.py --livraison J1 --mois 2026-01` | `lues=101200 propres=97829 rejets=2172 doublons=1199` |
| 3d | Silver logs web | `docker compose exec spark-client spark-submit src/silver/logs_web.py J1` | `lues=50000 propres=49809 rejets=191` |
| 4 | Gold | `docker compose exec spark-client spark-submit src/gold/job.py` | `fait_ventes=97829 ca_eur=110419389.40 ca_controle_eur=110419389.40 incidents_web=1` |

**Avant l'étape 3b**, définir le sel de pseudonymisation dans la fenêtre PowerShell. `-e PSEUDO_SEL` (sans valeur) le transmet au conteneur sans l'écrire dans la commande :

```powershell
$env:PSEUDO_SEL = "<le sel partagé par l'équipe, 16 caractères minimum>"
```

Le sel est **le même pour toute l'équipe et ne change jamais** : s'il change, tous les `email_hash` changent ([ADR-004](adr/004-pseudonymisation-clients.md)). Il circule par un canal privé, jamais par Git ni dans un ticket.

**Autres livraisons.** Le projet ne dispose que de l'échantillon J1. Si une livraison J2 ou J3 était fournie, les mêmes commandes s'appliqueraient avec `J2` (mois `2026-02`) ou `J3` (mois `2026-03`), après avoir copié la livraison dans `data/J2` ou `data/J3` (le script de dépôt cherche `data/<Jx>` quand on ne lui donne pas de dossier). Les comptages attendus ne seraient pas connus d'avance : il faudrait les noter dans `docs/preuves/` à la première exécution.

### Streaming des capteurs

Deux fenêtres PowerShell : l'une alimente le landing, l'autre traite le flux.

```powershell
# Fenêtre 1 : dépose un fichier toutes les 5 s (--speed 10 pour aller 10 fois plus vite)
docker compose exec spark-client python3 tools/stream_replay.py --src data/echantillon/J1/capteurs --hdfs-dest /data/landing/capteurs

# Fenêtre 2 : traite tout ce qui est disponible puis s'arrête (sans --disponible : flux continu, arrêt par Ctrl+C)
docker compose exec spark-client spark-submit src/streaming/capteurs.py --disponible

# Comptages et contrôle des doublons des 3 tables écrites
docker compose exec spark-client spark-submit src/streaming/capteurs.py --etape verifier
```

Sur l'échantillon J1 complet (120 fichiers), `--etape verifier` affiche 540 fenêtres, 60 alertes, 86 rejets et 0 doublon ([preuve BG-45](preuves/BG-45-reprise-streaming.md)).

---

## 4. Contrôle avant chaque exécution

```powershell
docker compose exec spark-client bash scripts/etat_cluster.sh
```

| Contrôle | Attendu | Si alerte |
|---|---|---|
| DataNodes vivants et morts | 3 vivants, 0 mort | fiche 5.2 |
| Mode sans échec du NameNode | OFF | fiche 5.1 |
| `hdfs fsck /` | HEALTHY, 0 bloc manquant, 0 corrompu | fiche 5.2 |
| Blocs sous-répliqués | 0 | fiche 5.2 |
| Quotas de bronze et du landing | au moins 10 % libres | fiche 5.3 |
| NodeManagers | 2 actifs | fiche 5.6 |
| Applications YARN en cours ou en attente | 0 (sinon le nouveau job attendra) | fiche 5.6 |
| Dernière exécution auditée | SUCCES | fiche 5.4 |

Le script se termine par `ÉTAT : OK` (code 0) ou par le nombre d'alertes (code 1). Il peut donc précéder un job : `bash scripts/etat_cluster.sh && spark-submit ...`.

---

## 5. Fiches réflexes

Chaque fiche suit le même ordre : **symptôme**, **diagnostic**, **action**, **validation**.

### 5.1 HDFS ne répond pas, ou refuse d'écrire (NameNode, safemode)

- **Symptôme** : `Connection refused` vers `namenode:8020`, ou `Name node is in safe mode`.
- **Diagnostic** :
  ```powershell
  docker compose ps namenode
  docker compose logs --tail 50 namenode
  docker compose exec spark-client hdfs dfsadmin -safemode get
  ```
- **Action** :
  - NameNode arrêté : `docker compose up -d namenode`, puis attendre « healthy » dans `docker compose ps`.
  - Safemode juste après un démarrage : c'est normal, le NameNode attend les rapports des DataNodes. Attendre 30 s.
  - Safemode qui dure : vérifier les DataNodes (fiche 5.2). Ne forcer la sortie (`hdfs dfsadmin -safemode leave`) que si `hdfs fsck /` ne montre aucun bloc manquant.
- **Validation** : `etat_cluster.sh` affiche `safemode OFF` et `fsck : HEALTHY`.

### 5.2 DataNode mort, blocs sous-répliqués

Mesures de référence : [fiche d'incident BG-57](incidents/BG-57-panne-datanode.md).

- **Symptôme** : `etat_cluster.sh` signale un DataNode mort ou des blocs sous-répliqués. Une lecture peut prendre une quinzaine de secondes de plus (17,1 s mesurées contre 3,5 s).
- **À savoir** :
  - Le NameNode affiche un nœud mort après environ **10 min 30 s** de silence (642 s mesurées), et ne retire ses blocs que vers **15 min** (909 s).
  - Avant ces délais, `dfsadmin -report` peut encore le montrer vivant : vérifier aussi `docker compose ps`.
  - Avec 3 DataNodes et 3 copies, HDFS **ne peut pas** recréer la 3ᵉ copie : les blocs restent sous-répliqués jusqu'au retour du nœud. Aucune donnée n'est perdue tant qu'il reste une copie.
- **Diagnostic** :
  ```powershell
  docker compose ps datanode1 datanode2 datanode3
  docker compose exec spark-client hdfs dfsadmin -report -dead
  docker compose logs --tail 50 datanode2
  ```
- **Action** : `docker compose start datanode2` (remplacer par le nœud arrêté). Un nœud dont le processus s'arrête seul est relancé par Docker en environ 4 s (`restart: unless-stopped`).
- **Validation** :
  ```powershell
  docker compose exec spark-client hdfs fsck /
  ```
  `Under-replicated blocks: 0` et `Status: HEALTHY`. Mesuré : retour à 3 copies entre 4 et 153 s après le redémarrage.
- **Cas particulier : sous-réplication avec les 3 DataNodes en marche.** `etat_cluster.sh` affiche alors le fichier en cause et le nombre de copies qu'il demande. Un fichier qui demande plus de 3 copies ne les aura jamais. C'est le cas des fichiers de soumission MapReduce, créés avec 10 copies par défaut (`mapreduce.client.submit.file.replication`) et restés dans `.staging` après un job interrompu. Action : `hdfs dfs -setrep 3 <fichier>`, ou supprimer le dossier `.staging` du job s'il est terminé.
- **Cas particulier : fichier qui écrivait au moment de la panne.** Un fichier ouvert en écriture longue au moment où un DataNode tombe peut rester avec 2 copies, même après le retour du nœud. Constaté sur le journal Spark d'un job pendant le test de BG-57 : le client HDFS n'a pas pu remplacer le nœud perdu (« Failed to replace a bad datanode on the existing pipeline »), le journal de l'application s'est arrêté, et le job a quand même réussi. Action : réécrire le fichier, ce qui crée des blocs neufs à 3 copies.
  ```powershell
  docker compose exec spark-client bash -c "hdfs dfs -cp -f <fichier> <fichier>.copie && hdfs dfs -rm -skipTrash <fichier> && hdfs dfs -mv <fichier>.copie <fichier>"
  ```
- **Urgence** : si **2 DataNodes** sont arrêtés, il ne reste qu'une copie de chaque bloc. Redémarrer immédiatement et ne lancer aucun job avant le retour à 0 bloc sous-répliqué.

### 5.3 Quota dépassé

Calculs des quotas : [ADR-006](adr/006-droits-quotas-hdfs.md).

- **Symptôme** : `The NameSpace quota ... is exceeded` (trop de fichiers) ou `The DiskSpace quota ... is exceeded` (trop d'espace).
- **Diagnostic** :
  ```powershell
  docker compose exec spark-client hdfs dfs -count -q -h -v /data/bronze /data/landing/capteurs /data/landing/batch
  ```
  Attention, l'espace compte les **3 copies** : 1 Go de données occupe 3 Go de quota. Et HDFS réserve 384 Mo (un bloc de 128 Mo x 3) avant chaque écriture : un petit fichier peut être refusé s'il reste moins de 384 Mo.
- **Action** :
  - `landing/capteurs` plein : les fichiers déjà traités par le streaming sont dans la gold. Arrêter le flux, puis purger le landing et repartir de zéro (partie 6), ou bien vider le landing en gardant le checkpoint si plus aucun fichier non traité n'y reste.
  - `landing/batch` plein : une livraison déjà ingérée en bronze peut être supprimée du landing (`hdfs dfs -rm -r -skipTrash /data/landing/batch/J1`), car le bronze garde tout.
  - `bronze` plein : vérifier qu'il ne contient pas de dossiers `_temporary` laissés par un job interrompu (`hdfs dfs -ls -R /data/bronze | Select-String _temporary`). Sinon, recalculer le quota avec les volumes réels et le relever dans `scripts/hdfs_droits_quotas.sh` (PR et ADR-006 mis à jour).
- **Validation** : `etat_cluster.sh` affiche le quota avec au moins 10 % libres.

### 5.4 Un job s'arrête avec le code 1, ou l'audit indique ECHEC

- **Symptôme** : le job affiche un message de contrôle (par exemple `fait_ventes : n lignes calculées mais m relues`), ou `etat_cluster.sh` signale une dernière exécution en échec.
- **Diagnostic** :
  1. Lire la ligne `BILAN` et le message d'erreur dans la fenêtre PowerShell.
  2. Pour l'audit : le message est dans la colonne `erreur` (500 caractères au plus) ; `etat_cluster.sh` affiche les 5 dernières exécutions.
  3. Pour le détail Spark : http://localhost:18080, puis l'application et l'onglet « Stages ».
  4. Comparer avec les comptages attendus de la partie 3 : un écart sur l'échantillon signale une régression du code.
- **Causes fréquentes** :
  - l'étape précédente n'a pas été lancée (silver avant bronze, gold avant silver) ;
  - livraison lancée avec le mauvais mois (`--mois`) ;
  - `PSEUDO_SEL` absent (fiche 5.7) ;
  - DataNode absent pendant l'écriture (fiche 5.2).
- **Action** : corriger la cause, puis **relancer la même commande**. Tous les jobs sont rejouables sans doublon (partie 6).
- **Validation** : la ligne `BILAN` est conforme et `etat_cluster.sh` montre une dernière exécution SUCCES.

### 5.5 Le streaming s'est arrêté (Ctrl+C, panne, PC éteint)

Mécanisme : [ADR-005](adr/005-streaming-capteurs.md), [preuve BG-45](preuves/BG-45-reprise-streaming.md).

- **Action** : relancer **la même commande** (`spark-submit src/streaming/capteurs.py --disponible`, ou sans option pour un flux continu). Le flux reprend au dernier lot validé grâce au checkpoint (`/checkpoints/capteurs/ecriture/`). Un lot à moitié écrit est reconnu et ignoré par le journal du sink (`_spark_metadata`).
- **Validation** : `spark-submit src/streaming/capteurs.py --etape verifier` montre **0 doublon**. Mesuré : mêmes 540 fenêtres, 60 alertes et 86 rejets après un arrêt, puis après une panne simulée.
- **Ne jamais** effacer le checkpoint seul, ni les tables seules : il faut effacer les deux ensemble (partie 6), sinon le sink se croit déjà à jour et n'écrit plus rien.

### 5.6 Job bloqué en ACCEPTED, NodeManager absent

- **Symptôme** : le job affiche `state: ACCEPTED` en boucle, et http://localhost:8088 montre l'application en attente.
- **Diagnostic** :
  ```powershell
  docker compose exec spark-client yarn node -list
  docker compose exec spark-client yarn application -list -appStates RUNNING,ACCEPTED
  ```
- **Action** :
  - un autre job occupe les ressources (le cluster a 2 NodeManagers de 2 Go) : attendre sa fin, ou l'arrêter s'il est bloqué (`yarn application -kill <application_id>`) ;
  - NodeManager absent : `docker compose up -d nodemanager1 nodemanager2` ;
  - PC à 8 Go de RAM : appliquer la partie « Petit PC » de [`demarrage.md`](demarrage.md).
- **Validation** : `yarn node -list` montre `Total Nodes:2`, et le job passe à RUNNING.

### 5.7 `PSEUDO_SEL` absent ou trop court

- **Symptôme** : `src/silver/clients.py` s'arrête avant de traiter, avec un message sur `PSEUDO_SEL`.
- **Action** : définir `$env:PSEUDO_SEL` dans la fenêtre PowerShell (partie 3, étape 3b), avec **le sel de l'équipe** et non un sel inventé, puis relancer avec `docker compose exec -e PSEUDO_SEL spark-client ...`.
- **Validation** : la ligne `BILAN clients` apparaît avec `propres=5000` sur l'échantillon.

### 5.8 `hdfs-init` affiche « ATTENTION : droits et quotas HDFS non appliqués »

- **Effet** : le cluster démarre normalement, mais les droits et les quotas de BG-26 ne sont pas posés ou sont incomplets.
- **Action** : relancer le script et lire l'erreur :
  ```powershell
  docker compose exec spark-client bash scripts/hdfs_droits_quotas.sh
  ```
  Cause la plus probable : un `docker-compose.yml` d'une branche antérieure à BG-26, sans la déclaration des groupes ni l'activation des ACL. Revenir sur `main` à jour, puis `docker compose up -d`.
- **Validation** : `docker compose exec spark-client bash scripts/hdfs_droits_quotas.sh verifier` se termine par « toutes les vérifications sont conformes ».

---

## 6. Rejouer, repartir de zéro

| Élément | Rejouable sans doublon ? | Pourquoi |
|---|---|---|
| Dépôt d'une livraison | oui | Le script supprime puis recopie chaque source de la livraison dans le landing |
| Bronze | oui | Écrasement de la seule partition de la livraison (`partitionOverwriteMode=dynamic`), prouvé par [BG-25](preuves/BG-25-rejeu-J1.md) |
| Silver commandes et logs web | oui | Écrasement de la partition de la livraison |
| Silver produits et clients | oui | Table recalculée en entier depuis tout le bronze |
| Gold | oui | Reconstruite en entier depuis la silver ; contrôles de comptage et de CA à chaque exécution |
| Streaming | oui | Checkpoint et journal du sink (fiche 5.5) |
| Audit | non, par principe | Une ligne de plus par exécution : c'est l'historique |

**Repartir de zéro pour le streaming** (arrêter le flux d'abord) :

```powershell
docker compose exec spark-client hdfs dfs -rm -r -skipTrash /checkpoints/capteurs/ecriture /data/gold/capteurs_fenetres /data/gold/alertes_capteurs /data/rejects/capteurs
docker compose exec spark-client hdfs dfs -rm -r -skipTrash "/data/landing/capteurs/*"
```

**Tout effacer, HDFS compris.** C'est irréversible : toutes les couches et l'audit sont perdus.

```powershell
docker compose down -v      # -v supprime les 4 volumes HDFS
docker compose up -d        # HDFS neuf, arborescence, droits et quotas recréés par hdfs-init
```

Ensuite, relancer le pipeline depuis l'étape 1 (partie 3).
