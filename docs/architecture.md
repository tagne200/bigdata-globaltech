# Architecture cible de la plateforme GlobalTech (BG-11)

- **Ticket Jira** : BG-11
- **Statut** : état du dépôt au 06/12/2026. Les éléments non terminés sont marqués « à faire ».
- **Complète** : les ADR `docs/adr/001` à `005`, le guide `docs/demarrage.md` et le modèle en étoile `docs/modele-etoile.md`.

## 1. Vue d'ensemble

```mermaid
flowchart LR
    subgraph SRC["Sources (kit de l'enseignant)"]
        CSV["Commandes, produits, clients (CSV)"]
        LOGS["Logs web (texte Apache)"]
        CAP["Capteurs (JSON Lines, 1 fichier / 5 s)"]
    end
    subgraph HDFS["HDFS (/data)"]
        LAND["landing/<br/>batch/Jx, capteurs/"]
        BRZ["bronze/<br/>Parquet brut, ingest_date"]
        SLV["silver/<br/>typé, dédupliqué, SCD2, pseudonymisé"]
        REJ["rejects/<br/>lignes écartées + motifs"]
        GLD["gold/<br/>étoile + KPI"]
        AUD["audit/runs<br/>1 ligne par exécution"]
    end
    CSV -->|deposer_livraison.sh| LAND
    LOGS -->|deposer_livraison.sh| LAND
    CAP -->|stream_replay.py| LAND
    LAND -->|src/bronze/ingestion.py| BRZ
    BRZ -->|src/silver/*.py| SLV
    BRZ -->|src/silver/*.py| REJ
    SLV -->|src/gold/job.py| GLD
    LAND -->|src/streaming/capteurs.py| GLD
    GLD -.->|auditer| AUD
    SLV -.->|auditer| AUD
```

Légende : trait plein = flux de données ; trait pointillé = écriture d'une ligne d'audit ; les noms sur les flèches sont les programmes qui réalisent le passage. Le flux des capteurs ne passe pas par bronze et silver : il est traité en continu (voir `docs/adr/005-streaming-capteurs.md`).

## 2. Plateforme (lot 1)

Cluster reproductible par `docker compose up -d` (guide : `docs/demarrage.md`), une seule image `globaltech/hadoop-spark:3.5.0-3.5.3` (ADR-001).

| Composant | Rôle | Interface |
|---|---|---|
| `namenode` | métadonnées HDFS (arborescence, blocs) | http://localhost:9870 |
| `datanode1` à `datanode3` | stockage des blocs, réplication 3 (`docker/hadoop.env`) | - |
| `resourcemanager` | distribue les conteneurs YARN | http://localhost:8088 |
| `nodemanager1`, `nodemanager2` | exécutent les tâches Spark | - |
| `hdfs-init` | crée l'arborescence `/data` à chaque démarrage (idempotent) | - |
| `spark-history` | historique des applications Spark | http://localhost:18080 |
| `spark-client` | conteneur depuis lequel on lance `spark-submit` (le job part sur YARN) | - |

Les traitements finaux s'exécutent sur YARN, jamais en mode local (les tests unitaires, eux, utilisent un Spark local).

## 3. Arborescence HDFS (lot 2, ADR-002)

```
/data
├── landing/batch/<J1|J2|J3>/<source>/   livraisons brutes
├── landing/capteurs/                    flux capteurs
├── bronze/<source>/ingest_date=AAAA-MM-JJ/
├── silver/<table>/
├── rejects/<source>/livraison=Jx/
├── gold/{dim_*, fait_ventes, kpi/<nom>}/
└── audit/runs/jour=AAAA-MM-JJ/
/checkpoints/capteurs/                   état du streaming (hors /data : ce n'est pas une donnée métier)
```

Un dossier racine par couche : les droits d'accès et les quotas se posent par dossier (BG-26, `docs/adr/006-droits-quotas-hdfs.md`).

## 4. Les couches et leurs garanties

| Couche | Contenu | Garanties vérifiées par le code | Code |
|---|---|---|---|
| Bronze | brut en Parquet, tout en texte, lignes mal formées gardées dans `_corrupt_record` | rejeu sans doublon (écrasement dynamique de la partition `ingest_date`, preuve BG-25) | `src/bronze/ingestion.py` |
| Silver | schémas explicites, motifs de rejet, déduplication, SCD2 des produits, pseudonymisation des clients, logs web parsés | propres + rejets + doublons = lignes lues, vérifié à chaque exécution | `src/silver/*.py` |
| Gold | modèle en étoile, 7 indicateurs, détection d'incident web | lignes de la table de faits = lignes silver ; CA gold = CA recalculé depuis la silver | `src/gold/*.py` |
| Streaming | fenêtres d'1 minute, watermark de 6 min, déduplication | 0 événement perdu sur l'échantillon, exact contre le calcul batch (ADR-005) | `src/streaming/capteurs.py` |
| Audit | 1 ligne par exécution (durée, lignes lues et écrites, statut) | ajout seul ; les échecs sont aussi enregistrés | `src/audit.py` |

## 5. Choix techniques et leur justification

| Choix | Justification mesurée | Où |
|---|---|---|
| Tout lire en texte en bronze | avec un schéma typé, 80 quantités non numériques deviennent `null` sans alerte | ADR-003 |
| Parquet compressé (snappy) | 19,38 Mo de CSV et logs deviennent 4,65 Mo (- 76 %) | ADR-003 |
| Partition bronze par date logique de livraison | 517 dates de commande hors du mois livré sur J1 : partitionner par date de commande éparpillerait les données | ADR-002 |
| Pseudonymisation salée de l'email, noms et téléphone supprimés | minimisation RGPD ; le sel reste hors de Git (variable `PSEUDO_SEL`) | ADR-004 |
| Watermark du streaming à 6 minutes | retard maximal mesuré 300 s ; avec 2 minutes, 73 événements perdus ; avec 6 minutes, 0 | ADR-005 |
| Jointure du prix catalogue par diffusion de la dimension | le produit P00042 pèse 25 % des commandes (ratio 321) ; sans redistribution des commandes, pas de skew | `docs/gold-explain.md` |
| Spark plutôt que MapReduce pour le CA par pays | médiane 41 s contre 81 s sur J1 (3 exécutions chacun) | `docs/BG-48-comparaison-mapreduce-spark.md` |
| Détection d'incident web à l'heure et non au jour | le pic de 22 % d'erreurs 5xx le 7 janvier (14 h) est dilué à 1,7 % sur la journée | `docs/profilage-J1.md` |

## 6. Ce qui reste à faire (au 06/12/2026)

| Sujet | Ticket | État |
|---|---|---|
| Droits d'accès et quotas HDFS | BG-26 | fait : `docs/adr/006-droits-quotas-hdfs.md`, `docs/preuves/BG-26-droits-quotas.md` |
| Ingestion de J2 et J3 | BG-27, BG-28 | hors périmètre : seul l'échantillon J1 est fourni ; le code gère d'autres livraisons (`--livraison J2`) |
| Écriture idempotente et reprise du streaming, alertes sur seuil | BG-44, BG-45 | fait : `docs/preuves/BG-45-reprise-streaming.md` |
| Benchmark naïf contre optimisé, correction du skew P00042 | BG-49, BG-50 | fait : `docs/BG-49-resultats-v2.md`, `docs/BG-50-diagnostic-correction-skew.md` |
| Erasure coding contre réplication 3 | BG-52 | fait : `docs/adr/007-erasure-coding.md`, `docs/preuves/BG-52-replication-vs-erasure-coding.md` |
| Simulation de panne d'un DataNode et fiche d'incident | BG-57 | fait : `docs/incidents/BG-57-panne-datanode.md` |
| Mesures réelles du job gold sur le cluster et plans `explain` | BG-41 | script prêt, sortie à coller dans `docs/preuves/` |
