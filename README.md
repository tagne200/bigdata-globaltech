# Plateforme Big Data GlobalTech Industries

Prototype de plateforme de pilotage logistique et industriel fondé sur **Hadoop 3.5.0 (HDFS, YARN)** et **Apache Spark 3.5.3**, réalisé dans le cadre du module « Big Data et traitement massif » (projet noté, équipe de 3).

Il collecte quatre sources batch (commandes, produits, clients, logs web) et un flux de capteurs, les nettoie et les historise, puis calcule des indicateurs métier. Chaque couche vérifie ses propres comptages et laisse une trace dans une table d'audit.

```
sources -> landing -> bronze -> silver -> gold (étoile + 7 KPI)        capteurs -> streaming -> alertes
                          \-> rejects (lignes écartées avec motif)            audit : une ligne par exécution
```

Schéma complet et justification des choix : [`docs/architecture.md`](docs/architecture.md).

## Démarrer en moins de 10 minutes

Prérequis : Windows 10/11, Docker Desktop (WSL 2), Git, 15 Go de disque. Détails : [`docs/demarrage.md`](docs/demarrage.md).

```powershell
git clone https://github.com/tagne200/bigdata-globaltech.git
cd bigdata-globaltech
docker compose build            # première fois : 5 à 15 min
docker compose up -d            # cluster : 1 NameNode, 3 DataNodes, YARN, historique Spark
docker compose exec spark-client bash scripts/smoke_test.sh   # vérifie HDFS, YARN, Spark
```

Interfaces : HDFS http://localhost:9870 · YARN http://localhost:8088 · historique Spark http://localhost:18080

## Faire tourner la chaîne de bout en bout

Les données du kit de l'enseignant ne sont **jamais versionnées** (`data/` est ignoré par Git) : les copier d'abord dans `data/` ([`docs/bronze.md`](docs/bronze.md), étape 0). Toutes les commandes se lancent dans le conteneur `spark-client`, et les jobs partent sur YARN.

| Étape | Commande |
|---|---|
| 1. Déposer une livraison dans HDFS | `docker compose exec spark-client bash scripts/deposer_livraison.sh J1` |
| 2. Bronze | `docker compose exec spark-client spark-submit src/bronze/ingestion.py --livraison J1` |
| 3. Silver commandes | `docker compose exec spark-client spark-submit src/silver/commandes.py --livraison J1 --mois 2026-01` |
| 3. Silver produits | `docker compose exec spark-client spark-submit src/silver/produits.py` |
| 3. Silver clients | `docker compose exec -e PSEUDO_SEL=<16 caractères minimum> spark-client spark-submit src/silver/clients.py` |
| 3. Silver logs web | `docker compose exec spark-client spark-submit src/silver/logs_web.py J1` |
| 4. Gold (étoile + KPI) | `docker compose exec spark-client spark-submit src/gold/job.py` |
| 5. Streaming capteurs | `docker compose exec spark-client spark-submit src/streaming/capteurs.py --disponible` |

Pour l'échantillon, l'étape 1 s'écrit `docker compose exec spark-client bash scripts/deposer_livraison.sh J1 data/echantillon/J1` : sans second argument, le script cherche `data/J1`.

Le sel de pseudonymisation (`PSEUDO_SEL`) est un secret : il n'est jamais dans Git ([`docs/adr/004-pseudonymisation-clients.md`](docs/adr/004-pseudonymisation-clients.md)). Chaque job affiche une ligne `BILAN ...` et s'arrête en erreur (code 1) si ses contrôles de comptage échouent.

## Tests

```powershell
pip install -r requirements.txt     # pyspark 3.5.3 et pytest ; Java 17 requis
python -m pytest -q
```

Les tests utilisent un Spark local (le traitement final, lui, tourne sur YARN). La CI GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) lance les mêmes tests à chaque pull request.

## Configuration

Chemins HDFS, dates de livraison et seuils métier sont dans [`conf/app.json`](conf/app.json). Une variable d'environnement `BG_*` surcharge une valeur sans modifier Git, par exemple `BG_GOLD__TOP_N=10`. Lecture et validation : [`src/config.py`](src/config.py).

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `src/bronze`, `src/silver`, `src/gold` | un dossier par couche |
| `src/streaming`, `src/mapreduce`, `src/spark` | flux capteurs ; MapReduce et Spark du CA par pays (comparaison) |
| `src/config.py`, `src/journal.py`, `src/audit.py` | configuration, journalisation, table d'audit |
| `tests/` | tests pytest |
| `scripts/` | dépôt des livraisons, smoke test, preuves de rejeu |
| `docs/` | architecture, ADR, guides, preuves, rapport |
| `docker/`, `docker-compose.yml` | cluster reproductible |

## Documentation

| Document | Contenu |
|---|---|
| [`docs/architecture.md`](docs/architecture.md) | architecture, flux, arborescence HDFS, choix justifiés, reste à faire |
| [`docs/modele-etoile.md`](docs/modele-etoile.md) | modèle gold, dictionnaire de la table de faits, 7 indicateurs |
| [`docs/donnees-brutes.md`](docs/donnees-brutes.md) | dictionnaire des fichiers bruts fournis |
| [`docs/profilage-J1.md`](docs/profilage-J1.md) | anomalies mesurées sur l'échantillon J1 |
| [`docs/adr/`](docs/adr) | décisions d'architecture 001 à 005 |
| [`docs/BG-48-comparaison-mapreduce-spark.md`](docs/BG-48-comparaison-mapreduce-spark.md) | MapReduce contre Spark |
| [`docs/gold-explain.md`](docs/gold-explain.md) | trois plans d'exécution commentés |
| [`docs/rapport-technique.md`](docs/rapport-technique.md) | rapport technique |
| [`docs/runbook.md`](docs/runbook.md) | exploitation : démarrer, lancer le pipeline, contrôle avant exécution (`scripts/etat_cluster.sh`), fiches réflexes en cas d'incident |
| [`docs/soutenance.md`](docs/soutenance.md) | plan de la soutenance et démonstration |
| [`docs/livraison-v1.0.0.md`](docs/livraison-v1.0.0.md) | checklist de gel du dépôt et de livraison |

## Équipe et règles de travail

TAMO FOTSO Michel Darryl, Kenneth TAGNE Nathan, NGO NGWA Suzanne. Rien n'arrive sur `main` sans pull request relue par un autre membre et CI verte : voir [`CONTRIBUTING.md`](CONTRIBUTING.md).
