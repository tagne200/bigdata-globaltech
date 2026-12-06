# Rapport technique : plateforme Big Data GlobalTech Industries

- **Équipe** : TAMO FOTSO Michel Darryl, Kenneth TAGNE Nathan, NGO NGWA Suzanne
- **Ticket Jira** : BG-62 (assemblage)
- **Statut** : version assemblée à partir de la documentation du dépôt. Chaque chiffre vient d'un document du dépôt, cité entre parenthèses. Les mesures qui n'ont pas encore été faites sont signalées « **à mesurer** » : elles ne sont pas remplacées par des estimations.

## 1. Contexte et objectifs

GlobalTech Industries pilote sa chaîne logistique avec des fichiers Excel et des exports isolés. L'équipe de data engineering livre un prototype de plateforme fondé sur Hadoop (HDFS, YARN) et Spark qui doit stocker les données de façon distribuée, exécuter des traitements sur YARN, produire des données propres, historisées et tracées, calculer des indicateurs et traiter un flux de capteurs (énoncé, sections 2 et 5).

## 2. Architecture

Architecture en couches sur HDFS : landing, bronze, silver, rejects, gold, audit, plus un flux de capteurs traité en continu. Schéma légendé, composants du cluster et arborescence : `docs/architecture.md`. Modèle de la gold : `docs/modele-etoile.md`.

## 3. Plateforme (lot 1)

Cluster Docker reproductible : 1 NameNode, 3 DataNodes (réplication 3), ResourceManager, 2 NodeManagers, historique Spark, conteneur client (`docker-compose.yml`). Image commune Hadoop 3.5.0 et Spark 3.5.3 : les images `bitnami/*` ne sont plus publiées, le choix et ses alternatives sont justifiés dans `docs/adr/001-images-docker.md`. Un guide permet de démarrer en moins de 10 minutes (`docs/demarrage.md`) et un smoke test vérifie HDFS, YARN, Spark et l'historique (`scripts/smoke_test.sh`).

## 4. Qualité des données : ce que l'on a mesuré

Le profilage de l'échantillon J1 (`docs/profilage-J1.md`) mesure les anomalies avant tout traitement. Exemples sur les commandes : 101 200 lignes lues = 56 mal formées + 1 000 doublons exacts + 100 144 distinctes ; 199 `order_id` apparaissent deux fois avec un statut différent ; 4 formats de date ; 517 dates hors du mois livré ; 328 clients vides ; 197 clients et 264 produits inconnus du référentiel. Sur les logs web, le taux d'erreurs 5xx vaut environ 1 % en moyenne et monte à 22 % le 7 janvier entre 14 h et 15 h. Sur les capteurs : 27 JSON invalides, 202 doublons d'`event_id`, retard maximal 300 s.

Ces mesures dictent les règles de la silver (dix motifs de rejet) et du streaming (watermark supérieur à 5 minutes).

## 5. Couche bronze (lot 2)

Principe : ne rien perdre. Toutes les colonnes sont lues en texte, les lignes mal formées sont gardées dans `_corrupt_record` (`docs/adr/003-ingestion-bronze.md`).

| Décision | Mesure |
|---|---|
| Schéma texte + `_corrupt_record` | 101 200 lignes lues = 101 200 écrites, dont 56 mal formées conservées ; avec un schéma typé, les quantités nulles passent de 58 à 138 |
| Parquet snappy | 19,38 Mo de CSV et logs deviennent 4,65 Mo (- 76 %) |
| Rejeu sans doublon : écrasement dynamique de la partition `ingest_date` (date logique de la livraison) | avec `append`, la 2e exécution double la table (101 200 puis 202 400 lignes) ; avec `overwrite` statique, J1 est effacé par J2 ; avec l'écrasement dynamique, J1 reste intact (preuve `docs/preuves/BG-25-rejeu-J1.md`) |

Arborescence HDFS justifiée : `docs/adr/002-arborescence-hdfs.md`. **Reste à faire** : droits d'accès et quotas (BG-26), ingestion de J2 et J3 sur le cluster.

## 6. Couche silver (lot 3)

Jobs `src/silver/commandes.py`, `produits.py`, `clients.py`, `logs_web.py`. Pour chaque source : schéma explicite, contrôles qualité en un seul passage, table de rejets avec la liste des motifs, bilan `propres + rejets + doublons = lignes lues` vérifié à chaque exécution (le job s'arrête en erreur sinon).

- **Déduplication** : doublons exacts, puis même `order_id` avec statut différent (on garde le statut le plus avancé : SHIPPED < COMPLETED < RETURNED < CANCELLED).
- **Historique des produits** : SCD type 2 (`valid_from <= order_ts < valid_to`), fusion des deltas de J2 et J3 en relisant tout le bronze.
- **Pseudonymisation** : nom, prénom et téléphone supprimés, email remplacé par un hachage salé (sel hors de Git), justification RGPD dans `docs/adr/004-pseudonymisation-clients.md`.
- **Évolution de schéma** : colonnes ajoutées, retirées ou renommées détectées et tracées par une ligne `SCHEMA` (`src/silver/evolution_schema.py`).
- **Logs web** : parsing par expression régulière native, sans UDF Python.

## 7. Couche gold (lot 4)

Modèle en étoile (`docs/modele-etoile.md`) : `fait_ventes` au grain de la commande, `dim_date`, `dim_produit` (une ligne par version), `dim_client`. Le prix catalogue applicable est celui de la version en vigueur à la date de commande (borne de début incluse, de fin exclue). Sept indicateurs, dont un top N par pays (fonction de fenêtre), une moyenne mobile sur 7 jours et la détection d'incident web à l'heure.

Le job `src/gold/job.py` s'arrête en erreur si la table de faits n'a pas autant de lignes que la silver, ou si le CA de la gold diffère du CA recalculé depuis la silver. La jointure du prix passe par la diffusion de la dimension : le produit P00042 (25 041 commandes, ratio 321 sur la médiane) n'entraîne aucun déséquilibre. Plans d'exécution commentés : `docs/gold-explain.md`. **À mesurer** : durée du job gold sur les volumes complets, sortie réelle des plans `explain`.

## 8. Streaming des capteurs (lot 5)

Spark Structured Streaming sur les fichiers déposés dans HDFS (`docs/adr/005-streaming-capteurs.md`) : fenêtres fixes d'une minute, déduplication par `dropDuplicatesWithinWatermark`, watermark de 6 minutes.

| Watermark | Événements perdus | Mesures dans la fenêtre 08:00 |
|---|---|---|
| 2 minutes | 73 | 1 065 |
| 6 minutes (retenu) | 0 | 1 082 (= calcul batch de référence) |

10 783 lignes lues = 10 704 valides + 79 invalides ; 201 doublons d'`event_id` écartés, soit 10 503 événements uniques. **Reste à faire** : alertes sur seuil, écriture idempotente et reprise après arrêt (BG-44, BG-45, branche non fusionnée).

## 9. MapReduce contre Spark (lot 6)

Même calcul (CA par pays avec compteurs de lignes invalides) sur J1 : résultats identiques (101 203 lignes lues, 95 280 valides, 5 088 annulées, 832 invalides, CA 113 094 928,92 EUR sur 10 pays). Durée médiane sur 3 exécutions : **Spark 41,03 s, MapReduce 81 s** (facteur environ 1,97). Code : 182 lignes non vides pour Spark, 196 pour MapReduce. Le combiner réduit 95 280 enregistrements intermédiaires à 30. Limites de la comparaison (exécutions à des moments différents, ressources différentes, 3 mesures) : `docs/BG-48-comparaison-mapreduce-spark.md`.

## 10. Performance (lot 7)

**À faire** : benchmark d'une version naïve contre une version optimisée (BG-49), traitement du skew sur P00042 par deux méthodes (BG-50), cache justifié, compression, comparaison réplication 3 contre erasure coding. Le skew est déjà mesuré (ratio 321) ; les branches de travail existent mais ne sont pas fusionnées.

## 11. Industrialisation (lot 8)

- Configuration externalisée (`conf/app.json`, variables `BG_*`) et journalisation (`src/config.py`, `src/journal.py`).
- Tests pytest : tests unitaires de chaque couche et cas limites de la gold ; la CI GitHub Actions les lance à chaque pull request (`.github/workflows/ci.yml`).
- Table d'audit des exécutions : une ligne par exécution dans `/data/audit/runs` (durée, lignes lues et écrites, identifiant d'application YARN, statut), échecs compris (`src/audit.py`).
- **À faire** : simulation de panne d'un DataNode avec fiche d'incident (symptôme, hypothèses, preuves, cause, correction, validation, prévention) ; brancher l'audit sur les jobs bronze et silver.

## 12. Limites et risques connus

1. Les tests Spark de la gold et de l'audit ont été écrits sans pouvoir être exécutés dans l'environnement de rédaction : leur première exécution (CI ou `pytest` local) est la validation. Les 18 tests de configuration et 3 tests d'audit sans Spark ont été exécutés.
2. L'ingestion de J2 et J3 et l'exécution du job gold sur les volumes complets (environ 4 millions de commandes par livraison) n'ont pas de preuve dans le dépôt.
3. Le CA du MapReduce et du Spark de BG-47 est calculé sur le CSV brut sans déduplication ; le CA de la gold part de la silver dédupliquée. Les deux chiffres ne sont donc pas comparables entre eux.

## 13. Conclusion

La chaîne bronze, silver et gold est écrite de bout en bout, avec des contrôles de comptage à chaque couche, une trace d'audit et une CI. Il reste à fournir les preuves d'exécution sur le cluster (J2, J3, gold, plans), le volet performance et la simulation de panne avant la livraison finale.
