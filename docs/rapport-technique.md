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

Arborescence HDFS justifiée : `docs/adr/002-arborescence-hdfs.md`. Droits et quotas (BG-26, `docs/adr/006-droits-quotas-hdfs.md`) : groupes `data_eng` (lecture et écriture de toutes les couches) et `analyst` (lecture de la gold seulement), posés par ACL héritées ; quota de 4 Go sur bronze, de 50 000 noms sur le landing des capteurs et de 1 000 noms sur le landing batch ; 9 accès testés sous chaque utilisateur, tous conformes (`docs/preuves/BG-26-droits-quotas.md`). **Périmètre** : le projet porte uniquement sur l'échantillon J1 fourni par l'enseignant (`data/echantillon/J1`, 100 000 commandes) ; aucune livraison J2 ni J3 n'a été fournie. Le pipeline reste prêt pour d'autres livraisons (partition par livraison, rejeu idempotent).

## 6. Couche silver (lot 3)

Jobs `src/silver/commandes.py`, `produits.py`, `clients.py`, `logs_web.py`. Pour chaque source : schéma explicite, contrôles qualité en un seul passage, table de rejets avec la liste des motifs, bilan `propres + rejets + doublons = lignes lues` vérifié à chaque exécution (le job s'arrête en erreur sinon).

- **Déduplication** : doublons exacts, puis même `order_id` avec statut différent (on garde le statut le plus avancé : SHIPPED < COMPLETED < RETURNED < CANCELLED).
- **Historique des produits** : SCD type 2 (`valid_from <= order_ts < valid_to`), fusion des deltas de livraisons successives en relisant tout le bronze (prévu pour J2 et J3, non exercé faute de livraison).
- **Pseudonymisation** : nom, prénom et téléphone supprimés, email remplacé par un hachage salé (sel hors de Git), justification RGPD dans `docs/adr/004-pseudonymisation-clients.md`.
- **Évolution de schéma** : colonnes ajoutées, retirées ou renommées détectées et tracées par une ligne `SCHEMA` (`src/silver/evolution_schema.py`).
- **Logs web** : parsing par expression régulière native, sans UDF Python.

## 7. Couche gold (lot 4)

Modèle en étoile (`docs/modele-etoile.md`) : `fait_ventes` au grain de la commande, `dim_date`, `dim_produit` (une ligne par version), `dim_client`. Le prix catalogue applicable est celui de la version en vigueur à la date de commande (borne de début incluse, de fin exclue). Sept indicateurs, dont un top N par pays (fonction de fenêtre), une moyenne mobile sur 7 jours, le panier moyen par segment de client (KPI 6) et la détection d'incident web à l'heure.

Le job `src/gold/job.py` s'arrête en erreur si la table de faits n'a pas autant de lignes que la silver, ou si le CA de la gold diffère du CA recalculé depuis la silver. La jointure du prix passe par la diffusion de la dimension : le produit P00042 (25 041 commandes, ratio 321 sur la médiane) n'entraîne aucun déséquilibre. Plans d'exécution commentés : `docs/gold-explain.md`. **À mesurer** : durée du job gold sur les volumes complets, sortie réelle des plans `explain`.

## 8. Streaming des capteurs (lot 5)

Spark Structured Streaming sur les fichiers déposés dans HDFS (`docs/adr/005-streaming-capteurs.md`) : fenêtres fixes d'une minute, déduplication par `dropDuplicatesWithinWatermark`, watermark de 6 minutes.

| Watermark | Événements perdus | Mesures dans la fenêtre 08:00 |
|---|---|---|
| 2 minutes | 73 | 1 065 |
| 6 minutes (retenu) | 0 | 1 082 (= calcul batch de référence) |

10 783 lignes lues = 10 697 valides + 86 rejets (27 `JSON_INVALIDE`, 52 `VALEUR_MANQUANTE`, 7 `VALEUR_HORS_PLAGE` dont la valeur sentinelle -999) ; 201 doublons d'`event_id` écartés, soit 10 496 événements uniques (`docs/adr/005-streaming-capteurs.md`).

BG-44 et BG-45 sont fusionnés. Les alertes de seuil sont émises par mesure, après la déduplication : 60 alertes sur J1, soit 20 par métrique, comme annoncé par le profilage. L'écriture est idempotente : après un arrêt puis une reprise, et après une panne simulée qui efface la validation du dernier lot, il n'y a ni perte ni doublon (540 fenêtres, 60 alertes, 86 rejets aux passages 2 et 3). La preuve et son script sont dans `docs/preuves/BG-45-reprise-streaming.md`.

## 9. MapReduce contre Spark (lot 6)

Même calcul (CA par pays avec compteurs de lignes invalides) sur J1 : résultats identiques (101 203 lignes lues, 95 280 valides, 5 088 annulées, 832 invalides, CA 113 094 928,92 EUR sur 10 pays). Durée médiane sur 3 exécutions : **Spark 41,03 s, MapReduce 81 s** (facteur environ 1,97). Code : 182 lignes non vides pour Spark, 196 pour MapReduce. Le combiner réduit 95 280 enregistrements intermédiaires à 30. Limites de la comparaison (exécutions à des moments différents, ressources différentes, 3 mesures) : `docs/BG-48-comparaison-mapreduce-spark.md`.

## 10. Performance (lot 7)

BG-50, BG-51 et BG-52 sont fusionnés : traitement du skew sur P00042 par deux méthodes, salting et broadcast join (`docs/BG-50-diagnostic-correction-skew.md`, ratio de skew mesuré : 321) ; cache justifié et comparaison des compressions Snappy et ZSTD (`docs/BG-51-cache-compression.md`) ; réplication 3 contre erasure coding (`docs/adr/007-erasure-coding.md` et `docs/preuves/BG-52-replication-vs-erasure-coding.md`).

**En cours** : le benchmark d'une version naïve contre une version optimisée (BG-49) est en cours de fusion.

## 11. Industrialisation (lot 8)

- Configuration externalisée (`conf/app.json`, variables `BG_*`) et journalisation (`src/config.py`, `src/journal.py`).
- Tests pytest : tests unitaires de chaque couche et cas limites de la gold ; la CI GitHub Actions les lance à chaque pull request (`.github/workflows/ci.yml`).
- Table d'audit des exécutions : une ligne par exécution dans `/data/audit/runs` (durée, lignes lues et écrites, identifiant d'application YARN, statut), échecs compris (`src/audit.py`).
- Panne d'un DataNode simulée et mesurée (BG-57) : le nœud est affiché mort 642 s après son dernier signal, et ses blocs sont retirés à 909 s ; 100 % des blocs restent alors à 2 copies, sans perte ni lecture en échec, et tout revient à 3 copies 153 s après le redémarrage. Un job Spark sur YARN pendant lequel le DataNode est arrêté se termine normalement, avec les mêmes comptages que sans panne. Fiche d'incident : `docs/incidents/BG-57-panne-datanode.md`.
- Runbook d'exploitation (BG-60, `docs/runbook.md`) : démarrage, pipeline dans l'ordre avec les comptages attendus (vérifiés sur le cluster YARN), 8 fiches réflexes. Le contrôle avant exécution `scripts/etat_cluster.sh` a trouvé dès son premier passage un bloc resté sous-répliqué depuis le test de panne : le journal Spark d'un job écrit pendant l'arrêt du DataNode.
- **À faire** : brancher l'audit sur les jobs bronze et silver.

## 12. Limites et risques connus

1. Les tests Spark ont été exécutés et ils passent (après le correctif #34 de la session Spark partagée entre les tests).
2. Seul l'échantillon J1 a été fourni (100 000 commandes, contre environ 4 millions pour une livraison réelle selon le kit). Toutes les mesures, y compris l'exécution complète du pipeline sur YARN (`docs/preuves/BG-60-validation-runbook.md`), portent donc sur ce volume. Les comportements propres aux livraisons suivantes sont couverts par des tests, et non par une exécution sur des données réelles : fusion d'un delta de produits en SCD2 (`tests/test_scd2.py`), changement de schéma et partitions J1/J2 indépendantes (`tests/test_evolution_schema.py`).
3. Le CA du MapReduce et du Spark de BG-47 est calculé sur le CSV brut sans déduplication ; le CA de la gold part de la silver dédupliquée. Les deux chiffres ne sont donc pas comparables entre eux.

## 13. Conclusion

La chaîne bronze, silver et gold est écrite de bout en bout, avec des contrôles de comptage à chaque couche, une trace d'audit et une CI. Le pipeline complet a été exécuté sur le cluster YARN avec l'échantillon J1, seule livraison fournie (`docs/preuves/BG-60-validation-runbook.md`). Il reste à joindre la sortie réelle des plans d'exécution (BG-41) avant la livraison finale.
