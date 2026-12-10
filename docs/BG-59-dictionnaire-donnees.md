# BG-59 — Dictionnaire de données : Bronze, Silver et Gold

**Projet :** Big Data GlobalTech · **Ticket :** BG-59 · **État du code examiné :** branche `main` du dépôt `tagne200/bigdata-globaltech`, 10 décembre 2026. Types vérifiés avec `printSchema()` sur les tables produites par le pipeline à partir de l'échantillon J1.

## 1. Objet et méthode

Ce dictionnaire décrit les **colonnes, types, sources et règles** réellement présents dans les programmes PySpark, plutôt qu'un schéma théorique. Les schémas Bronze et Silver proviennent notamment de `src/bronze/ingestion.py`, `src/silver/schemas.py`, `src/silver/scd2.py`, `src/silver/nettoyage_clients.py` et `src/silver/parsing_logs.py`. La Gold repose sur `src/gold/dimensions.py`, `fait_ventes.py`, `prix.py`, `kpi.py` et `job.py`.

**Convention de type :** `STRING`, `INT`, `BIGINT`, `DATE`, `TIMESTAMP`, `BOOLEAN`, `DOUBLE`, `DECIMAL(p,s)` sont des types Spark. Les types des champs issus de `sum`, `avg`, `round` et des divisions sont ceux relevés par `printSchema()` sur les tables réelles. Les colonnes de partition écrites en texte (`ingest_date`, `jour`, `date_fenetre`, `date_alerte`) sont relues en `DATE` par l'inférence des partitions de Spark : c'est le type qu'un lecteur obtient. Le texte « obligatoire » désigne une **règle métier** ; un champ nullable en Bronze reste physiquement nullable.

**Périmètre :** quatre sources batch Bronze, les quatre tables Silver correspondantes, les tables de rejets, trois dimensions Gold, une table de faits, huit tables techniques de sortie pour les **sept indicateurs**, l'audit, et les trois tables écrites par le streaming des capteurs (partie 5.7). Le streaming ne passe pas par la Bronze batch : il lit directement le landing (`docs/adr/005-streaming-capteurs.md`). Seul l'échantillon J1 est fourni pour le projet ; les mentions de J2 et J3 décrivent ce que le code prévoit.

## 2. Vue d'ensemble et lignage

| Couche | Tables / chemins HDFS | Entrée | Objectif |
|---|---|---|---|
| Landing | `/data/landing/batch/Jx/<source>/` | CSV et fichiers logs du kit | Dépôt avant ingestion |
| Bronze | `/data/bronze/{commandes,produits,clients,logs_web}/` | Landing | Conservation des valeurs brutes en Parquet et traçabilité |
| Silver | `/data/silver/{commandes,produits,clients,logs_web}/` | Bronze | Typage, normalisation, déduplication et contrôles |
| Rejets | `/data/rejects/<source>/` | Silver | Lignes invalides et motif(s) |
| Gold | `/data/gold/{dim_date,dim_produit,dim_client,fait_ventes,kpi/...}/` | Silver | Modèle décisionnel et KPI |
| Gold streaming | `/data/gold/{capteurs_fenetres,alertes_capteurs}/`, `/data/rejects/capteurs/` | `/data/landing/capteurs/` | Agrégats par minute, alertes sur seuil, rejets du flux |
| Audit | `/data/audit/runs/` | Jobs instrumentés | Historique des exécutions, statut et volumes |

**Lignage principal :** `landing/commandes` → `bronze/commandes` → `silver/commandes` → `gold/fait_ventes` → KPI. Les produits alimentent `dim_produit` et fournissent le **prix catalogue de la version valable à la date de commande** ; les clients alimentent `dim_client` ; les logs alimentent les KPI web. Chaque mise à jour des références doit maintenir le grain (une ligne par commande dans `fait_ventes`).

## 3. Bronze — schéma brut conservé

**Stockage :** Parquet compressé Snappy, partitionné par `ingest_date`. Les fichiers CSV sont lus avec leurs en-têtes en schéma **tout texte** et mode `PERMISSIVE`. Le contenu mal formé est conservé dans `_corrupt_record` et n'est rejeté qu'en Silver. Pour les logs web, le fichier texte produit une colonne `ligne` ; il n'y a pas de colonne `_corrupt_record` créée par la lecture texte.

### 3.1 Commandes — `/data/bronze/commandes/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| order_id | STRING | CSV commandes | Identifiant de commande ; unicité contrôlée en Silver |
| order_ts | STRING | CSV commandes | Horodatage brut ; conversion ultérieure |
| customer_id | STRING | CSV commandes | Référence client ; existence contrôlée en Silver |
| product_id | STRING | CSV commandes | Référence produit ; existence contrôlée en Silver |
| quantity | STRING | CSV commandes | Valeur brute, peut contenir texte invalide |
| unit_price_eur | STRING | CSV commandes | Prix facturé brut, sans arrondi en Bronze |
| country | STRING | CSV commandes | Code ou libellé de pays brut |
| warehouse_id | STRING | CSV commandes | Entrepôt expéditeur |
| channel | STRING | CSV commandes | Canal de vente |
| status | STRING | CSV commandes | Statut brut |

### 3.2 Produits — `/data/bronze/produits/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| product_id | STRING | CSV produits | Identifiant naturel du produit |
| product_name | STRING | CSV produits | Libellé |
| family | STRING | CSV produits | Famille, variable selon la version |
| category | STRING | CSV produits | Catégorie |
| unit_price_eur | STRING | CSV produits | Prix catalogue brut |
| updated_at | STRING | CSV produits | Début de validité de la version, à convertir en DATE |
| extracted_at | STRING | CSV produits | Date d’extraction, à convertir en TIMESTAMP |

### 3.3 Clients — `/data/bronze/clients/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| customer_id | STRING | CSV clients | Clé client |
| company_name | STRING | CSV clients | Nom de société |
| contact_first_name | STRING | CSV clients | Donnée personnelle ; supprimée en Silver |
| contact_last_name | STRING | CSV clients | Donnée personnelle ; supprimée en Silver |
| email | STRING | CSV clients | Donnée personnelle ; pseudonymisée si valide |
| phone | STRING | CSV clients | Donnée personnelle ; supprimée en Silver |
| country | STRING | CSV clients | Pays brut |
| city | STRING | CSV clients | Ville |
| segment | STRING | CSV clients | Segment commercial |
| created_at | STRING | CSV clients | Création, convertie en DATE |
| updated_at | STRING | CSV clients | Mise à jour, convertie en TIMESTAMP |

### 3.4 Logs web — `/data/bronze/logs_web/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| ligne | STRING | Fichier texte Apache Combined étendu | Ligne brute intégrale, analysée par expression régulière en Silver |

### 3.5 Métadonnées techniques de la Bronze

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| _corrupt_record | STRING nullable | CSV commandes / produits / clients | Ligne CSV mal formée ; `NULL` si non mal formée |
| _source_file | STRING | Métadonnées du fichier Spark | Chemin du fichier source |
| _ingest_ts | TIMESTAMP | `current_timestamp()` | Date/heure réelle du traitement |
| livraison | STRING | Argument `--livraison` | J1, J2 ou J3 |
| ingest_date | DATE — colonne de partition (écrite en texte, relue en date) | Configuration de livraison | Date logique J1=`2026-02-01`, J2=`2026-03-01`, J3=`2026-04-01` |

**Attention :** la Bronze n'est **pas dédoublonnée**. Une colonne ajoutée dans une livraison ultérieure est conservée à l'ingestion car les colonnes CSV sont dérivées des en-têtes. Les tableaux ci-dessus recensent le **schéma métier initial** : les éventuelles évolutions J2/J3 doivent être ajoutées après lecture de leur schéma réel.

## 4. Silver — données contrôlées et typées

### 4.1 Commandes — `/data/silver/commandes/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| order_id | STRING | Bronze `order_id` | Clé métier unique après déduplication (BG-31) |
| order_ts | TIMESTAMP | Bronze `order_ts` | Date interprétée ; rejet si illisible ou hors mois de livraison |
| customer_id | STRING | Bronze `customer_id` | Client connu dans le référentiel Bronze |
| product_id | STRING | Bronze `product_id` | Produit connu dans le référentiel Bronze |
| quantity | INT | Bronze `quantity` | Entier strictement positif ; formats comme `2 pcs` rejetés |
| unit_price_eur | DECIMAL(12,2) | Bronze `unit_price_eur` | Prix strictement positif ; conversion par `parse_price` |
| country | STRING | Bronze `country` | Pays normalisé ; pays inconnu rejeté |
| warehouse_id | STRING | Bronze `warehouse_id` | Identifiant entrepôt conservé |
| channel | STRING | Bronze `channel` | Canal conservé |
| status | STRING | Bronze `status` | `trim` + majuscules ; SHIPPED, COMPLETED, RETURNED, CANCELLED |
| livraison | STRING | Bronze `livraison` | Traçabilité J1/J2/J3 |
| ingest_date | DATE, partition | Bronze `ingest_date` | Date de livraison logique ; partition de sortie |

**Règles qualité (`src/silver/quality.py`) :** `FORMAT_INVALIDE`, `DATE_INVALIDE`, `DATE_HORS_PERIODE`, `PAYS_INVALIDE`, `QUANTITE_INVALIDE`, `PRIX_INVALIDE`, `PRODUIT_ORPHELIN`, `CLIENT_ORPHELIN`, `STATUT_INVALIDE`. Les motifs peuvent se cumuler ; un rejet n'est écrit qu'une fois. Les doublons `EXACT` et `STATUT` sont comptés séparément. Invariant : **lues = propres + rejets + doublons**.

### 4.2 Produits SCD2 — `/data/silver/produits/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| product_id | STRING | Bronze `product_id` | Clé produit non vide |
| product_name | STRING | Bronze `product_name` | Libellé |
| family | STRING | Bronze `family` | Trim + mise en forme ; famille non vide |
| category | STRING | Bronze `category` | Catégorie |
| unit_price_eur | DECIMAL(12,2) | Bronze `unit_price_eur` | Prix catalogue strictement positif |
| valid_from | DATE | Bronze `updated_at` | Début de validité inclus |
| valid_to | DATE | Date suivante par produit ou 9999-12-31 | Fin de validité exclue |
| is_current | BOOLEAN | Absence de version suivante | TRUE uniquement sur la dernière version de chaque produit |
| extracted_at | TIMESTAMP | Bronze `extracted_at` | Date d’extraction ; départage des doublons de versions |
| livraison | STRING | Bronze `livraison` | Traçabilité |

**Règles produits :** rejet sur format, `product_id`, date de version, prix et famille invalides. Une seule ligne par couple `(product_id, valid_from)` ; à égalité, l'extraction la plus récente est retenue. L'historique est reconstruit en SCD2. Jointure temporelle : `valid_from <= order_ts < valid_to`.

### 4.3 Clients pseudonymisés — `/data/silver/clients/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| customer_id | STRING | Bronze `customer_id` | Identifiant non vide, unique après sélection de la version récente |
| company_name | STRING | Bronze `company_name` | Nom de société conservé |
| email_hash | STRING nullable | Bronze `email` et sel hors Git | Empreinte salée si e-mail valide, sinon NULL |
| country | STRING | Bronze `country` | Code pays normalisé |
| city | STRING | Bronze `city` | Ville nettoyée |
| segment | STRING nullable | Bronze `segment` | Segment nettoyé ; peut être NULL en Silver |
| created_at | DATE | Bronze `created_at` | Date de création |
| updated_at | TIMESTAMP | Bronze `updated_at` | Dernière mise à jour ; obligatoire pour départager les versions |
| livraison | STRING | Bronze `livraison` | Traçabilité |

**Confidentialité et doublons :** `contact_first_name`, `contact_last_name`, `phone` et `email` en clair ne sont **pas écrits en Silver**. Pour un `customer_id` présent plusieurs fois, la mise à jour la plus récente est conservée ; doublons `EXACT` et `ANCIEN` séparés. Rejets : `FORMAT_INVALIDE`, `CLIENT_ID_INVALIDE`, `DATE_INVALIDE`.

### 4.4 Logs web structurés — `/data/silver/logs_web/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| ip | STRING | Groupe 1 de la ligne Apache | Adresse IP brute |
| horodatage | TIMESTAMP | Date du log | Format Apache `dd/MMM/yyyy:HH:mm:ss Z` ou date alternative reconnue |
| methode | STRING | Ligne Apache | Méthode HTTP |
| url | STRING | Ligne Apache | Chemin de la requête |
| protocole | STRING | Ligne Apache | HTTP/version |
| statut_http | INT | Ligne Apache | Code compris entre 100 et 599 |
| taille_octets | BIGINT nullable | Ligne Apache | `-` devient NULL |
| referer | STRING | Ligne Apache | Référent HTTP |
| user_agent | STRING | Ligne Apache | Agent utilisateur |
| temps_reponse | BIGINT | Ligne Apache | Durée en millisecondes |
| _source_file | STRING | Bronze `_source_file` | Fichier d’origine |
| _ingest_ts | TIMESTAMP | Bronze `_ingest_ts` | Date d’ingestion |
| ingest_date | DATE | Bronze `ingest_date` | Date de livraison logique |
| livraison | STRING, partition | Bronze `livraison` | Partition de sortie |

**Règles logs :** parsing avec `regexp_extract` sans UDF ; une ligne mal formée, une date invalide ou un code HTTP hors `[100, 599]` part dans les rejets avec `motif_rejet` (`FORMAT_INVALIDE`, `DATE_INVALIDE`, `STATUT_HTTP_INVALIDE`). La Silver ne conserve ni `ligne` brute ni `motif_rejet`.

### 4.5 Rejets — `/data/rejects/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| source | STRING | Job Silver commandes / produits / clients | Nom de la source ; présent sur les rejets de ces trois flux |
| livraison | STRING / partition | Bronze | J1/J2/J3 |
| ingest_date | DATE | Bronze commandes | Présent dans le schéma des rejets commandes et logs web |
| motifs | ARRAY<STRING> | Évaluation qualité commandes, produits, clients | Une ou plusieurs raisons ; suivi du contrôle cumulatif |
| ligne_origine | STRING (JSON) | Champs sources | Preuve du rejet ; PII réduites pour les clients |
| run_id | STRING | Identifiant du run | Traçabilité |
| rejete_le | TIMESTAMP | `current_timestamp()` | Instant de rejet |
| ligne | STRING | Logs web seulement | Ligne brute Apache |
| motif_rejet | STRING | Logs web seulement | Motif unique ; les rejets logs gardent aussi les champs parsés et `run_id` |

Les **schémas de rejets ne sont pas strictement identiques** entre toutes les sources. Les commandes, produits et clients utilisent principalement `motifs: ARRAY<STRING>` ; les logs web utilisent `motif_rejet: STRING`. Il ne faut pas présenter ces tables comme une seule table physique uniforme.

## 5. Gold — modèle en étoile

La Gold est reconstruite par `src/gold/job.py` à partir de la Silver. La table de faits représente **une ligne par commande Silver** ; trois dimensions servent à l'analyse. Le code laisse `pays`, `canal` et `warehouse_id` directement dans la table de faits (dimensions dégénérées), choix à faire valider par rapport au cadrage initial.

### 5.1 Dimension Date — `/data/gold/dim_date/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| date_key | INT, PK | Date d’une commande | Clé `yyyyMMdd`, fuseau Europe/Paris |
| date | DATE | Séquence de jours de la période | Un jour par ligne, bornes incluses |
| annee | INT | `year(date)` | Année |
| trimestre | INT | `quarter(date)` | Trimestre |
| mois | INT | `month(date)` | Mois |
| annee_mois | STRING | `date_format(date, yyyy-MM)` | Période mensuelle |
| semaine_iso | INT | `weekofyear(date)` | Semaine ISO |
| jour | INT | `dayofmonth(date)` | Jour du mois |
| jour_semaine | INT | Calcul du jour ISO | Lundi=1, dimanche=7 |
| nom_jour | STRING | Correspondance lundi...dimanche | Nom français |
| est_week_end | BOOLEAN | Jour ISO >= 6 | Samedi / dimanche |

### 5.2 Dimension Produit — `/data/gold/dim_produit/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| product_sk | BIGINT, PK logique | `xxhash64(product_id, valid_from)` | Clé d’une version SCD2 |
| product_id | STRING | Silver produits | Clé naturelle |
| product_name | STRING | Silver produits | Libellé |
| family | STRING | Silver produits | Famille à cette version |
| category | STRING | Silver produits | Catégorie |
| prix_catalogue_eur | DECIMAL(12,2) | Silver `unit_price_eur` | Prix catalogue de la version |
| valid_from | DATE | Silver SCD2 | Borne incluse |
| valid_to | DATE | Silver SCD2 | Borne exclue |
| is_current | BOOLEAN | Silver SCD2 | Version courante |

### 5.3 Dimension Client — `/data/gold/dim_client/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| customer_id | STRING, PK logique | Silver clients | Clé de liaison |
| company_name | STRING | Silver clients | Société |
| pays | STRING | Silver `country` | Pays |
| ville | STRING | Silver `city` | Ville |
| segment | STRING | Silver `segment` | NULL remplacé par `Inconnu` |
| created_at | DATE | Silver clients | Création |

### 5.4 Table de faits — `/data/gold/fait_ventes/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| order_id | STRING, grain / PK logique | Silver commandes | Une ligne par commande |
| date_key | INT, FK | Silver `order_ts` | Date du jour `yyyyMMdd` vers `dim_date` |
| order_ts | TIMESTAMP | Silver commandes | Date de commande |
| customer_id | STRING, FK | Silver commandes | Vers `dim_client` |
| product_sk | BIGINT nullable, FK | Jointure Silver / `dim_produit` | Version valide à `order_ts` ; NULL si absence |
| product_id | STRING | Silver commandes | Clé naturelle du produit |
| pays | STRING | Silver `country` | Pays de livraison |
| warehouse_id | STRING | Silver commandes | Entrepôt |
| canal | STRING | Silver `channel` | Canal commercial |
| status | STRING | Silver commandes | Statut final normalisé |
| quantity | INT | Silver commandes | Quantité |
| unit_price_eur | DECIMAL(12,2) | Silver commandes | Prix facturé à l’unité |
| prix_catalogue_eur | DECIMAL(12,2), nullable | Dimension produit | Prix catalogue à la date de commande |
| montant_facture_eur | DECIMAL(18,2) | `quantity * unit_price_eur` | Montant facturé |
| montant_catalogue_eur | DECIMAL(18,2), nullable | `quantity * prix_catalogue_eur` | Montant au catalogue |
| remise_eur | DECIMAL(18,2), nullable | Catalogue – facturé | Écart monétaire |
| remise_pct | DECIMAL(9,4), nullable | `remise_eur / montant_catalogue_eur` | NULL si catalogue nul ou absent |
| ca_compte | BOOLEAN | `status != CANCELLED` | RETURNED reste dans le CA selon l’énoncé |
| est_annulee | BOOLEAN | `status = CANCELLED` | Drapeau annulation |
| est_retournee | BOOLEAN | `status = RETURNED` | Drapeau retour |
| livraison | STRING, partition | Silver commandes | J1, J2 ou J3 |
| ingest_date | DATE | Silver commandes | Date logique d’ingestion |

**Contrôles du job Gold :** comptage `fait_ventes = silver/commandes` ; `CA Gold = CA Silver` recalculé sur les non-annulées ; après écriture en Parquet, recompter la table de faits. Le lien au prix catalogue est une **jointure gauche temporelle** ; une commande sans prix disponible n'est pas supprimée.

### 5.5 Tables des indicateurs Gold — `/data/gold/kpi/`

Les **sept KPI métier** produisent **huit tables**, car le KPI web comporte une table journalière et une table horaire. Les types ci-dessous sont ceux relevés par `printSchema()`. Les sommes de montants `DECIMAL(18,2)` donnent `DECIMAL(28,2)` (Spark ajoute 10 chiffres à la précision d'une somme) ; les moyennes donnent `DECIMAL(29,2)` après arrondi ; les taux calculés par division d'entiers sont en `DOUBLE`.

**`ca_pays_mois`** — CA et nombre de commandes non annulées par pays et mois.

Colonnes : `pays: STRING ; annee_mois: STRING ; ca_eur: DECIMAL(28,2) ; nb_commandes: BIGINT`.

**`top_produits_par_pays`** — Top N selon CA, tri secondaire par produit ; `row_number`.

Colonnes : `pays: STRING ; rang: INT ; product_id: STRING ; product_name: STRING ; family: STRING ; ca_eur: DECIMAL(28,2) ; quantite: BIGINT`.

**`moyenne_mobile_ca`** — Grille jour × pays ; jours sans vente à 0 ; fenêtre glissante.

Colonnes : `pays: STRING ; date_key: INT ; date: DATE ; ca_jour_eur: DECIMAL(28,2) ; moyenne_mobile_eur: DECIMAL(29,2) ; jours_dans_fenetre: BIGINT ; fenetre_complete: BOOLEAN`.

**`remise_par_famille`** — Famille produit ; lignes CA connues au catalogue.

Colonnes : `family: STRING ; nb_lignes: BIGINT ; montant_catalogue_eur: DECIMAL(28,2) ; remise_totale_eur: DECIMAL(28,2) ; taux_remise_pondere: DECIMAL(33,4) ; remise_moyenne_pct: DECIMAL(10,4)`.

**`annulation_retour_par_canal`** — Part des commandes par statut et canal.

Colonnes : `canal: STRING ; nb_commandes: BIGINT ; nb_annulees: BIGINT ; nb_retournees: BIGINT ; taux_annulation: DOUBLE ; taux_retour: DOUBLE`.

**`panier_moyen`** — CA / commandes par segment, `Inconnu` si absent.

Colonnes : `segment: STRING ; ca_eur: DECIMAL(28,2) ; nb_commandes: BIGINT ; panier_moyen_eur: DECIMAL(29,2)`.

**`erreurs_web_jour`** — Codes HTTP par jour.

Colonnes : `jour: DATE ; nb_requetes: BIGINT ; nb_404: BIGINT ; nb_500: BIGINT ; nb_5xx: BIGINT ; taux_404, taux_500, taux_5xx: DOUBLE`.

**`incidents_web_heure`** — Incident si taux 5xx >= seuil ET nb requêtes >= minimum.

Colonnes : `heure: TIMESTAMP ; nb_requetes: BIGINT ; nb_5xx: BIGINT ; taux_5xx: DOUBLE ; incident: BOOLEAN`.

### 5.6 Audit — `/data/audit/runs/`

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| run_id | STRING | Identifiant exécution | Unique par exécution logique |
| job | STRING | Nom du job | Ex. gold |
| livraison | STRING nullable | Contexte du job | J1/J2/J3 si concerné |
| debut | TIMESTAMP | Début UTC | Heure début |
| fin | TIMESTAMP | Fin UTC | Heure fin |
| duree_s | DOUBLE | Différence des instants | Durée en secondes |
| statut | STRING | Résultat | SUCCES ou ECHEC |
| lignes_lues | BIGINT nullable | Bilan de l’exécution | Compte source |
| lignes_ecrites | BIGINT nullable | Bilan de l’exécution | Compte sortie |
| details | STRING JSON nullable | Bilan détaillé | Sérialisé en JSON |
| erreur | STRING nullable | Exception | Message tronqué à 500 caractères |
| spark_app_id | STRING nullable | SparkContext | Identifiant Spark/YARN |
| jour | DATE, partition | Date UTC du début | Écrite en texte AAAA-MM-JJ, relue en date |

### 5.7 Tables du streaming des capteurs — BG-42 à BG-45

Écrites par `src/streaming/capteurs.py` (Structured Streaming, sink fichier Parquet avec checkpoint dans `/checkpoints/capteurs/ecriture/<table>`). Le flux lit `/data/landing/capteurs/*.jsonl` avec un schéma explicite, déduplique sur `event_id` à l'intérieur d'un watermark de 6 minutes, puis écrit trois tables. Les fichiers de chaque table sont écrits une seule fois : un lot rejoué après une panne est reconnu par le journal `_spark_metadata` et ignoré (preuve : `docs/preuves/BG-45-reprise-streaming.md`).

**`/data/gold/capteurs_fenetres/`** — une ligne par capteur, mesure et minute (fenêtre fixe d'une minute, écrite quand le watermark la ferme).

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| debut_fenetre | TIMESTAMP | `window(horodatage, '1 minute')` | Début de la minute |
| fin_fenetre | TIMESTAMP | idem | Fin de la minute (exclue) |
| site, country, machine_id, sensor_id, metrique, unit | STRING | Événement capteur | Clés de regroupement |
| nb_mesures | BIGINT | `count` | Mesures valides et dédoublonnées dans la minute |
| valeur_moyenne | DOUBLE | `avg(valeur)` | Arrondie à 3 décimales |
| valeur_min, valeur_max | DOUBLE | `min`, `max` | Bornes de la minute |
| date_fenetre | DATE, partition | `date_format(debut_fenetre, 'yyyy-MM-dd')` | Écrite en texte, relue en date |

**`/data/gold/alertes_capteurs/`** — une ligne par mesure au-dessus de son seuil, après déduplication.

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| event_id | STRING | Événement capteur | Identifiant unique de la mesure |
| horodatage_mesure | TIMESTAMP | `horodatage` de l'événement | Instant de la mesure |
| site, country, machine_id, sensor_id, metrique, unit | STRING | Événement capteur | Contexte de l'alerte |
| valeur | DOUBLE | Mesure | Valeur dépassant le seuil |
| seuil | DOUBLE | Règle métier | temperature > 85, vibration > 12, pression > 8 |
| depassement | DOUBLE | `valeur - seuil` | Arrondi à 3 décimales |
| detectee_le | TIMESTAMP | `current_timestamp()` | Instant de détection |
| date_alerte | DATE, partition | `date_format(horodatage_mesure, 'yyyy-MM-dd')` | Écrite en texte, relue en date |

**`/data/rejects/capteurs/`** — événements invalides du flux (pas de partition, petit volume).

| Colonne | Type Spark | Origine / rôle | Règle ou transformation |
| --- | --- | --- | --- |
| event_id, sensor_id, metrique | STRING nullable | Événement, si lisible | NULL si le JSON est illisible |
| motifs | ARRAY<STRING> | Contrôles du flux | `JSON_INVALIDE`, `VALEUR_MANQUANTE`, `DATE_INVALIDE`, `VALEUR_NON_NUMERIQUE`, `VALEUR_HORS_PLAGE` (valeur sentinelle -999 ou hors plage physique) |
| ligne_origine | STRING | Ligne JSON brute | Preuve du rejet |
| _source_file | STRING | Fichier du landing | Traçabilité |
| rejete_le | TIMESTAMP | `current_timestamp()` | Instant du rejet |

Sur l'échantillon J1 complet (120 fichiers) : 540 fenêtres, 60 alertes, 86 rejets, 0 doublon.

### 5.8 Accès aux tables (BG-26)

Le groupe `data_eng` lit et écrit toutes les couches ; le groupe `analyst` lit uniquement `/data/gold/` ; `/checkpoints` est réservé au compte de service. Les droits sont posés par ACL héritées (`docs/adr/006-droits-quotas-hdfs.md`).

## 6. Règles transversales et traçabilité

| Règle | Application | Source dans le code |
|---|---|---|
| Conservation en Bronze | CSV lus en texte, `_corrupt_record` conservé, ajout de métadonnées | `src/bronze/ingestion.py` |
| Rejet à motif(s) | Une ligne incorrecte est isolée avec la raison ; ne pas effacer l'entrée d'origine | `src/silver/quality.py`, `scd2.py`, `nettoyage_clients.py`, `parsing_logs.py` |
| Déduplication | Une seule commande Silver par `order_id` après priorité de statut ; produits SCD2 versionnés ; clients dernière mise à jour | `src/silver/deduplication.py`, `scd2.py`, `nettoyage_clients.py` |
| Argent | Utiliser DECIMAL, pas FLOAT/DOUBLE pour les montants comptables | `src/silver/schemas.py`, `src/gold/fait_ventes.py` |
| CA | Montant = quantité × prix facturé ; exclure CANCELLED, inclure RETURNED | `src/gold/fait_ventes.py` |
| Version produit | `[valid_from, valid_to[`, jointure sur horodatage de commande | `src/gold/prix.py` |
| Confidentialité | Suppression des noms/contact en clair et hachage salé de l'e-mail ; pas d'`email_hash` dans dim_client | `src/silver/nettoyage_clients.py`, `src/gold/dimensions.py` |
| Rejeu | Bronze écrasement dynamique par date ; Gold reconstruction complète | `src/bronze/ingestion.py`, `src/gold/job.py` |
| Contrôles fin de job | Lignes lues/écrites, rejets, doublons et CA cohérents | Jobs `src/silver/*`, `src/gold/job.py` |

## 7. Points ouverts

1. Confirmer avec l'équipe la décision de laisser `pays`, `canal` et `warehouse_id` comme **dimensions dégénérées** plutôt que créer trois dimensions physiques distinctes (écart avec l'intention de cadrage évoquée dans la PR n° 35).
2. Seul l'échantillon J1 est fourni : le schéma Bronze est évolutif (une colonne ajoutée dans une livraison serait conservée, relue avec `mergeSchema`), mais aucune évolution réelle n'a pu être observée. Le cas est couvert par `tests/test_evolution_schema.py`.

Les types des agrégats, notés « calculé » dans la première version, ont été relevés sur les tables réelles. L'exécution complète sur YARN est prouvée dans `docs/preuves/BG-60-validation-runbook.md`.

## 8. Références dans le dépôt

- Bronze : `src/bronze/ingestion.py` ; `docs/donnees-brutes.md`.
- Silver : `src/silver/schemas.py`, `quality.py`, `deduplication.py`, `scd2.py`, `nettoyage_clients.py`, `parsing_logs.py`, ainsi que les quatre jobs `commandes.py`, `produits.py`, `clients.py`, `logs_web.py`.
- Gold : `src/gold/dimensions.py`, `prix.py`, `fait_ventes.py`, `kpi.py`, `job.py` ; `docs/modele-etoile.md`.
- Audit : `src/audit.py` ; architecture : `docs/architecture.md`.
- Streaming : `src/streaming/capteurs.py` ; `docs/adr/005-streaming-capteurs.md`.
- Droits et quotas : `scripts/hdfs_droits_quotas.sh` ; `docs/adr/006-droits-quotas-hdfs.md`.
