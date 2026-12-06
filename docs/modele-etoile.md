# Modèle en étoile de la couche gold (BG-12)

- **Ticket Jira** : BG-12 (modèle) et BG-36 à BG-40 (réalisation)
- **Code** : `src/gold/dimensions.py`, `src/gold/prix.py`, `src/gold/fait_ventes.py`, `src/gold/kpi.py`, `src/gold/job.py`
- **Sorties HDFS** : `/data/gold/dim_date`, `dim_produit`, `dim_client`, `fait_ventes`, `kpi/<nom>`

## 1. Schéma

```mermaid
erDiagram
    FAIT_VENTES }o--|| DIM_DATE : "date_key"
    FAIT_VENTES }o--o| DIM_PRODUIT : "product_sk (version en vigueur)"
    FAIT_VENTES }o--|| DIM_CLIENT : "customer_id"
    FAIT_VENTES {
        string order_id PK
        int date_key FK
        string customer_id FK
        long product_sk FK
        string product_id
        string pays "dimension dégénérée"
        string canal "dimension dégénérée"
        string warehouse_id "dimension dégénérée"
        string status
        int quantity
        decimal unit_price_eur "prix facturé"
        decimal prix_catalogue_eur "prix de la version en vigueur"
        decimal montant_facture_eur
        decimal montant_catalogue_eur
        decimal remise_eur
        decimal remise_pct
        boolean ca_compte
    }
    DIM_DATE {
        int date_key PK
        date date
        int annee
        string annee_mois
        int jour_semaine
        boolean est_week_end
    }
    DIM_PRODUIT {
        long product_sk PK
        string product_id
        string family
        decimal prix_catalogue_eur
        date valid_from
        date valid_to
        boolean is_current
    }
    DIM_CLIENT {
        string customer_id PK
        string company_name
        string pays
        string segment
    }
```

**Grain de la table de faits** : une ligne par commande propre de la silver (`order_id` unique grâce à la déduplication de BG-31). Le jeu de données ne contient pas de commande à plusieurs lignes : une commande concerne un seul produit.

## 2. Choix de modélisation

| Choix | Raison |
|---|---|
| `dim_produit` : une ligne par **version** (SCD type 2), clé `product_sk` = `xxhash64(product_id, valid_from)` | le prix applicable est celui de la version en vigueur à la date de commande (règle de l'énoncé) ; la clé est calculée, donc identique dans la dimension et la table de faits sans relecture |
| `pays`, `canal`, `warehouse_id` laissés dans la table de faits | quelques codes sans attribut propre : une dimension de plus n'ajouterait qu'une jointure |
| `dim_client` sans nom, prénom, téléphone ni `email_hash` | minimisation RGPD : aucun indicateur n'en a besoin (ADR-004) |
| Segment vide devenu `Inconnu` | pour que ces clients apparaissent dans les analyses au lieu d'être exclus par un filtre |
| Montants en `DECIMAL(18,2)` | un `double` fait des erreurs d'arrondi binaires (3 x 0,10 + 0,20 = 0,5000000000000001) |
| Table de faits partitionnée par `livraison` | la gold est reconstruite en entier, mais le découpage permet de relire une livraison seule |

## 3. Règles métier appliquées

| Règle | Application |
|---|---|
| Chiffre d'affaires = quantité x prix facturé, hors commandes annulées | colonne `ca_compte` ; les commandes `RETURNED` comptent dans le CA |
| Prix catalogue applicable = version du produit en vigueur à `order_ts` | `valid_from <= order_ts < valid_to` (début inclus, fin exclue) ; sans version trouvée, prix nul et commande conservée |
| Fuseau de référence Europe/Paris | `date_key` est le jour de Paris : 00h30 le 1er février à Paris compte pour le 1er février |
| Remise = montant au prix catalogue - montant facturé | négative si le client a payé plus que le catalogue ; pourcentage nul si le catalogue vaut 0 |

## 4. Dictionnaire des colonnes de `fait_ventes`

| Colonne | Type | Description |
|---|---|---|
| `order_id` | texte | identifiant de commande (clé) |
| `date_key` | entier | jour de la commande, `AAAAMMJJ`, vers `dim_date` |
| `order_ts` | timestamp | date et heure de la commande |
| `customer_id` | texte | client, vers `dim_client` |
| `product_sk` | entier long | version de produit en vigueur à la commande, vers `dim_produit` (nul si aucune version) |
| `product_id` | texte | produit (clé naturelle) |
| `pays`, `canal`, `warehouse_id` | texte | pays de livraison (ISO 2), canal de vente, entrepôt expéditeur |
| `status` | texte | `SHIPPED`, `COMPLETED`, `RETURNED` ou `CANCELLED` (le plus avancé) |
| `quantity` | entier | quantité commandée |
| `unit_price_eur` | décimal | prix unitaire facturé |
| `prix_catalogue_eur` | décimal | prix catalogue applicable à la date de commande |
| `montant_facture_eur` | décimal | `quantity x unit_price_eur` |
| `montant_catalogue_eur` | décimal | `quantity x prix_catalogue_eur` |
| `remise_eur`, `remise_pct` | décimal | écart catalogue - facturé, et sa part du catalogue |
| `ca_compte`, `est_annulee`, `est_retournee` | booléen | drapeaux dérivés du statut |
| `livraison`, `ingest_date` | texte | traçabilité (J1 à J3 et date logique) |

## 5. Les indicateurs

| # | Fonction (`src/gold/kpi.py`) | Table `/data/gold/kpi/...` | Question métier |
|---|---|---|---|
| 1 | `kpi_ca_pays_mois` | `ca_pays_mois` | quel chiffre d'affaires par pays et par mois ? |
| 2 | `kpi_top_produits_par_pays` | `top_produits_par_pays` | quels sont les N produits les plus vendus par pays (fonction de fenêtre) ? |
| 3 | `kpi_moyenne_mobile_ca` | `moyenne_mobile_ca` | quelle tendance du CA quotidien, lissée sur 7 jours ? |
| 4 | `kpi_remise_par_famille` | `remise_par_famille` | quelle remise accorde-t-on par famille de produits ? |
| 5 | `kpi_annulation_retour_par_canal` | `annulation_retour_par_canal` | quel canal annule ou retourne le plus ? |
| 6 | `kpi_panier_moyen` | `panier_moyen` | quel est le montant moyen d'une commande, par segment de client ? |
| 7 | `kpi_erreurs_web_jour` et `kpi_incidents_web_heure` | `erreurs_web_jour`, `incidents_web_heure` | quel taux d'erreurs 404 et 500 par jour, et à quelle heure y a-t-il un incident ? |

Paramètres (nombre N du top, taille de la fenêtre, seuils d'incident) : section `gold` de `conf/app.json`.

## 6. Reconstruire la gold

```powershell
docker compose exec spark-client spark-submit src/gold/job.py
```

Le job relit la silver, vérifie que la table de faits compte autant de lignes que la silver et que le CA est identique à celui recalculé depuis la silver, écrit la gold, relit ce qu'il a écrit, puis affiche une ligne `BILAN gold ...`. Chaque exécution laisse une ligne dans `/data/audit/runs`.
