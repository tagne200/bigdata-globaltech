"""Indicateurs métier de la couche gold (tickets BG-38, BG-39 et BG-40).

Sept indicateurs, chacun dans une fonction qui reçoit des DataFrames et renvoie un DataFrame :

    BG-38  1. kpi_ca_pays_mois                   CA par pays et par mois
           2. kpi_top_produits_par_pays          top N produits par pays (fonction de fenêtre)
           3. kpi_moyenne_mobile_ca              moyenne mobile du CA quotidien par pays (fenêtre glissante)
    BG-39  4. kpi_remise_par_famille             remise moyenne par famille de produits
           5. kpi_annulation_retour_par_canal    taux d'annulation et de retour par canal
           6. kpi_panier_moyen                   panier moyen par segment de client
    BG-40  7. kpi_erreurs_web_jour               taux d'erreurs 404 et 500 par jour
              kpi_incidents_web_heure            détection d'incident à l'heure

Règle du CA (énoncé) : quantité x prix facturé, commandes non annulées (colonne ca_compte de la table de faits).
Hypothèse de lecture : une ligne de commande = une commande (le jeu ne contient pas de commandes
multi-lignes), donc le « panier » d'une commande est son montant.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _exiger_entier_positif(valeur, nom):
    if not isinstance(valeur, int) or isinstance(valeur, bool) or valeur < 1:
        raise ValueError(f"{nom} doit être un entier >= 1 (reçu {valeur!r})")


# ----------------------------------------------------------------------------- BG-38


def kpi_ca_pays_mois(fait: DataFrame) -> DataFrame:
    """KPI 1 : chiffre d'affaires et nombre de commandes par pays et par mois."""
    return (fait.filter(F.col("ca_compte"))
            .groupBy("pays", F.date_format("order_ts", "yyyy-MM").alias("annee_mois"))
            .agg(F.sum("montant_facture_eur").alias("ca_eur"), F.count("*").alias("nb_commandes"))
            .orderBy("pays", "annee_mois"))


def kpi_top_produits_par_pays(fait: DataFrame, dim_produit: DataFrame, n: int) -> DataFrame:
    """KPI 2 : les N produits qui font le plus de CA dans chaque pays.

    row_number (et non rank) : on obtient exactement N lignes par pays ; à CA égal, le plus
    petit product_id passe devant, ce qui rend le résultat identique d'une exécution à l'autre.
    """
    _exiger_entier_positif(n, "n")
    ca = (fait.filter(F.col("ca_compte")).groupBy("pays", "product_id")
          .agg(F.sum("montant_facture_eur").alias("ca_eur"), F.sum("quantity").alias("quantite")))
    classement = Window.partitionBy("pays").orderBy(F.desc("ca_eur"), F.asc("product_id"))
    top = ca.withColumn("rang", F.row_number().over(classement)).filter(F.col("rang") <= n)
    # libellé et famille de la version courante du produit (la plus parlante pour un tableau de bord)
    noms = dim_produit.filter(F.col("is_current")).select("product_id", "product_name", "family")
    return (top.join(F.broadcast(noms), "product_id", "left")
            .select("pays", "rang", "product_id", "product_name", "family", "ca_eur", "quantite")
            .orderBy("pays", "rang"))


def kpi_moyenne_mobile_ca(fait: DataFrame, dim_date: DataFrame, fenetre: int) -> DataFrame:
    """KPI 3 : moyenne mobile du CA quotidien, par pays, sur `fenetre` jours.

    On part d'une grille complète jours x pays : un jour sans vente compte pour 0 EUR au lieu de
    disparaître, sinon la moyenne serait faussée. `fenetre_complete` est faux pour les premiers
    jours, où la fenêtre n'a pas encore `fenetre` jours d'historique.
    """
    _exiger_entier_positif(fenetre, "fenetre")
    grille = dim_date.select("date_key", "date").crossJoin(fait.select("pays").distinct())
    ca_jour = (fait.filter(F.col("ca_compte")).groupBy("pays", "date_key")
               .agg(F.sum("montant_facture_eur").alias("ca_eur")))
    quotidien = (grille.join(ca_jour, ["pays", "date_key"], "left")
                 .withColumn("ca_jour_eur", F.coalesce(F.col("ca_eur"), F.lit(0).cast("decimal(18,2)"))))
    # fenêtre glissante : la ligne courante et les (fenetre - 1) précédentes, jour après jour
    glissante = Window.partitionBy("pays").orderBy("date").rowsBetween(-(fenetre - 1), 0)
    return (quotidien.select(
        "pays", "date_key", "date", "ca_jour_eur",
        F.round(F.avg("ca_jour_eur").over(glissante), 2).alias("moyenne_mobile_eur"),
        F.count(F.lit(1)).over(glissante).alias("jours_dans_fenetre"))
        .withColumn("fenetre_complete", F.col("jours_dans_fenetre") == fenetre)
        .orderBy("pays", "date"))


# ----------------------------------------------------------------------------- BG-39


def kpi_remise_par_famille(fait: DataFrame, dim_produit: DataFrame) -> DataFrame:
    """KPI 4 : remise par famille de produits (lignes comptées dans le CA, avec un prix catalogue connu).

    taux_remise_pondere : remise totale / montant catalogue total (pèse chaque commande selon son montant).
    remise_moyenne_pct  : moyenne simple des remises en pourcentage de chaque commande.
    """
    familles = dim_produit.select("product_sk", "family")
    base = fait.filter(F.col("ca_compte") & F.col("montant_catalogue_eur").isNotNull())
    agrege = (base.join(F.broadcast(familles), "product_sk")
              .groupBy("family")
              .agg(F.count("*").alias("nb_lignes"),
                   F.sum("montant_catalogue_eur").alias("montant_catalogue_eur"),
                   F.sum("remise_eur").alias("remise_totale_eur"),
                   F.avg("remise_pct").alias("_moyenne_pct")))
    return (agrege.select(
        "family", "nb_lignes", "montant_catalogue_eur", "remise_totale_eur",
        F.when(F.col("montant_catalogue_eur") > 0,
               F.round(F.col("remise_totale_eur") / F.col("montant_catalogue_eur"), 4)).alias("taux_remise_pondere"),
        F.round("_moyenne_pct", 4).alias("remise_moyenne_pct"))
        .orderBy("family"))


def kpi_annulation_retour_par_canal(fait: DataFrame) -> DataFrame:
    """KPI 5 : part des commandes annulées et retournées, par canal de vente.

    Le statut est le dernier connu (le plus avancé, règle de BG-31) : une commande COMPLETED
    puis CANCELLED est comptée comme annulée.
    """
    return (fait.groupBy("canal")
            .agg(F.count("*").alias("nb_commandes"),
                 F.sum(F.when(F.col("est_annulee"), 1).otherwise(0)).alias("nb_annulees"),
                 F.sum(F.when(F.col("est_retournee"), 1).otherwise(0)).alias("nb_retournees"))
            .withColumn("taux_annulation", F.round(F.col("nb_annulees") / F.col("nb_commandes"), 4))
            .withColumn("taux_retour", F.round(F.col("nb_retournees") / F.col("nb_commandes"), 4))
            .orderBy("canal"))


def kpi_panier_moyen(fait: DataFrame, dim_client: DataFrame) -> DataFrame:
    """KPI 6 : panier moyen (CA / nombre de commandes comptées) par segment de client.

    dim_client est petite : on la diffuse (broadcast) vers tous les exécuteurs plutôt que de mélanger la
    table de faits. Le segment vide est déjà nommé 'Inconnu' dans dim_client ; une commande dont le client
    est absent de dim_client est aussi rangée dans 'Inconnu' (jointure à gauche : aucune commande perdue).
    """
    segments = dim_client.select("customer_id", "segment")
    return (fait.filter(F.col("ca_compte"))
            .join(F.broadcast(segments), "customer_id", "left")
            .withColumn("segment", F.coalesce(F.col("segment"), F.lit("Inconnu")))
            .groupBy("segment")
            .agg(F.sum("montant_facture_eur").alias("ca_eur"), F.count("*").alias("nb_commandes"))
            .withColumn("panier_moyen_eur", F.round(F.col("ca_eur") / F.col("nb_commandes"), 2))
            .orderBy("segment"))


# ----------------------------------------------------------------------------- BG-40


def kpi_erreurs_web_jour(logs: DataFrame) -> DataFrame:
    """KPI 7 : taux d'erreurs par jour (404 = introuvable, 500 = erreur serveur, 5xx = toutes les erreurs serveur)."""
    statut = F.col("statut_http")
    return (logs.groupBy(F.to_date("horodatage").alias("jour"))
            .agg(F.count("*").alias("nb_requetes"),
                 F.sum(F.when(statut == 404, 1).otherwise(0)).alias("nb_404"),
                 F.sum(F.when(statut == 500, 1).otherwise(0)).alias("nb_500"),
                 F.sum(F.when(statut.between(500, 599), 1).otherwise(0)).alias("nb_5xx"))
            .withColumn("taux_404", F.round(F.col("nb_404") / F.col("nb_requetes"), 4))
            .withColumn("taux_500", F.round(F.col("nb_500") / F.col("nb_requetes"), 4))
            .withColumn("taux_5xx", F.round(F.col("nb_5xx") / F.col("nb_requetes"), 4))
            .orderBy("jour"))


def kpi_incidents_web_heure(logs: DataFrame, seuil_taux: float, min_requetes: int) -> DataFrame:
    """Détection d'incident : une heure est en incident si ses erreurs 5xx dépassent `seuil_taux`.

    Pourquoi l'heure et pas le jour ? Le profilage de J1 (docs/profilage-J1.md) montre un pic à 22 %
    d'erreurs le 7 janvier entre 14 h et 15 h, dilué à 1,7 % sur la journée entière : un taux
    quotidien ne le verrait pas. `min_requetes` évite de crier à l'incident pour 3 requêtes dont 3 en erreur.
    """
    if not 0 < seuil_taux <= 1:
        raise ValueError(f"seuil_taux doit être dans ]0 ; 1] (reçu {seuil_taux!r})")
    _exiger_entier_positif(min_requetes, "min_requetes")
    erreur_5xx = F.col("statut_http").between(500, 599)
    return (logs.groupBy(F.date_trunc("hour", F.col("horodatage")).alias("heure"))
            .agg(F.count("*").alias("nb_requetes"),
                 F.sum(F.when(erreur_5xx, 1).otherwise(0)).alias("nb_5xx"))
            .withColumn("taux_5xx", F.col("nb_5xx") / F.col("nb_requetes"))
            .withColumn("incident", (F.col("nb_requetes") >= min_requetes) & (F.col("taux_5xx") >= seuil_taux))
            .withColumn("taux_5xx", F.round(F.col("taux_5xx"), 4))
            .orderBy("heure"))
