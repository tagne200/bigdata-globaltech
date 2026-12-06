"""Dimensions du modèle en étoile gold (ticket BG-36).

Trois dimensions, construites à partir des tables silver de l'équipe :
    dim_date      un jour par ligne, sur la période couverte par les commandes
    dim_produit   une ligne par VERSION de produit (historique SCD2 de BG-32)
    dim_client    une ligne par client (données personnelles déjà supprimées ou pseudonymisées)

Le pays de livraison, le canal et l'entrepôt restent dans la table de faits : ce sont des
dimensions dégénérées (quelques codes, aucun attribut propre), les isoler n'apporterait rien.
"""
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

# Noms des jours, du lundi (1) au dimanche (7) : on évite date_format("EEEE"), qui dépend de la langue.
JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]


def cle_produit(product_id: Column, valid_from: Column) -> Column:
    """Clé de substitution d'une version de produit : un entier calculé, identique partout.

    xxhash64 est déterministe : la dimension et la table de faits obtiennent la même clé
    pour la même version sans avoir besoin de se relire l'une l'autre.
    """
    return F.xxhash64(product_id, valid_from.cast("string"))


def cle_date(horodatage: Column) -> Column:
    """2026-01-13 14:16:49 -> 20260113 (jour de Paris, car le fuseau de session est Europe/Paris)."""
    return F.date_format(horodatage, "yyyyMMdd").cast("int")


def construire_dim_date(spark: SparkSession, debut: date, fin: date) -> DataFrame:
    """Un jour par ligne de `debut` à `fin` inclus (bornes = 1re et dernière commande)."""
    if fin < debut:
        raise ValueError(f"dim_date : la fin ({fin}) est avant le début ({debut})")
    nb_jours = (fin - debut).days + 1
    jours = spark.range(nb_jours).select(
        F.date_add(F.lit(debut), F.col("id").cast("int")).alias("date"))
    # dayofweek vaut 1 pour dimanche et 2 pour lundi : on le ramène à lundi = 1 ... dimanche = 7
    jour_iso = ((F.dayofweek("date") + 5) % 7) + 1
    return jours.select(
        cle_date(F.col("date").cast("timestamp")).alias("date_key"),
        "date",
        F.year("date").alias("annee"),
        F.quarter("date").alias("trimestre"),
        F.month("date").alias("mois"),
        F.date_format("date", "yyyy-MM").alias("annee_mois"),
        F.weekofyear("date").alias("semaine_iso"),
        F.dayofmonth("date").alias("jour"),
        jour_iso.alias("jour_semaine"),
        F.element_at(F.array(*[F.lit(j) for j in JOURS]), jour_iso).alias("nom_jour"),
        (jour_iso >= 6).alias("est_week_end"),
    )


def construire_dim_produit(produits_silver: DataFrame) -> DataFrame:
    """Une ligne par version de produit, avec sa période de validité [valid_from ; valid_to[."""
    return produits_silver.select(
        cle_produit(F.col("product_id"), F.col("valid_from")).alias("product_sk"),
        "product_id", "product_name", "family", "category",
        F.col("unit_price_eur").alias("prix_catalogue_eur"),
        "valid_from", "valid_to", "is_current",
    )


def construire_dim_client(clients_silver: DataFrame) -> DataFrame:
    """Une ligne par client. email_hash n'est pas repris : aucun besoin analytique, moins de risque."""
    return clients_silver.select(
        "customer_id", "company_name",
        F.col("country").alias("pays"),
        F.col("city").alias("ville"),
        # segment vide en silver : on le nomme 'Inconnu' pour qu'il apparaisse dans les analyses
        F.coalesce(F.col("segment"), F.lit("Inconnu")).alias("segment"),
        "created_at",
    )
