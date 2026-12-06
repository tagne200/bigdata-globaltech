"""Table de faits des ventes (ticket BG-36).

Grain : une ligne par commande propre de la silver (la déduplication de BG-31 garantit un
order_id unique). Chaque ligne reprend le prix FACTURÉ (silver) et le prix CATALOGUE applicable
à la date de commande (BG-37), ce qui donne la remise.

Règles métier (énoncé) :
    chiffre d'affaires = quantité x prix unitaire facturé, commandes non annulées
    -> ca_compte est faux pour les commandes CANCELLED ; les RETURNED comptent dans le CA.
Remise = montant au prix catalogue - montant facturé : positive si le client a payé moins que le
catalogue, négative s'il a payé plus (version de prix postérieure à la facture, par exemple).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.gold.dimensions import cle_date
from src.gold.prix import joindre_prix_applicable

MONTANT = DecimalType(18, 2)
POURCENTAGE = DecimalType(9, 4)


def construire_fait_ventes(commandes: DataFrame, dim_produit: DataFrame) -> DataFrame:
    """Transforme les commandes silver en table de faits (voir docs/modele-etoile.md)."""
    df = joindre_prix_applicable(commandes, dim_produit)

    montant_facture = (F.col("quantity") * F.col("unit_price_eur")).cast(MONTANT)
    montant_catalogue = (F.col("quantity") * F.col("prix_catalogue_eur")).cast(MONTANT)
    remise = (montant_catalogue - montant_facture).cast(MONTANT)
    # Division protégée : pas de pourcentage si le montant catalogue est nul ou inconnu.
    remise_pct = F.when(montant_catalogue > 0, (remise / montant_catalogue).cast(POURCENTAGE))

    return df.select(
        "order_id",
        cle_date(F.col("order_ts")).alias("date_key"),
        "order_ts", "customer_id", "product_sk", "product_id",
        F.col("country").alias("pays"), "warehouse_id",
        F.col("channel").alias("canal"), "status",
        "quantity", "unit_price_eur", "prix_catalogue_eur",
        montant_facture.alias("montant_facture_eur"),
        montant_catalogue.alias("montant_catalogue_eur"),
        remise.alias("remise_eur"),
        remise_pct.alias("remise_pct"),
        (F.col("status") != "CANCELLED").alias("ca_compte"),
        (F.col("status") == "CANCELLED").alias("est_annulee"),
        (F.col("status") == "RETURNED").alias("est_retournee"),
        "livraison", "ingest_date",
    )
