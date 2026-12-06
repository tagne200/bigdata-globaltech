"""Prix catalogue applicable à la date de commande (ticket BG-37).

Règle métier de l'énoncé : le prix applicable est celui de la version du produit en vigueur
à `order_ts` (SCD type 2). Les versions de la silver (BG-32) respectent
    valid_from <= order_ts < valid_to        (valid_to exclu ; 9999-12-31 pour la version courante)
donc une commande tombe dans AU PLUS UNE version d'un produit.

Cas limites traités :
    - commande à l'instant exact valid_from      -> nouvelle version (borne début incluse)
    - commande à l'instant exact valid_to        -> version suivante (borne fin exclue)
    - commande avant la toute première version   -> aucun prix catalogue (null), la commande est gardée
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def joindre_prix_applicable(commandes: DataFrame, dim_produit: DataFrame) -> DataFrame:
    """Ajoute product_sk et prix_catalogue_eur (version en vigueur à order_ts) à chaque commande.

    Jointure à gauche : une commande sans version trouvée est conservée, avec des valeurs nulles,
    pour que le nombre de lignes reste égal à celui de la silver.
    """
    versions = dim_produit.select(
        F.col("product_id").alias("_pid"), "product_sk", "prix_catalogue_eur",
        F.col("valid_from").cast("timestamp").alias("_debut"),
        F.col("valid_to").cast("timestamp").alias("_fin"),
    )
    condition = (
        (commandes["product_id"] == versions["_pid"])
        & (commandes["order_ts"] >= versions["_debut"])
        & (commandes["order_ts"] < versions["_fin"])
    )
    # Le référentiel produits est petit (quelques centaines de versions) : on le diffuse à tous les
    # exécuteurs (broadcast). Le produit P00042, qui pèse 25 % des commandes, ne provoque donc aucun
    # déséquilibre : les commandes ne sont pas redistribuées par clé.
    return (commandes.join(F.broadcast(versions), condition, "left")
            .drop("_pid", "_debut", "_fin"))
