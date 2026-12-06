"""Petits jeux de données de test pour la couche gold (utilisés par les tests test_gold_*.py).

Les dates sont écrites en texte puis converties par Spark : un timestamp est ainsi lu dans le
fuseau de la session (Europe/Paris, voir conftest.py), comme en production, et non dans le
fuseau de la machine qui lance les tests.
"""
from pyspark.sql import functions as F

SCHEMA_COMMANDES = ("order_id string, order_ts string, customer_id string, product_id string, "
                    "quantity int, unit_price_eur string, country string, warehouse_id string, "
                    "channel string, status string, livraison string, ingest_date string")
SCHEMA_PRODUITS = ("product_id string, product_name string, family string, category string, "
                   "unit_price_eur string, valid_from string, valid_to string, is_current boolean")
SCHEMA_CLIENTS = ("customer_id string, company_name string, email_hash string, country string, "
                  "city string, segment string, created_at string, updated_at string")
FIN = "9999-12-31"   # valid_to de la version courante, comme dans src/silver/scd2.py


def commandes(spark, lignes):
    """lignes : (order_id, order_ts, product_id, quantity, prix, pays, canal, statut)."""
    complet = [(o, ts, "C1", p, q, prix, pays, "W1", canal, st, "J1", "2026-02-01")
               for (o, ts, p, q, prix, pays, canal, st) in lignes]
    df = spark.createDataFrame(complet, SCHEMA_COMMANDES)
    return (df.withColumn("order_ts", F.col("order_ts").cast("timestamp"))
            .withColumn("unit_price_eur", F.col("unit_price_eur").cast("decimal(12,2)")))


def produits(spark, lignes):
    """lignes : (product_id, valid_from, valid_to, prix, famille, is_current)."""
    complet = [(p, f"nom {p}", fam, "Cat", prix, debut, fin, cur)
               for (p, debut, fin, prix, fam, cur) in lignes]
    df = spark.createDataFrame(complet, SCHEMA_PRODUITS)
    return (df.withColumn("unit_price_eur", F.col("unit_price_eur").cast("decimal(12,2)"))
            .withColumn("valid_from", F.col("valid_from").cast("date"))
            .withColumn("valid_to", F.col("valid_to").cast("date")))


def clients(spark, lignes):
    """lignes : (customer_id, pays, segment) ; segment peut être None."""
    complet = [(c, f"Société {c}", "hash-" + c, pays, "Lyon", seg, "2025-01-01", "2026-01-01 00:00:00")
               for (c, pays, seg) in lignes]
    df = spark.createDataFrame(complet, SCHEMA_CLIENTS)
    return (df.withColumn("created_at", F.col("created_at").cast("date"))
            .withColumn("updated_at", F.col("updated_at").cast("timestamp")))


def ligne_par_cle(df, cle):
    """Renvoie {valeur de la clé: Row} : pratique pour vérifier une ligne précise."""
    return {r[cle]: r for r in df.collect()}
