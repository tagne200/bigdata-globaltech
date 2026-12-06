
"""BG-47 : chiffre d'affaires brut par pays avec Spark sur YARN.

Reproduit les regles du Mapper Hadoop Streaming BG-46 :
- meme fichier CSV et memes 10 champs ;
- premiere anomalie retenue dans l'ordre defini ;
- commandes CANCELLED exclues ;
- prix unitaire arrondi au centime avant multiplication ;
- aucune deduplication et aucun filtre de periode.
"""

import argparse
import time
from decimal import Decimal

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.silver.pays import normaliser_pays


CHAMPS = [
    "order_id", "order_ts", "customer_id", "product_id",
    "quantity", "unit_price_eur", "country",
    "warehouse_id", "channel", "status",
]

SCHEMA_CSV = ", ".join(f"{nom} STRING" for nom in CHAMPS)

# Dix champs CSV, en acceptant les virgules entre guillemets.
REGEX_CSV = r'^(?:"(?:[^"]|"")*"|[^",]*)(?:,(?:"(?:[^"]|"")*"|[^",]*)){9}$'

STATUTS = ["SHIPPED", "COMPLETED", "RETURNED", "CANCELLED"]


def analyser_commandes(df):
    """Analyse chaque ligne et lui attribue un seul compteur."""

    lignes = (
        df.withColumnRenamed("value", "ligne")
        if "value" in df.columns and "ligne" not in df.columns
        else df
    )

    if "ligne" not in lignes.columns:
        raise ValueError("BG-47 : colonne ligne absente")

    # Conserver les lignes brutes, y compris les en-tetes et anomalies.
    analyse = (
        lignes
        .withColumn(
            "_csv",
            F.from_csv(
                F.col("ligne"),
                SCHEMA_CSV,
                {"mode": "PERMISSIVE", "escape": '"'}
            )
        )
        .withColumn(
            "_entete",
            F.lower(F.trim(F.col("ligne"))).startswith("order_id,")
        )
        .withColumn("_format_ok", F.col("ligne").rlike(REGEX_CSV))
        .withColumn("_q_texte", F.trim(F.col("_csv.quantity")))
        .withColumn(
            "_quantite",
            F.expr("try_cast(_q_texte AS BIGINT)")
        )
        .withColumn(
            "_prix_texte",
            F.regexp_replace(
                F.trim(F.col("_csv.unit_price_eur")),
                ",", "."
            )
        )
        .withColumn(
            "_prix",
            F.expr("try_cast(_prix_texte AS DECIMAL(24,8))")
        )
        .withColumn(
            "pays",
            normaliser_pays(F.col("_csv.country"))
        )
        .withColumn(
            "_statut",
            F.upper(F.trim(F.col("_csv.status")))
        )
    )

    # Conditions de validite, avec gestion explicite des NULL.
    quantite_ok = F.coalesce(
        F.col("_q_texte").rlike(r"^[0-9]+$") &
        (F.col("_quantite") > 0),
        F.lit(False)
    )

    prix_ok = F.coalesce(
        F.col("_prix_texte").rlike(r"^[0-9]+(\.[0-9]+)?$") &
        (F.col("_prix") > 0),
        F.lit(False)
    )

    statut_ok = F.coalesce(
        F.col("_statut").isin(*STATUTS),
        F.lit(False)
    )

    # Comme BG-46, on ne conserve que la PREMIERE anomalie.
    analyse = analyse.withColumn(
        "compteur",
        F.when(F.col("_entete"), "en_tetes")
        .when(~F.col("_format_ok"), "invalides_format")
        .when(~quantite_ok, "invalides_quantite")
        .when(~prix_ok, "invalides_prix")
        .when(F.col("pays").isNull(), "invalides_pays")
        .when(~statut_ok, "invalides_statut")
        .when(F.col("_statut") == "CANCELLED", "exclues_annulees")
        .otherwise("lignes_valides")
    )

    # BG-46 : arrondir le prix UNITAIRE avant multiplication.
    prix_centimes = F.round(
        F.col("_prix") * F.lit(100), 0
    ).cast("long")

    return (
        analyse
        .withColumn(
            "montant_centimes",
            prix_centimes * F.col("_quantite")
        )
        .select("compteur", "pays", "montant_centimes")
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--livraison", default="J1",
                        choices=["J1", "J2", "J3"])
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName(f"BG-47-CA-Spark-{args.livraison}")
        .getOrCreate()
    )

    debut = time.monotonic()

    try:
        # Meme entree HDFS que BG-46, pas le Parquet Silver.
        entree = f"/data/landing/batch/{args.livraison}/commandes"
        sortie = f"/data/spark/ca_par_pays/{args.livraison}"

        brut = spark.read.text(f"{entree}/*.csv")

        resultat = analyser_commandes(brut)
        resultat.persist(StorageLevel.MEMORY_AND_DISK)

        try:
            # Compteurs Spark : agregations distribuees deterministes.
            compteurs = {
                ligne["compteur"]: ligne["count"]
                for ligne in resultat.groupBy("compteur").count().collect()
            }

            compteurs["lignes_lues"] = sum(compteurs.values())

            propres = resultat.filter(
                F.col("compteur") == "lignes_valides"
            )

            # Sommes en centimes entiers, jamais en float.
            ca = (
                propres.groupBy("pays")
                .agg(
                    F.sum("montant_centimes").cast("long").alias("ca_centimes"),
                    F.count("*").alias("nb_commandes")
                )
            )

            # Ecriture rejouable : meme livraison, meme destination.
            ca.write.mode("overwrite").parquet(sortie)

            # Relire ce qui a vraiment ete ecrit sur HDFS.
            resultats = (
                spark.read.parquet(sortie)
                .orderBy("pays")
                .collect()
            )

            total_centimes = 0
            total_commandes = 0

            print("===== RESULTATS SPARK : PAYS / CA_EUR / COMMANDES =====")

            for ligne in resultats:
                centimes = ligne["ca_centimes"]
                nombre = ligne["nb_commandes"]

                total_centimes += centimes
                total_commandes += nombre

                euros = Decimal(centimes) / Decimal(100)

                print(f"{ligne['pays']}\t{euros:.2f}\t{nombre}")

            if total_commandes != compteurs.get("lignes_valides", 0):
                raise RuntimeError("BG-47 : comptage des commandes incoherent")

            print("===== COMPTEURS SPARK =====")
            for nom, valeur in sorted(compteurs.items()):
                print(f"{nom}={valeur}")

            print(f"CA_TOTAL_EUR={Decimal(total_centimes) / Decimal(100):.2f}")
            print(f"PAYS_EN_SORTIE={len(resultats)}")
            print(f"DUREE_SPARK_S={time.monotonic() - debut:.2f}")
            print(f"SORTIE_HDFS={sortie}")

        finally:
            resultat.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
