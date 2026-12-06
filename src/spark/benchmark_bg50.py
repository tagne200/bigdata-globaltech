
"""
BG-50 — Diagnostic et correction du skew sur P00042.

Méthodes comparées :
1. Jointure classique (Sort-Merge Join possible).
2. Jointure avec salting.
3. Broadcast Join.

Trois mesures par méthode.
Même résultat métier obligatoire.
"""

import statistics
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


COMMANDES_PATH = (
    "/data/bronze/commandes/ingest_date=2026-02-01"
)

PRODUITS_PATH = (
    "/data/bronze/produits/ingest_date=2026-02-01"
)

PRODUIT_SKEW = "P00042"
NB_SALTS = 8
NB_PARTITIONS = 8
REPETITIONS = 3


# ============================================================
# 1. LECTURE DES DONNÉES
# ============================================================

def lire_donnees(spark):

    commandes = (
        spark.read.parquet(COMMANDES_PATH)
        .filter(F.col("_corrupt_record").isNull())
        .select("order_id", "product_id")
        .filter(F.col("product_id").isNotNull())
        .cache()
    )

    # Une seule ligne par produit dans le référentiel.
    # min(family) garantit un choix déterministe
    # si plusieurs lignes décrivent le même produit.
    produits = (
        spark.read.parquet(PRODUITS_PATH)
        .filter(F.col("_corrupt_record").isNull())
        .filter(F.col("product_id").isNotNull())
        .groupBy("product_id")
        .agg(F.min("family").alias("family"))
        .cache()
    )

    return commandes, produits


# ============================================================
# 2. DIAGNOSTIC DU SKEW
# ============================================================

def diagnostiquer_skew(commandes):

    frequences = (
        commandes.groupBy("product_id")
        .count()
        .collect()
    )

    nombres = [ligne["count"] for ligne in frequences]

    maximum = max(nombres)
    mediane = statistics.median(nombres)
    ratio = maximum / mediane

    produit_max = max(
        frequences,
        key=lambda ligne: ligne["count"]
    )["product_id"]

    print("\n===== DIAGNOSTIC SKEW =====")
    print(f"PRODUIT_MAX={produit_max}")
    print(f"MAX_COMMANDES={maximum}")
    print(f"MEDIANE_COMMANDES={mediane}")
    print(f"RATIO_MAX_MEDIANE={ratio:.2f}")

    # Examiner la répartition des lignes entre partitions.
    repartition = commandes.repartition(
        NB_PARTITIONS, "product_id"
    )

    tailles = repartition.rdd.mapPartitionsWithIndex(
        lambda i, lignes: [(i, sum(1 for _ in lignes))]
    ).collect()

    print("TAILLES_PARTITIONS=", sorted(tailles))

    # Distribution des commandes du produit chaud
    # entre les clés salées.
    salage = (
        commandes
        .filter(F.col("product_id") == PRODUIT_SKEW)
        .withColumn(
            "_salt",
            F.pmod(
                F.xxhash64("order_id"),
                F.lit(NB_SALTS)
            )
        )
        .groupBy("_salt")
        .count()
        .orderBy("_salt")
        .collect()
    )

    print(
        "REPARTITION_P00042_APRES_SALTING=",
        [(x["_salt"], x["count"]) for x in salage]
    )


# ============================================================
# 3. MÉTHODE 1 — JOINTURE CLASSIQUE
# ============================================================

def jointure_classique(commandes, produits):

    return commandes.join(
        produits,
        on="product_id",
        how="inner"
    )


# ============================================================
# 4. MÉTHODE 2 — SALTING
# ============================================================

def jointure_salting(commandes, produits):

    # Répartir P00042 sur 8 clés artificielles.
    commandes_salees = commandes.withColumn(
        "_salt",
        F.when(
            F.col("product_id") == PRODUIT_SKEW,
            F.pmod(
                F.xxhash64("order_id"),
                F.lit(NB_SALTS)
            )
        ).otherwise(F.lit(0))
    )

    # Répliquer uniquement P00042 dans le référentiel.
    produits_sales = produits.withColumn(
        "_salt",
        F.explode(
            F.when(
                F.col("product_id") == PRODUIT_SKEW,
                F.sequence(
                    F.lit(0),
                    F.lit(NB_SALTS - 1)
                )
            ).otherwise(F.array(F.lit(0)))
        )
    )

    return (
        commandes_salees.join(
            produits_sales,
            on=["product_id", "_salt"],
            how="inner"
        )
        .drop("_salt")
    )


# ============================================================
# 5. MÉTHODE 3 — BROADCAST JOIN
# ============================================================

def jointure_broadcast(commandes, produits):

    return commandes.join(
        F.broadcast(produits),
        on="product_id",
        how="inner"
    )


# ============================================================
# 6. CALCUL MÉTIER IDENTIQUE
# ============================================================

def calculer_resultat(df):

    lignes = (
        df.groupBy("family")
        .agg(F.count("*").alias("nb_commandes"))
        .collect()
    )

    return tuple(sorted(
        (str(ligne["family"]), int(ligne["nb_commandes"]))
        for ligne in lignes
    ))


# ============================================================
# 7. BENCHMARK
# ============================================================

def main():

    spark = (
        SparkSession.builder
        .appName("BG-50-Skew-P00042")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Désactiver le broadcast automatique :
    # la jointure classique ne doit pas devenir
    # automatiquement une jointure broadcast.
    spark.conf.set(
        "spark.sql.autoBroadcastJoinThreshold", -1
    )

    # AQE désactivé pour isoler nos deux méthodes.
    spark.conf.set(
        "spark.sql.adaptive.enabled", "false"
    )

    spark.conf.set(
        "spark.sql.shuffle.partitions", NB_PARTITIONS
    )

    try:
        commandes, produits = lire_donnees(spark)

        print("COMMANDES=", commandes.count())
        print("PRODUITS_UNIQUES=", produits.count())

        diagnostiquer_skew(commandes)

        methodes = {
            "classique": jointure_classique,
            "salting": jointure_salting,
            "broadcast": jointure_broadcast,
        }

        reference = None
        mesures = {nom: [] for nom in methodes}

        # Un échauffement par méthode, hors mesures.
        for nom, methode in methodes.items():
            resultat = calculer_resultat(
                methode(commandes, produits)
            )

            if reference is None:
                reference = resultat
            elif resultat != reference:
                raise AssertionError(
                    f"Résultat incorrect : {nom}"
                )

        print("\n===== BENCHMARK =====")

        # Alterner les méthodes à chaque répétition.
        for repetition in range(1, REPETITIONS + 1):

            for nom, methode in methodes.items():

                debut = time.perf_counter()

                resultat = calculer_resultat(
                    methode(commandes, produits)
                )

                duree = time.perf_counter() - debut

                if resultat != reference:
                    raise AssertionError(
                        f"Résultat différent : {nom}"
                    )

                mesures[nom].append(duree)

                print(
                    f"METHODE={nom} | "
                    f"REPETITION={repetition} | "
                    f"DUREE={duree:.2f} s",
                    flush=True
                )

        print("\n===== RESULTATS FINAUX =====")

        for nom, durees in mesures.items():
            mediane = statistics.median(durees)

            print(
                f"MEDIANE_{nom.upper()}={mediane:.2f} s"
            )

        print(
            "TOTAL_COMMANDES_JOINTES=",
            sum(nombre for _, nombre in reference)
        )

        print("RESULTATS_METIER_IDENTIQUES=OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
