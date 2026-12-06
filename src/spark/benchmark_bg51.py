
"""
BG-51 — Cache justifié et compression Parquet.

Compare :
1. Sans cache et avec cache (3 répétitions).
2. Compression Snappy et ZSTD :
   - durée d'écriture
   - taille sur HDFS
   - durée de lecture (3 répétitions)

Les données doivent rester identiques.
"""

import statistics
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


SOURCE = "/data/bronze/commandes/ingest_date=2026-02-01"
SORTIE = "/data/benchmarks/bg51"

CODECS = ("snappy", "zstd")
REPETITIONS = 3

COLONNES = [
    "order_id",
    "order_ts",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_eur",
    "country",
    "warehouse_id",
    "channel",
    "status",
]


def charger_commandes(spark):
    """Lire les commandes J1 en excluant les lignes corrompues."""

    return (
        spark.read.parquet(SOURCE)
        .filter(F.col("_corrupt_record").isNull())
        .select(*COLONNES)
    )


def empreinte(df):
    """
    Exécuter un vrai traitement Spark sur toutes les colonnes.

    count : nombre de lignes.
    hash_sum : somme des hachages des lignes.

    Le hachage est converti en DECIMAL pour limiter
    les problèmes de débordement lors de la somme.
    """

    hachage = F.xxhash64(
        *[F.col(colonne) for colonne in COLONNES]
    )

    resultat = (
        df.agg(
            F.count("*").alias("nb_lignes"),
            F.sum(
                hachage.cast("decimal(38,0)")
            ).alias("somme_hash")
        )
        .first()
    )

    return (
        resultat["nb_lignes"],
        str(resultat["somme_hash"]),
    )


def mesurer(action):
    """Retourner le résultat de l'action et sa durée."""

    debut = time.perf_counter()
    resultat = action()
    duree = time.perf_counter() - debut

    return resultat, duree


def taille_hdfs(spark, chemin):
    """Taille totale des fichiers du dossier HDFS en octets."""

    jvm = spark._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()

    path = jvm.org.apache.hadoop.fs.Path(chemin)
    fs = path.getFileSystem(conf)

    return int(fs.getContentSummary(path).getLength())


def benchmark_cache(commandes, reference):

    print("\n===== BG-51 : CACHE VS SANS CACHE =====")

    # 1. Exécutions sans cache.
    temps_sans = []

    for i in range(1, REPETITIONS + 1):
        resultat, duree = mesurer(
            lambda: empreinte(commandes)
        )

        assert resultat == reference

        temps_sans.append(duree)

        print(
            f"SANS_CACHE essai={i} temps={duree:.3f}s",
            flush=True
        )

    # 2. Activation du cache.
    commandes.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        # Premier chargement, à ne pas confondre
        # avec les lectures suivantes du cache.
        _, cout_cache = mesurer(
            lambda: commandes.count()
        )

        print(
            f"MATERIALISATION_CACHE={cout_cache:.3f}s",
            flush=True
        )

        # 3. Réutilisations du DataFrame en cache.
        temps_avec = []

        for i in range(1, REPETITIONS + 1):
            resultat, duree = mesurer(
                lambda: empreinte(commandes)
            )

            assert resultat == reference

            temps_avec.append(duree)

            print(
                f"AVEC_CACHE essai={i} temps={duree:.3f}s",
                flush=True
            )

    finally:
        commandes.unpersist(blocking=True)

    mediane_sans = statistics.median(temps_sans)
    mediane_avec = statistics.median(temps_avec)

    total_sans = sum(temps_sans)
    total_avec = cout_cache + sum(temps_avec)

    print("\n===== RESULTATS CACHE =====")

    print(f"MEDIANE_SANS_CACHE={mediane_sans:.3f}s")
    print(f"MEDIANE_AVEC_CACHE={mediane_avec:.3f}s")

    print(f"COUT_MATERIALISATION={cout_cache:.3f}s")
    print(f"TOTAL_3_SANS_CACHE={total_sans:.3f}s")
    print(f"TOTAL_3_AVEC_CACHE={total_avec:.3f}s")

    if mediane_avec < mediane_sans:
        gain = (
            (mediane_sans - mediane_avec)
            / mediane_sans * 100
        )

        print(f"GAIN_MEDIAN_CACHE={gain:.2f}%")
    else:
        print("CACHE_PAS_PLUS_RAPIDE_EN_MEDIANE")

    if total_avec < total_sans:
        print("CACHE_RENTABLE_SUR_3_REUTILISATIONS=OUI")
    else:
        print("CACHE_RENTABLE_SUR_3_REUTILISATIONS=NON")


def benchmark_compression(spark, commandes, reference):

    print("\n===== BG-51 : SNAPPY VS ZSTD =====")

    resultats = {}

    # 1. Écriture de chaque codec.
    for codec in CODECS:

        chemin = f"{SORTIE}/{codec}"

        _, temps_ecriture = mesurer(
            lambda: (
                commandes.write
                .mode("overwrite")
                .option("compression", codec)
                .parquet(chemin)
            )
        )

        taille = taille_hdfs(spark, chemin)

        resultats[codec] = {
            "chemin": chemin,
            "ecriture": temps_ecriture,
            "octets": taille,
            "lectures": [],
        }

        print(
            f"CODEC={codec} "
            f"ECRITURE={temps_ecriture:.3f}s "
            f"TAILLE_MIO={taille / 1048576:.3f}",
            flush=True
        )

    # 2. Vérifier les données des deux fichiers.
    for codec in CODECS:
        df = spark.read.parquet(
            resultats[codec]["chemin"]
        )

        assert df.columns == COLONNES
        assert empreinte(df) == reference, (
            f"Données différentes après écriture {codec}"
        )

        print(f"CONTROLE_{codec.upper()}=OK")

    # 3. Trois lectures par codec.
    # Alterner l'ordre pour limiter le biais.
    for i in range(1, REPETITIONS + 1):

        ordre = (
            CODECS if i % 2 else tuple(reversed(CODECS))
        )

        for codec in ordre:

            chemin = resultats[codec]["chemin"]

            def lecture():
                df = spark.read.parquet(chemin)
                return empreinte(df)

            resultat, duree = mesurer(lecture)

            assert resultat == reference

            resultats[codec]["lectures"].append(duree)

            print(
                f"LECTURE codec={codec} "
                f"essai={i} temps={duree:.3f}s",
                flush=True
            )

    # 4. Synthèse.
    print("\n===== RESULTATS COMPRESSION =====")

    for codec in CODECS:

        mesure = resultats[codec]

        mediane = statistics.median(
            mesure["lectures"]
        )

        print(
            f"CODEC={codec.upper()} "
            f"TAILLE_MIO={mesure['octets'] / 1048576:.3f} "
            f"ECRITURE_S={mesure['ecriture']:.3f} "
            f"LECTURE_MEDIANE_S={mediane:.3f}"
        )

    taille_snappy = resultats["snappy"]["octets"]
    taille_zstd = resultats["zstd"]["octets"]

    economie = (
        (taille_snappy - taille_zstd)
        / taille_snappy * 100
    )

    print(f"ECONOMIE_ESPACE_ZSTD={economie:.2f}%")
    print("RESULTATS_IDENTIQUES=OK")


def main():

    spark = (
        SparkSession.builder
        .appName("BG-51-Cache-Compression")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    spark.conf.set(
        "spark.sql.shuffle.partitions", "8"
    )

    try:
        commandes = charger_commandes(spark)

        # Référence unique pour contrôler toutes les expériences.
        reference = empreinte(commandes)

        print("===== DONNEES BG-51 =====")
        print(f"COMMANDES={reference[0]}")
        print(f"COLONNES={len(COLONNES)}")

        benchmark_cache(commandes, reference)

        benchmark_compression(
            spark,
            commandes,
            reference
        )

        print("\nBG-51 BENCHMARK TERMINE AVEC SUCCES")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
