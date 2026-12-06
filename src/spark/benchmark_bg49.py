
"""
BG-49 : Benchmark Spark naïf vs optimisé.

Objectif :
Comparer les performances du calcul du chiffre d'affaires
par pays sur les mêmes commandes J1.

Configurations :
- Version naïve : CSV avec inferSchema.
- Version optimisée : Parquet avec schéma explicite.
- Partitionnement : 1, 2 et 4 partitions.
- Trois répétitions par configuration.

Référence métier : BG-47.
"""

import time
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
)

from src.silver.pays import normaliser_pays


# ============================================================
# 1. CONFIGURATION DES SOURCES HDFS
# ============================================================

CSV_PATH = "/data/landing/batch/J1/commandes/*.csv"

PARQUET_PATH = (
    "/data/bronze/commandes/ingest_date=2026-02-01"
)


# Références métier validées dans BG-47.
CA_ATTENDU = Decimal("113094928.92")
PAYS_ATTENDUS = 10
COMMANDES_VALIDES_ATTENDUES = 95280


# ============================================================
# 2. SCHÉMA EXPLICITE DES COMMANDES BRONZE
# ============================================================

BRONZE_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_ts", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("unit_price_eur", StringType(), True),
    StructField("country", StringType(), True),
    StructField("warehouse_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("status", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
    StructField("_source_file", StringType(), True),
    StructField("_ingest_ts", TimestampType(), True),
    StructField("livraison", StringType(), True),
])


# ============================================================
# 3. VERSION NAÏVE : LECTURE CSV
# ============================================================


def lire_commandes_naif(spark):
    """
    Lecture CSV avec inferSchema et exclusion
    des lignes mal formées.
    """

    # Déduire automatiquement les types CSV.
    schema_csv = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(CSV_PATH)
        .schema
    )

    # Ajouter une colonne pour tracer les erreurs de format.
    schema_csv = schema_csv.add(
        "_corrupt_record", StringType()
    )

    # Relire les données et exclure les lignes corrompues.
    return (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema_csv)
        .csv(CSV_PATH)
        .filter(F.col("_corrupt_record").isNull())
        .drop("_corrupt_record")
    )


# ============================================================
# 4. VERSION OPTIMISÉE : LECTURE PARQUET
# ============================================================


def lire_commandes_optimise(spark):
    """
    Lecture Parquet avec schéma explicite et exclusion
    des lignes signalées comme corrompues en Bronze.
    """

    return (
        spark.read
        .schema(BRONZE_SCHEMA)
        .parquet(PARQUET_PATH)
        .filter(F.col("_corrupt_record").isNull())
        .drop("_corrupt_record")
    )

# ============================================================
# 5. CALCUL COMMUN DU CA PAR PAYS
# ============================================================

def calculer_ca_par_pays(df):
    """
    Applique les principales règles métier de BG-47.

    - Quantités entières strictement positives.
    - Prix strictement positifs.
    - Pays normalisés.
    - Statuts autorisés.
    - Commandes CANCELLED exclues.
    - Prix unitaire arrondi au centime.
    - CA calculé en centimes entiers.
    - Aucune déduplication.
    - Aucun filtre de période.

    Les contrôles du format CSV brut de BG-47
    ne sont pas reproduits par cette lecture structurée.
    """

    # 5.1. Harmoniser les colonnes métier.
    commandes = (
        df.select(
            F.trim(
                F.col("quantity").cast("string")
            ).alias("_q_texte"),

            F.regexp_replace(
                F.trim(
                    F.col("unit_price_eur").cast("string")
                ),
                ",",
                "."
            ).alias("_prix_texte"),

            normaliser_pays(
                F.col("country")
            ).alias("pays"),

            F.upper(
                F.trim(F.col("status"))
            ).alias("_statut"),
        )

        # Conversion sécurisée des quantités.
        .withColumn(
            "_quantite",
            F.expr("try_cast(_q_texte AS BIGINT)")
        )

        # Conversion sécurisée des prix.
        .withColumn(
            "_prix",
            F.expr(
                "try_cast(_prix_texte AS DECIMAL(24,8))"
            )
        )
    )

    # 5.2. Vérifier les quantités.
    quantite_ok = F.coalesce(
        F.col("_q_texte").rlike(r"^[0-9]+$")
        & (F.col("_quantite") > 0),
        F.lit(False)
    )

    # 5.3. Vérifier les prix.
    prix_ok = F.coalesce(
        F.col("_prix_texte").rlike(
            r"^[0-9]+(\.[0-9]+)?$"
        )
        & (F.col("_prix") > 0),
        F.lit(False)
    )

    # 5.4. Autoriser uniquement les statuts exploitables.
    statut_ok = F.coalesce(
        F.col("_statut").isin(
            "SHIPPED",
            "COMPLETED",
            "RETURNED"
        ),
        F.lit(False)
    )

    # 5.5. Garder les commandes valides.
    valides = commandes.filter(
        quantite_ok
        & prix_ok
        & F.col("pays").isNotNull()
        & statut_ok
    )

    # 5.6. Convertir le prix unitaire en centimes.
    valides = valides.withColumn(
        "_prix_centimes",
        F.round(
            F.col("_prix") * F.lit(100),
            0
        ).cast("long")
    )

    # 5.7. Calculer le montant de chaque commande.
    valides = valides.withColumn(
        "_montant_centimes",
        F.col("_prix_centimes")
        * F.col("_quantite")
    )

    # 5.8. Regrouper les ventes par pays.
    ca = (
        valides
        .groupBy("pays")
        .agg(
            F.sum("_montant_centimes")
            .cast("long")
            .alias("_ca_centimes"),

            F.count("*").alias("nb_commandes")
        )
    )

    # 5.9. Convertir le CA en euros.
    return ca.select(
        F.col("pays").alias("country"),

        (
            F.col("_ca_centimes").cast("decimal(20,2)")
            / F.lit(100).cast("decimal(3,0)")
        ).cast("decimal(20,2)").alias("ca_total_eur"),

        F.col("nb_commandes")
    )


# ============================================================
# 6. CHRONOMÉTRER UNE EXÉCUTION
# ============================================================

def mesurer_execution(spark, mode, nb_partitions):
    """
    Mesure :
    lecture + repartitionnement + calcul du CA.

    Retourne :
    - la durée en secondes ;
    - les résultats métier par pays.
    """

    # Démarrer le chronomètre.
    debut = time.perf_counter()

    # Choisir la source.
    if mode == "naif":
        df = lire_commandes_naif(spark)

    elif mode == "optimise":
        df = lire_commandes_optimise(spark)

    else:
        raise ValueError(f"Mode inconnu : {mode}")

    # Redistribuer les commandes.
    df = df.repartition(nb_partitions)

    # Calculer le chiffre d'affaires.
    resultat = calculer_ca_par_pays(df)

    # Déclencher réellement l'exécution Spark.
    lignes = resultat.collect()

    # Arrêter le chronomètre.
    duree = time.perf_counter() - debut

    # Préparer les résultats pour comparaison.
    valeurs = tuple(sorted(
        (
            ligne["country"],
            str(ligne["ca_total_eur"]),
            int(ligne["nb_commandes"])
        )
        for ligne in lignes
    ))

    return duree, valeurs


# ============================================================
# 7. VÉRIFIER LES RÉSULTATS MÉTIER
# ============================================================

def verifier_reference_bg47(valeurs):
    """
    Compare les résultats agrégés aux références BG-47.
    """

    nb_pays = len(valeurs)

    total_ca = sum(
        (
            Decimal(montant)
            for _, montant, _ in valeurs
        ),
        Decimal("0")
    )

    total_commandes = sum(
        nombre
        for _, _, nombre in valeurs
    )

    print(
        "\n===== CONTRÔLE MÉTIER BG-47 =====",
        flush=True
    )

    print(
        f"PAYS_EN_SORTIE={nb_pays}",
        flush=True
    )

    print(
        f"COMMANDES_VALIDES={total_commandes}",
        flush=True
    )

    print(
        f"CA_TOTAL_EUR={total_ca:.2f}",
        flush=True
    )

    # Contrôler le nombre de pays.
    if nb_pays != PAYS_ATTENDUS:
        raise AssertionError(
            f"Nombre de pays incorrect : "
            f"{nb_pays} au lieu de {PAYS_ATTENDUS}"
        )

    # Contrôler le nombre de commandes valides.
    if total_commandes != COMMANDES_VALIDES_ATTENDUES:
        raise AssertionError(
            f"Nombre de commandes incorrect : "
            f"{total_commandes} au lieu de "
            f"{COMMANDES_VALIDES_ATTENDUES}"
        )

    # Contrôler le chiffre d'affaires.
    if total_ca != CA_ATTENDU:
        raise AssertionError(
            f"CA incorrect : {total_ca:.2f} EUR "
            f"au lieu de {CA_ATTENDU:.2f} EUR"
        )

    print(
        "CONTROLE_BG47=OK\n",
        flush=True
    )


# ============================================================
# 8. BENCHMARK COMPLET
# ============================================================

def main():

    # 8.1. Démarrer Spark.
    spark = (
        SparkSession.builder
        .appName("BG-49-Benchmark-Naif-Optimise")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    # Vérifier toutes les colonnes pour détecter les lignes mal formées.
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")

    # Paramètres fixes pour les essais.
    spark.conf.set(
        "spark.sql.shuffle.partitions",
        "2"
    )

    spark.conf.set(
        "spark.sql.adaptive.enabled",
        "false"
    )

    # 8.2. Configurations.
    modes = ["naif", "optimise"]

    partitions_a_tester = [1, 2, 4]

    repetitions = 3

    # Référence commune entre les configurations.
    reference = None

    try:

        # 8.3. Tester chaque nombre de partitions.
        for nb_partitions in partitions_a_tester:

            # Tester chaque format de lecture.
            for mode in modes:

                durees = []

                # 8.4. Répéter trois fois.
                for repetition in range(
                    1,
                    repetitions + 1
                ):

                    duree, valeurs = mesurer_execution(
                        spark,
                        mode,
                        nb_partitions
                    )

                    # Première exécution :
                    # vérifier le résultat de référence.
                    if reference is None:

                        verifier_reference_bg47(valeurs)

                        reference = valeurs

                    # Exécutions suivantes :
                    # vérifier les résultats par pays.
                    elif valeurs != reference:

                        raise AssertionError(
                            "Résultats métier différents ! "
                            f"Mode={mode}, "
                            f"Partitions={nb_partitions}, "
                            f"Répétition={repetition}"
                        )

                    # Enregistrer la durée.
                    durees.append(duree)

                    # Afficher chaque mesure.
                    print(
                        f"Mode={mode} | "
                        f"Partitions={nb_partitions} | "
                        f"Répétition={repetition} | "
                        f"Durée={duree:.2f} s",
                        flush=True
                    )

                # 8.5. Calculer la médiane.
                mediane = sorted(durees)[1]

                print(
                    f">>> MÉDIANE : {mode} | "
                    f"{nb_partitions} partitions | "
                    f"{mediane:.2f} s\n",
                    flush=True
                )

        # 8.6. Fin du benchmark.
        print(
            "BENCHMARK TERMINÉ : "
            "résultats métier identiques.",
            flush=True
        )

    finally:

        # Fermer Spark proprement.
        spark.stop()


# ============================================================
# 9. POINT D'ENTRÉE DU PROGRAMME
# ============================================================

if __name__ == "__main__":
    main()
