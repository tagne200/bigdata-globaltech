
"""
BG-49 : Benchmark Spark naïf vs optimisé.

Objectif :
Comparer les performances du calcul du chiffre d'affaires
par pays sur les mêmes commandes J1.

Configurations :
- CSV avec inferSchema (2 lectures : inférence puis lecture des données).
- CSV avec schéma explicite (sans inférence).
- Parquet Bronze avec schéma explicite.
- Partitionnement : 1, 2 et 4 partitions.
- Une exécution d'échauffement suivie de trois répétitions mesurées
  par configuration : 9 échauffements et 27 mesures.

Référence métier : BG-47.
"""

import csv
import statistics
import time
from decimal import Decimal
from pathlib import Path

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


# Colonnes du CSV source : les 10 champs métier sous forme de chaînes.
# Important : ajouter _corrupt_record permet de ne pas compter les
# 56 lignes mal formées comme commandes valides.
CSV_SCHEMA_EXPLICITE = StructType([
    StructField(champ.name, StringType(), True)
    for champ in BRONZE_SCHEMA.fields[:10]
] + [StructField("_corrupt_record", StringType(), True)])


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


def lire_commandes_csv_schema(spark):
    """Lecture CSV avec schéma explicite, sans l'étape inferSchema.

    La lecture PERMISSIVE et la colonne _corrupt_record utilisent la
    même logique d'exclusion des lignes mal formées que le CSV naïf.
    """
    return (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(CSV_SCHEMA_EXPLICITE)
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
    if mode == "csv_infer":
        df = lire_commandes_naif(spark)

    elif mode == "csv_schema":
        df = lire_commandes_csv_schema(spark)

    elif mode == "parquet":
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
# 8. CONSERVER LES PREUVES DES 27 MESURES
# ============================================================

MODES = ("csv_infer", "csv_schema", "parquet")
PARTITIONS = (1, 2, 4)
REPETITIONS = 3


def verifier_configuration(valeurs, reference, mode, partitions, type_run, essai):
    """BG-47 et égalité exacte des agrégats par pays, même à l'échauffement."""
    if reference is None:
        verifier_reference_bg47(valeurs)
        return valeurs
    if valeurs != reference:
        raise AssertionError(
            f"Résultats métier différents : mode={mode}, partitions={partitions}, "
            f"type={type_run}, essai={essai}"
        )
    return reference


def ecrire_preuves(mesures, medians):
    """Sauver localement les mesures dans le dossier docs du dépôt partagé.

    Le script est exécuté depuis /opt/project/src/spark sur spark-client.
    Cette écriture n'utilise pas HDFS et ne modifie pas les données source.
    """
    dossier = Path(__file__).resolve().parents[2] / "docs"
    dossier.mkdir(parents=True, exist_ok=True)
    csv_path = dossier / "BG-49-mesures-v2.csv"
    md_path = dossier / "BG-49-resultats-v2.md"

    # Chaque ligne représente un essai réel : aucune valeur inventée.
    with csv_path.open("w", encoding="utf-8", newline="") as fichier:
        writer = csv.DictWriter(
            fichier,
            fieldnames=("mode", "partitions", "phase", "essai", "duree_s"),
        )
        writer.writeheader()
        for ligne in mesures:
            writer.writerow(ligne)

    by_config = {}
    for row in mesures:
        by_config.setdefault((row["mode"], row["partitions"]), {})[
            (row["phase"], row["essai"])
        ] = float(row["duree_s"])

    lignes = [
        "# BG-49 — Résultats du nouveau benchmark (v2)",
        "",
        "Généré automatiquement à partir des durées observées sur Spark/YARN ; "
        "une chauffe par configuration, puis trois essais retenus.",
        "",
        "## Toutes les mesures (en secondes)",
        "",
        "| Partitions | Lecture | Chauffe (hors médiane) | Essai 1 | Essai 2 | Essai 3 | Médiane |",
        "|---:|---|---:|---:|---:|---:|---:|",
    ]
    noms = {
        "csv_infer": "CSV + inferSchema",
        "csv_schema": "CSV + schéma explicite",
        "parquet": "Parquet + schéma explicite",
    }
    for partitions in PARTITIONS:
        for mode in MODES:
            essais = by_config[(mode, partitions)]
            lignes.append(
                f"| {partitions} | {noms[mode]} | "
                f"{essais[('chauffe', 0)]:.3f} | "
                f"{essais[('mesure', 1)]:.3f} | "
                f"{essais[('mesure', 2)]:.3f} | "
                f"{essais[('mesure', 3)]:.3f} | "
                f"**{medians[(mode, partitions)]:.3f}** |"
            )

    lignes.extend([
        "",
        "## Décomposition des leviers, à 2 partitions",
        "",
        "Les écarts ci-dessous sont descriptifs ; les comparaisons CSV/Parquet "
        "incluent aussi les différences de préparation Bronze et de format.",
        "",
    ])
    deux = 2
    gains = [
        (
            "Suppression de l'inférence CSV",
            medians[("csv_infer", deux)] - medians[("csv_schema", deux)],
        ),
        (
            "CSV explicite vers Parquet explicite (format + pipeline Bronze)",
            medians[("csv_schema", deux)] - medians[("parquet", deux)],
        ),
        (
            "Variation de partitionnement en mode Parquet (écart max-min)",
            max(medians[("parquet", p)] for p in PARTITIONS)
            - min(medians[("parquet", p)] for p in PARTITIONS),
        ),
    ]
    lignes.extend([
        "| Rang par impact absolu | Levier | Écart observé (s) |",
        "|---:|---|---:|",
    ])
    for rang, (nom, ecart) in enumerate(sorted(gains, key=lambda x: abs(x[1]), reverse=True), 1):
        lignes.append(f"| {rang} | {nom} | {ecart:+.3f} |")
    lignes.extend([
        "",
        "Écart positif pour les deux premiers leviers : la deuxième option est "
        "plus rapide ; écart négatif : elle est plus lente. "
        "Pour le partitionnement, l'écart est une amplitude, pas un gain causal.",
        "",
        "## Configuration la plus rapide",
        "",
    ])
    (mode_gagnant, p_gagnant), temps = min(medians.items(), key=lambda x: x[1])
    lignes.append(
        f"**{noms[mode_gagnant]} ; {p_gagnant} partition(s) ; "
        f"médiane {temps:.3f} s** parmi les configurations testées."
    )
    lignes.extend([
        "",
        "## Contrôle métier et limites",
        "",
        "- Les **27 mesures** et les **9 chauffes** ont été comparées à la même référence.",
        "- Référence BG-47 : **10 pays, 95 280 commandes valides, 113 094 928,92 €**.",
        "- Un seul exécuteur avec **un seul cœur** : une augmentation du nombre de "
        "partitions ne donne pas de parallélisme supplémentaire pour les tâches "
        "sur cet exécuteur, elle peut surtout changer les coûts de shuffle et d'ordonnancement.",
        "- La vérification métier est réalisée sur les agrégats par pays ; "
        "elle ne remplace pas le contrôle exhaustif du CSV brut de BG-47.",
        "- Trois essais par configuration restent sensibles à la charge de YARN "
        "et aux effets de cache.",
        "",
        "La médiane historique de **3,79 s** pour Parquet à une partition "
        "n'avait pas deux essais consignés : elle n'est **pas utilisée** dans ces résultats v2.",
        "",
        "Fichier source des observations : `docs/BG-49-mesures-v2.csv`.",
        "",
    ])
    md_path.write_text("\n".join(lignes), encoding="utf-8")
    return csv_path, md_path


# ============================================================
# 9. BENCHMARK COMPLET : 3 MODES × 3 PARTITIONS × 3 ESSAIS
# ============================================================

def main():
    spark = (
        SparkSession.builder
        .appName("BG-49-Review-CSV-Inference-Parquet")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Même règle de détection des lignes CSV corrompues dans les deux modes.
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    reference = None
    mesures = []
    medians = {}

    try:
        for partitions in PARTITIONS:
            for mode in MODES:
                print(f"\n===== CONFIGURATION mode={mode} partitions={partitions} =====", flush=True)

                # Exécution à blanc : déclenche l'inférence/lecture/shuffle et
                # le calcul métier. Durée conservée, mais pas dans la médiane.
                chauffe, valeurs = mesurer_execution(spark, mode, partitions)
                reference = verifier_configuration(
                    valeurs, reference, mode, partitions, "chauffe", 0
                )
                mesures.append(dict(
                    mode=mode, partitions=partitions, phase="chauffe",
                    essai=0, duree_s=f"{chauffe:.3f}",
                ))
                print(
                    f"CHAUFFE mode={mode} partitions={partitions} "
                    f"duree={chauffe:.3f}s (hors médiane)", flush=True
                )

                durees = []
                for repetition in range(1, REPETITIONS + 1):
                    duree, valeurs = mesurer_execution(spark, mode, partitions)
                    reference = verifier_configuration(
                        valeurs, reference, mode, partitions, "mesure", repetition
                    )
                    durees.append(duree)
                    mesures.append(dict(
                        mode=mode, partitions=partitions, phase="mesure",
                        essai=repetition, duree_s=f"{duree:.3f}",
                    ))
                    print(
                        f"MESURE mode={mode} partitions={partitions} "
                        f"essai={repetition} duree={duree:.3f}s", flush=True
                    )

                med = statistics.median(durees)
                medians[(mode, partitions)] = med
                print(
                    f"MEDIANE mode={mode} partitions={partitions} "
                    f"duree={med:.3f}s", flush=True
                )

        assert len(mesures) == 36
        assert len(medians) == 9
        print("\nRESULTATS_METIER_IDENTIQUES=OK", flush=True)
        print("MESURES=27 CHAUFFES=9", flush=True)

        # Deux fichiers traçables, générés directement depuis les mesures.
        try:
            csv_path, md_path = ecrire_preuves(mesures, medians)
            print(f"PREUVES_CSV={csv_path}", flush=True)
            print(f"PREUVES_RAPPORT={md_path}", flush=True)
        except OSError as exc:
            print(f"ATTENTION : sauvegarde locale des résultats impossible : {exc}", flush=True)
            print("Les 27 mesures figurent néanmoins dans cette sortie console.", flush=True)

        print("BENCHMARK BG-49 V2 TERMINÉ", flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
