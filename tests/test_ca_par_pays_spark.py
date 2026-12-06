
"""Tests BG-47 : comparaison Spark / MapReduce BG-46."""

from collections import Counter

import pytest
from pyspark.sql import functions as F

from src.mapreduce.mapper_ca import traiter_ligne
from src.spark.ca_par_pays import analyser_commandes


REGLAGES_MODULE = {
    "spark.sql.shuffle.partitions": "2",
}


@pytest.fixture(scope="module")
def spark(spark):
    """Réutilise la session commune de conftest.py, avec les réglages de ce module.

    Ne jamais appeler stop() ici : la session est partagée par tous les modules de tests.
    Les réglages d'origine sont restaurés à la fin du module.
    """
    avant = {cle: spark.conf.get(cle, None) for cle in REGLAGES_MODULE}
    for cle, valeur in REGLAGES_MODULE.items():
        spark.conf.set(cle, valeur)
    yield spark
    for cle, valeur in avant.items():
        if valeur is None:
            spark.conf.unset(cle)
        else:
            spark.conf.set(cle, valeur)


# Meme format CSV que dans BG-46.
ENTETE = (
    "order_id,order_ts,customer_id,product_id,quantity,"
    "unit_price_eur,country,warehouse_id,channel,status"
)


def commande(identifiant, quantite, prix, pays, statut):
    """Construit une ligne CSV de test."""
    return (
        f"{identifiant},2026-01-01,C001,P001,{quantite},"
        f"{prix},{pays},W01,WEB,{statut}"
    )


CAS_TEST = [
    ENTETE,

    # Commandes valides : montants et normalisation des pays.
    commande("C01", "3", "0.125", "FR", "SHIPPED"),
    commande("C02", "2", '"10,50"', "FRA", "COMPLETED"),
    commande("C03", "1", "5.00", "DEUTSCHLAND", "RETURNED"),
    commande("C04", "1", "12.00", "ESPAÑA", "SHIPPED"),
    commande("C05", "2", "7.10", "GBR", "SHIPPED"),

    # Quantites invalides.
    commande("C06", "0", "10.00", "FR", "SHIPPED"),
    commande("C07", "abc", "10.00", "FR", "SHIPPED"),

    # Prix invalides.
    commande("C08", "2", "0", "FR", "SHIPPED"),
    commande("C09", "2", "-5", "FR", "SHIPPED"),
    commande("C10", "2", "abc", "FR", "SHIPPED"),

    # Pays et statuts invalides.
    commande("C11", "2", "10.00", "ZZ", "SHIPPED"),
    commande("C12", "2", "10.00", "FR", "UNKNOWN"),

    # Commandes annulees.
    commande("C13", "2", "10.00", "FR", "CANCELLED"),

    # Priorite des rejets : quantite avant prix, pays et statut.
    commande("C14", "0", "abc", "ZZ", "UNKNOWN"),

    # Lignes de mauvais format.
    "ligne,incomplete",
    commande("C15", "1", "5.00", "FR", "SHIPPED") + ",EXTRA",
]


def attendu_mapreduce(lignes):
    """Execute le vrai Mapper de BG-46 sur chaque ligne."""
    sorties = []

    for ligne in lignes:
        resultat, pays, centimes = traiter_ligne(ligne)

        if resultat == "ok":
            sorties.append(("lignes_valides", pays, centimes))
        else:
            sorties.append((resultat, None, None))

    return Counter(sorties)


def obtenu_spark(spark, lignes):
    """Execute Spark et recueille les resultats comparables."""
    df = spark.createDataFrame(
        [(ligne,) for ligne in lignes],
        ["ligne"]
    )

    resultat = analyser_commandes(df).collect()
    sorties = []

    for ligne in resultat:
        compteur = ligne["compteur"]

        if compteur == "lignes_valides":
            sorties.append((
                compteur,
                ligne["pays"],
                ligne["montant_centimes"]
            ))
        else:
            sorties.append((compteur, None, None))

    return Counter(sorties)


def test_spark_et_mapreduce_appliquent_les_memes_regles(spark):
    """Toutes les decisions et tous les montants doivent coincider."""
    attendu = attendu_mapreduce(CAS_TEST)
    obtenu = obtenu_spark(spark, CAS_TEST)

    assert obtenu == attendu


def test_arrondi_du_prix_unitaire_avant_multiplication(spark):
    """3 articles a 0,125 EUR doivent donner 39 centimes."""
    ligne = commande("TEST", "3", "0.125", "FR", "SHIPPED")
    resultat = obtenu_spark(spark, [ligne])

    assert resultat == Counter({
        ("lignes_valides", "FR", 39): 1
    })


def test_compteurs_et_aggregation_par_pays(spark):
    """La somme des commandes par pays doit egaler les lignes valides."""
    df = spark.createDataFrame(
        [(ligne,) for ligne in CAS_TEST],
        ["ligne"]
    )

    analyse = analyser_commandes(df).cache()

    try:
        compteurs = {
            ligne["compteur"]: ligne["count"]
            for ligne in analyse.groupBy("compteur").count().collect()
        }

        # Chaque ligne doit appartenir a une categorie unique.
        assert sum(compteurs.values()) == len(CAS_TEST)

        valides = analyse.filter(
            F.col("compteur") == "lignes_valides"
        )

        ca_par_pays = (
            valides.groupBy("pays")
            .agg(
                F.sum("montant_centimes").alias("ca"),
                F.count("*").alias("commandes")
            )
        )

        total_commandes = sum(
            ligne["commandes"]
            for ligne in ca_par_pays.collect()
        )

        assert total_commandes == compteurs["lignes_valides"]

    finally:
        analyse.unpersist()
