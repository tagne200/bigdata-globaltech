
"""Tests automatisés BG-50 : jointures et correction du skew."""

from collections import Counter

import pytest
from pyspark.sql import SparkSession

from src.spark.benchmark_bg50 import (
    jointure_classique,
    jointure_salting,
    jointure_broadcast,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("Tests-BG-50")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def donnees(spark):
    # 40 commandes concernent le produit fortement déséquilibré.
    lignes = [
        (f"CMD-{i}", "P00042")
        for i in range(40)
    ]

    # Deux commandes normales.
    lignes += [
        ("CMD-40", "P00007"),
        ("CMD-41", "P00007"),
    ]

    # Produit absent du référentiel.
    lignes.append(("CMD-42", "P99999"))

    # Produit manquant.
    lignes.append(("CMD-43", None))

    # Commande dont l'identifiant est nul.
    lignes.append((None, "P00042"))

    commandes = spark.createDataFrame(
        lignes, ["order_id", "product_id"]
    )

    produits = spark.createDataFrame(
        [
            ("P00042", "Famille A"),
            ("P00007", "Famille B"),
        ],
        ["product_id", "family"],
    )

    return commandes, produits


def contenu(df):
    """Compare les lignes, y compris leurs éventuels doublons."""
    return Counter(
        (r["order_id"], r["product_id"], r["family"])
        for r in df.select(
            "order_id", "product_id", "family"
        ).collect()
    )


def test_trois_jointures_identiques(donnees):
    commandes, produits = donnees

    classique = contenu(
        jointure_classique(commandes, produits)
    )
    salting = contenu(
        jointure_salting(commandes, produits)
    )
    broadcast = contenu(
        jointure_broadcast(commandes, produits)
    )

    assert salting == classique
    assert broadcast == classique


def test_aucune_perte_ou_duplication(donnees):
    commandes, produits = donnees

    resultat = contenu(
        jointure_salting(commandes, produits)
    )

    # 41 commandes P00042 + 2 commandes P00007.
    # Les 2 commandes sans produit reconnu sont exclues.
    assert sum(resultat.values()) == 43

    assert sum(
        nombre
        for (_, produit, _), nombre in resultat.items()
        if produit == "P00042"
    ) == 41

    # L'identifiant de commande nul doit être préservé.
    assert resultat[(None, "P00042", "Famille A")] == 1


def test_broadcast_physiquement_utilise(donnees):
    commandes, produits = donnees

    df = jointure_broadcast(commandes, produits)

    plan = df._jdf.queryExecution().executedPlan().toString()

    assert "BroadcastHashJoin" in plan


def test_jointure_classique_sans_broadcast(donnees):
    commandes, produits = donnees

    df = jointure_classique(commandes, produits)

    plan = df._jdf.queryExecution().executedPlan().toString()

    assert "BroadcastHashJoin" not in plan
