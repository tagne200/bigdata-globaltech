
"""Tests automatisés BG-50 : jointures et correction du skew."""

from collections import Counter

import pytest

from src.spark.benchmark_bg50 import (
    jointure_classique,
    jointure_salting,
    jointure_broadcast,
)


REGLAGES_MODULE = {
    "spark.sql.shuffle.partitions": "4",
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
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
