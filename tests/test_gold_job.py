"""Test de bout en bout du job gold sur de petites tables silver écrites dans un dossier temporaire."""
from decimal import Decimal

import pytest

from src.config import charger_config
from src.gold.job import construire_gold
from tests.gold_donnees import FIN, clients, commandes, produits
from tests.test_gold_kpi import LIGNES, VERSIONS, logs_du_7_janvier


def ecrire_silver(spark, dossier, versions=VERSIONS):
    """Écrit une mini silver (mêmes colonnes que les jobs de Suzanne) et renvoie son chemin."""
    silver = str(dossier / "silver")
    commandes(spark, LIGNES).write.parquet(f"{silver}/commandes")
    produits(spark, versions).write.parquet(f"{silver}/produits")
    clients(spark, [("C1", "FR", None)]).write.parquet(f"{silver}/clients")
    logs_du_7_janvier(spark).write.parquet(f"{silver}/logs_web")
    return silver


def test_le_job_gold_construit_toute_la_gold_et_les_controles_passent(spark, tmp_path):
    silver = ecrire_silver(spark, tmp_path)
    gold = str(tmp_path / "gold")
    conf = charger_config(env={"APP_CONF": "/introuvable"})

    bilan = construire_gold(spark, silver, gold, conf, "test")

    assert bilan["commandes"] == bilan["fait_ventes"] == bilan["ecrites"] == 7
    assert Decimal(bilan["ca_eur"]) == Decimal(bilan["ca_controle_eur"]) == Decimal("137.00")
    assert bilan["sans_prix_catalogue"] == 0
    assert bilan["dim_date"] == 4 and bilan["dim_produit"] == 3 and bilan["dim_client"] == 1
    assert bilan["incidents_web"] == 1                       # le pic de 14 h
    assert set(bilan["kpi"]) == {"ca_pays_mois", "top_produits_par_pays", "moyenne_mobile_ca",
                                 "remise_par_famille", "annulation_retour_par_canal", "panier_moyen",
                                 "erreurs_web_jour", "incidents_web_heure"}
    # ce que le job annonce est bien ce qui est écrit
    assert spark.read.parquet(f"{gold}/fait_ventes").count() == 7


def test_le_job_gold_se_rejoue_sans_doublon(spark, tmp_path):
    silver = ecrire_silver(spark, tmp_path)
    gold = str(tmp_path / "gold")
    conf = charger_config(env={"APP_CONF": "/introuvable"})
    construire_gold(spark, silver, gold, conf, "run-1")
    construire_gold(spark, silver, gold, conf, "run-2")
    assert spark.read.parquet(f"{gold}/fait_ventes").count() == 7
    assert spark.read.parquet(f"{gold}/kpi/ca_pays_mois").count() == 2


def test_des_versions_de_produit_qui_se_chevauchent_arretent_le_job(spark, tmp_path):
    # P1 a deux versions valides en même temps : la jointure dupliquerait des commandes
    chevauchement = VERSIONS + [("P1", "2026-01-01", FIN, "11.00", "Famille A", False)]
    silver = ecrire_silver(spark, tmp_path, versions=chevauchement)
    conf = charger_config(env={"APP_CONF": "/introuvable"})
    with pytest.raises(RuntimeError, match="se chevauchent"):
        construire_gold(spark, silver, str(tmp_path / "gold"), conf, "test")


def test_une_silver_vide_donne_une_erreur_claire(spark, tmp_path):
    silver = ecrire_silver(spark, tmp_path)
    vide = str(tmp_path / "silver_vide")
    # un DataFrame vide mais typé : Spark écrit alors un fichier Parquet sans ligne, relisible avec son schéma
    commandes(spark, LIGNES).where("1 = 0").write.parquet(f"{vide}/commandes")
    for nom in ("produits", "clients", "logs_web"):
        spark.read.parquet(f"{silver}/{nom}").write.parquet(f"{vide}/{nom}")
    conf = charger_config(env={"APP_CONF": "/introuvable"})
    with pytest.raises(RuntimeError, match="lancer d'abord les jobs silver"):
        construire_gold(spark, vide, str(tmp_path / "gold"), conf, "test")
