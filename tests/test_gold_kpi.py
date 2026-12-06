"""Tests des 7 indicateurs gold sur un jeu de données dont les résultats se calculent à la main (BG-38 à BG-40)."""
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from src.gold.dimensions import construire_dim_client, construire_dim_date, construire_dim_produit
from src.gold.fait_ventes import construire_fait_ventes
from src.gold.kpi import (kpi_annulation_retour_par_canal, kpi_ca_pays_mois, kpi_erreurs_web_jour,
                          kpi_incidents_web_heure, kpi_moyenne_mobile_ca, kpi_panier_moyen,
                          kpi_remise_par_famille, kpi_top_produits_par_pays)
from tests.gold_donnees import FIN, clients, commandes, ligne_par_cle, produits

# Catalogue : P1 10 EUR et P3 5 EUR (famille A), P2 20 EUR (famille B), une seule version chacun
VERSIONS = [
    ("P1", "2026-01-01", FIN, "10.00", "Famille A", True),
    ("P2", "2026-01-01", FIN, "20.00", "Famille B", True),
    ("P3", "2026-01-01", FIN, "5.00", "Famille A", True),
]
# (order_id, order_ts, produit, quantité, prix facturé, pays, canal, statut)
LIGNES = [
    ("o1", "2026-01-05 10:00:00", "P1", 2, "10.00", "FR", "web", "COMPLETED"),       # 20,00
    ("o2", "2026-01-05 11:00:00", "P2", 1, "18.00", "FR", "web", "COMPLETED"),       # 18,00 (remise 10 %)
    ("o3", "2026-01-06 09:00:00", "P1", 1, "10.00", "FR", "edi", "CANCELLED"),       # exclue du CA
    ("o4", "2026-01-08 15:00:00", "P3", 4, "5.00", "FR", "edi", "SHIPPED"),          # 20,00
    ("o5", "2026-01-08 16:00:00", "P1", 1, "9.00", "FR", "web", "RETURNED"),         # 9,00 (remise 10 %)
    ("o6", "2026-01-05 12:00:00", "P2", 2, "20.00", "DE", "commercial", "COMPLETED"),  # 40,00
    ("o7", "2026-01-07 13:00:00", "P1", 3, "10.00", "DE", "commercial", "COMPLETED"),  # 30,00
]


@pytest.fixture(scope="module")
def dim_produit(spark):
    return construire_dim_produit(produits(spark, VERSIONS))


@pytest.fixture(scope="module")
def fait(spark, dim_produit):
    return construire_fait_ventes(commandes(spark, LIGNES), dim_produit)


def test_kpi1_ca_par_pays_et_par_mois(fait):
    res = {(r["pays"], r["annee_mois"]): r for r in kpi_ca_pays_mois(fait).collect()}
    assert res[("FR", "2026-01")]["ca_eur"] == Decimal("67.00")     # 20 + 18 + 20 + 9, o3 annulée exclue
    assert res[("FR", "2026-01")]["nb_commandes"] == 4
    assert res[("DE", "2026-01")]["ca_eur"] == Decimal("70.00")
    assert len(res) == 2


def test_kpi2_top_n_par_pays(fait, dim_produit):
    res = kpi_top_produits_par_pays(fait, dim_produit, 2).collect()
    fr = [(r["rang"], r["product_id"], r["ca_eur"], r["quantite"]) for r in res if r["pays"] == "FR"]
    de = [(r["rang"], r["product_id"]) for r in res if r["pays"] == "DE"]
    # FR : P1 = 20 + 9 = 29 (3 pièces), P3 = 20, P2 = 18 -> P2 sort du top 2
    assert fr == [(1, "P1", Decimal("29.00"), 3), (2, "P3", Decimal("20.00"), 4)]
    assert de == [(1, "P2"), (2, "P1")]


def test_kpi2_a_ca_egal_le_plus_petit_product_id_passe_devant(spark, dim_produit):
    egalite = construire_fait_ventes(commandes(spark, [
        ("a", "2026-01-05 10:00:00", "P2", 1, "20.00", "FR", "web", "COMPLETED"),
        ("b", "2026-01-05 10:00:00", "P1", 2, "10.00", "FR", "web", "COMPLETED"),   # 20,00 aussi
    ]), dim_produit)
    res = kpi_top_produits_par_pays(egalite, dim_produit, 1).collect()
    assert [(r["pays"], r["product_id"]) for r in res] == [("FR", "P1")]


def test_kpi2_refuse_un_n_invalide(fait, dim_produit):
    with pytest.raises(ValueError):
        kpi_top_produits_par_pays(fait, dim_produit, 0)


def test_kpi3_moyenne_mobile_avec_jours_sans_vente(spark, fait):
    dim_date = construire_dim_date(spark, date(2026, 1, 5), date(2026, 1, 8))
    res = {(r["pays"], r["date_key"]): r for r in kpi_moyenne_mobile_ca(fait, dim_date, 3).collect()}
    # FR : CA par jour = 38, 0 (o3 annulée), 0 (aucune commande), 29
    assert res[("FR", 20260105)]["moyenne_mobile_eur"] == Decimal("38.00")
    assert res[("FR", 20260105)]["jours_dans_fenetre"] == 1 and res[("FR", 20260105)]["fenetre_complete"] is False
    assert res[("FR", 20260106)]["moyenne_mobile_eur"] == Decimal("19.00")          # (38 + 0) / 2
    assert res[("FR", 20260107)]["moyenne_mobile_eur"] == Decimal("12.67")          # (38 + 0 + 0) / 3
    assert res[("FR", 20260107)]["fenetre_complete"] is True
    assert res[("FR", 20260108)]["moyenne_mobile_eur"] == Decimal("9.67")           # (0 + 0 + 29) / 3
    # DE : CA par jour = 40, 0, 30, 0
    assert res[("DE", 20260107)]["moyenne_mobile_eur"] == Decimal("23.33")          # (40 + 0 + 30) / 3
    assert res[("DE", 20260108)]["moyenne_mobile_eur"] == Decimal("10.00")          # (0 + 30 + 0) / 3
    assert len(res) == 8                                                            # 4 jours x 2 pays, sans trou


def test_kpi4_remise_par_famille(fait, dim_produit):
    res = ligne_par_cle(kpi_remise_par_famille(fait, dim_produit), "family")
    # Famille A (o1, o4, o5, o7) : catalogue 80, remise 1 (o5) ; o3 annulée n'est pas comptée
    assert res["Famille A"]["nb_lignes"] == 4
    assert float(res["Famille A"]["taux_remise_pondere"]) == pytest.approx(0.0125)
    assert float(res["Famille A"]["remise_moyenne_pct"]) == pytest.approx(0.025)
    # Famille B (o2, o6) : catalogue 60, remise 2 (o2)
    assert float(res["Famille B"]["taux_remise_pondere"]) == pytest.approx(0.0333, abs=1e-4)
    assert float(res["Famille B"]["remise_moyenne_pct"]) == pytest.approx(0.05)


def test_kpi5_taux_d_annulation_et_de_retour_par_canal(fait):
    res = ligne_par_cle(kpi_annulation_retour_par_canal(fait), "canal")
    assert (res["web"]["nb_commandes"], res["web"]["nb_retournees"]) == (3, 1)
    assert float(res["web"]["taux_retour"]) == pytest.approx(0.3333, abs=1e-4)
    assert (res["edi"]["nb_commandes"], res["edi"]["nb_annulees"]) == (2, 1)
    assert float(res["edi"]["taux_annulation"]) == pytest.approx(0.5)
    assert float(res["commercial"]["taux_annulation"]) == 0.0


def _faits_avec_trois_clients(fait):
    """o6 et o7 passent au client C2 ; o5 au client C3 (absent de dim_client) ; le reste reste à C1."""
    return fait.withColumn("customer_id", F.when(F.col("order_id").isin("o6", "o7"), "C2")
                           .when(F.col("order_id") == "o5", "C3").otherwise(F.col("customer_id")))


def test_kpi6_panier_moyen_par_segment(spark, fait):
    dim_client = construire_dim_client(clients(spark, [("C1", "FR", "PME"), ("C2", "DE", "Grand compte")]))
    res = ligne_par_cle(kpi_panier_moyen(_faits_avec_trois_clients(fait), dim_client), "segment")
    # PME (C1) : o1 20 + o2 18 + o4 20 = 58 sur 3 commandes (o3 annulée exclue)
    assert res["PME"]["ca_eur"] == Decimal("58.00") and res["PME"]["nb_commandes"] == 3
    assert res["PME"]["panier_moyen_eur"] == Decimal("19.33")                       # 58 / 3
    # Grand compte (C2) : o6 40 + o7 30 = 70 sur 2 commandes
    assert res["Grand compte"]["ca_eur"] == Decimal("70.00") and res["Grand compte"]["nb_commandes"] == 2
    assert res["Grand compte"]["panier_moyen_eur"] == Decimal("35.00")
    # o5 (9,00, retournée donc comptée) : client C3 absent de dim_client -> 'Inconnu'
    assert res["Inconnu"]["ca_eur"] == Decimal("9.00") and res["Inconnu"]["nb_commandes"] == 1
    assert len(res) == 3
    # le CA total par segment retombe sur le CA total des faits (137 EUR) : aucune commande perdue
    assert sum(r["ca_eur"] for r in res.values()) == Decimal("137.00")


def test_kpi6_un_client_au_segment_inconnu_est_compte_dans_inconnu(spark, fait):
    # segment vide en silver -> 'Inconnu' dans dim_client ; les 6 commandes comptées de C1 y vont toutes
    dim_client = construire_dim_client(clients(spark, [("C1", "FR", None)]))
    res = kpi_panier_moyen(fait, dim_client).collect()
    assert len(res) == 1 and res[0]["segment"] == "Inconnu"
    assert res[0]["ca_eur"] == Decimal("137.00") and res[0]["nb_commandes"] == 6
    assert res[0]["panier_moyen_eur"] == Decimal("22.83")                           # 137 / 6


def test_kpi_sur_une_table_de_faits_vide(spark, dim_produit):
    vide = construire_fait_ventes(commandes(spark, []), dim_produit)
    assert kpi_ca_pays_mois(vide).count() == 0
    assert kpi_annulation_retour_par_canal(vide).count() == 0
    assert kpi_panier_moyen(vide, construire_dim_client(clients(spark, [("C1", "FR", "PME")]))).count() == 0
    assert kpi_top_produits_par_pays(vide, dim_produit, 3).count() == 0


# ---------------------------------------------------------------- logs web (KPI 7)

def logs_du_7_janvier(spark):
    """Journée du 7 janvier (149 requêtes) :
    - 10 h : 100 requêtes, dont 5 x 404 et 1 x 503
    - 11 h : 3 requêtes, toutes en 500 (trop peu pour conclure)
    - 14 h : 46 requêtes, dont 10 x 500 (le pic du profilage de J1 : 22 %)
    """
    lignes = []
    lignes += [(f"2026-01-07 10:{i % 60:02d}:00", 404 if i < 5 else 503 if i == 5 else 200) for i in range(100)]
    lignes += [(f"2026-01-07 11:{i:02d}:00", 500) for i in range(3)]
    lignes += [(f"2026-01-07 14:{i % 60:02d}:00", 500 if i < 10 else 200) for i in range(46)]
    return (spark.createDataFrame(lignes, "horodatage string, statut_http int")
            .withColumn("horodatage", F.col("horodatage").cast("timestamp")))


def test_kpi7_taux_d_erreurs_par_jour(spark):
    res = kpi_erreurs_web_jour(logs_du_7_janvier(spark)).collect()
    assert len(res) == 1
    j = res[0]
    assert (j["nb_requetes"], j["nb_404"], j["nb_500"], j["nb_5xx"]) == (149, 5, 13, 14)
    assert float(j["taux_404"]) == pytest.approx(5 / 149, abs=1e-4)
    # sur la journée, 14 / 149 = 9,4 % : le pic de 14 h est dilué
    assert float(j["taux_5xx"]) == pytest.approx(14 / 149, abs=1e-4)


def test_detection_d_incident_a_l_heure(spark):
    res = kpi_incidents_web_heure(logs_du_7_janvier(spark), 0.10, 20) \
        .select(F.date_format("heure", "HH:mm").alias("h"), "nb_requetes", "nb_5xx", "taux_5xx", "incident").collect()
    par_heure = {r["h"]: r for r in res}
    assert par_heure["14:00"]["incident"] is True and float(par_heure["14:00"]["taux_5xx"]) == pytest.approx(0.2174, abs=1e-4)
    assert par_heure["10:00"]["incident"] is False       # 1 % d'erreurs seulement
    assert par_heure["11:00"]["incident"] is False       # 100 % d'erreurs, mais 3 requêtes : sous le minimum de 20


def test_detection_d_incident_valide_ses_parametres(spark):
    logs = logs_du_7_janvier(spark)
    with pytest.raises(ValueError):
        kpi_incidents_web_heure(logs, 0, 20)
    with pytest.raises(ValueError):
        kpi_incidents_web_heure(logs, 0.1, 0)
