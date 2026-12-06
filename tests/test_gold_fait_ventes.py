"""Tests de la couche gold : dimensions, prix applicable et table de faits (tickets BG-36 et BG-37)."""
from datetime import date
from decimal import Decimal

import pytest

from src.gold.dimensions import construire_dim_client, construire_dim_date, construire_dim_produit
from src.gold.fait_ventes import construire_fait_ventes
from tests.gold_donnees import FIN, clients, commandes, ligne_par_cle, produits

# Produit P1 : 10,00 EUR jusqu'au 14/01 inclus, 12,00 EUR à partir du 15/01 (version courante)
VERSIONS_P1 = [
    ("P1", "2026-01-01", "2026-01-15", "10.00", "Famille A", False),
    ("P1", "2026-01-15", FIN, "12.00", "Famille A", True),
]


def fait(spark, lignes, versions=VERSIONS_P1):
    dim = construire_dim_produit(produits(spark, versions))
    return construire_fait_ventes(commandes(spark, lignes), dim)


def test_le_prix_applicable_est_celui_de_la_version_en_vigueur_a_la_commande(spark):
    res = ligne_par_cle(fait(spark, [
        ("A", "2026-01-10 10:00:00", "P1", 1, "10.00", "FR", "web", "COMPLETED"),   # ancienne version
        ("B", "2026-01-20 10:00:00", "P1", 1, "12.00", "FR", "web", "COMPLETED"),   # version courante
    ]), "order_id")
    assert res["A"]["prix_catalogue_eur"] == Decimal("10.00")
    assert res["B"]["prix_catalogue_eur"] == Decimal("12.00")


def test_bornes_de_version_debut_inclus_fin_exclue(spark):
    res = ligne_par_cle(fait(spark, [
        ("A", "2026-01-14 23:59:59", "P1", 1, "10.00", "FR", "web", "COMPLETED"),   # une seconde avant
        ("B", "2026-01-15 00:00:00", "P1", 1, "12.00", "FR", "web", "COMPLETED"),   # pile à valid_from
    ]), "order_id")
    assert res["A"]["prix_catalogue_eur"] == Decimal("10.00")
    assert res["B"]["prix_catalogue_eur"] == Decimal("12.00")


def test_commande_sans_version_connue_est_gardee_avec_prix_nul(spark):
    resultat = fait(spark, [
        ("A", "2025-12-31 12:00:00", "P1", 1, "9.00", "FR", "web", "COMPLETED"),    # avant la 1re version
        ("B", "2026-01-20 10:00:00", "P9", 1, "9.00", "FR", "web", "COMPLETED"),    # produit sans version
    ])
    res = ligne_par_cle(resultat, "order_id")
    assert resultat.count() == 2                       # aucune commande perdue par la jointure
    for cle in ("A", "B"):
        assert res[cle]["prix_catalogue_eur"] is None
        assert res[cle]["product_sk"] is None
        assert res[cle]["remise_eur"] is None and res[cle]["remise_pct"] is None
        assert res[cle]["montant_facture_eur"] == Decimal("9.00")   # le CA, lui, reste calculable


def test_le_ca_exclut_les_annulees_mais_garde_les_retournees(spark):
    res = ligne_par_cle(fait(spark, [
        ("A", "2026-01-20 10:00:00", "P1", 3, "12.50", "FR", "web", "COMPLETED"),
        ("B", "2026-01-20 10:00:00", "P1", 1, "12.00", "FR", "web", "CANCELLED"),
        ("C", "2026-01-20 10:00:00", "P1", 1, "12.00", "FR", "web", "RETURNED"),
    ]), "order_id")
    assert res["A"]["montant_facture_eur"] == Decimal("37.50")   # 3 x 12,50
    assert res["A"]["ca_compte"] is True
    assert res["B"]["ca_compte"] is False and res["B"]["est_annulee"] is True
    assert res["C"]["ca_compte"] is True and res["C"]["est_retournee"] is True


def test_remise_positive_nulle_et_negative(spark):
    res = ligne_par_cle(fait(spark, [
        ("A", "2026-01-20 10:00:00", "P1", 2, "9.00", "FR", "web", "COMPLETED"),    # facturé 18 pour 24 au catalogue
        ("B", "2026-01-20 10:00:00", "P1", 1, "12.00", "FR", "web", "COMPLETED"),   # au prix catalogue
        ("C", "2026-01-20 10:00:00", "P1", 1, "13.20", "FR", "web", "COMPLETED"),   # au-dessus du catalogue
    ]), "order_id")
    assert res["A"]["remise_eur"] == Decimal("6.00") and res["A"]["remise_pct"] == Decimal("0.2500")
    assert res["B"]["remise_eur"] == Decimal("0.00") and res["B"]["remise_pct"] == Decimal("0.0000")
    assert res["C"]["remise_eur"] == Decimal("-1.20")


def test_la_cle_de_date_suit_le_fuseau_de_paris(spark):
    # 00h30 à Paris le 1er février = 23h30 UTC le 31 janvier : le jour de Paris doit l'emporter
    res = ligne_par_cle(fait(spark, [
        ("A", "2026-02-01 00:30:00", "P1", 1, "12.00", "FR", "web", "COMPLETED"),
    ]), "order_id")
    assert res["A"]["date_key"] == 20260201


def test_la_cle_de_produit_de_la_table_de_faits_existe_dans_la_dimension(spark):
    dim = construire_dim_produit(produits(spark, VERSIONS_P1))
    cles_dim = [r["product_sk"] for r in dim.collect()]
    assert len(cles_dim) == len(set(cles_dim)) == 2   # une clé distincte par version
    res = ligne_par_cle(construire_fait_ventes(
        commandes(spark, [("A", "2026-01-10 10:00:00", "P1", 1, "10.00", "FR", "web", "COMPLETED")]), dim),
        "order_id")
    assert res["A"]["product_sk"] in cles_dim


def test_dim_date_jours_et_week_end(spark):
    dim = ligne_par_cle(construire_dim_date(spark, date(2026, 1, 30), date(2026, 2, 2)), "date_key")
    assert sorted(dim) == [20260130, 20260131, 20260201, 20260202]
    assert (dim[20260130]["nom_jour"], dim[20260130]["jour_semaine"]) == ("vendredi", 5)
    assert dim[20260131]["est_week_end"] is True and dim[20260201]["nom_jour"] == "dimanche"
    assert dim[20260202]["jour_semaine"] == 1 and dim[20260202]["est_week_end"] is False
    assert dim[20260201]["annee_mois"] == "2026-02" and dim[20260131]["annee_mois"] == "2026-01"


def test_dim_date_un_seul_jour_et_bornes_inversees(spark):
    assert construire_dim_date(spark, date(2026, 1, 1), date(2026, 1, 1)).count() == 1
    with pytest.raises(ValueError):
        construire_dim_date(spark, date(2026, 2, 1), date(2026, 1, 1))


def test_dim_client_nomme_les_segments_vides_et_ne_garde_pas_l_email_hache(spark):
    dim = construire_dim_client(clients(spark, [("C1", "FR", None), ("C2", "DE", "PME")]))
    assert "email_hash" not in dim.columns
    res = ligne_par_cle(dim, "customer_id")
    assert res["C1"]["segment"] == "Inconnu" and res["C2"]["segment"] == "PME"
