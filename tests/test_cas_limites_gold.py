"""Cas limites de la couche gold (ticket BG-55) : ce qui casse quand les données sont vides, extrêmes ou pile sur une borne."""
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from src.gold.dimensions import construire_dim_client, construire_dim_date, construire_dim_produit
from src.gold.fait_ventes import construire_fait_ventes
from src.gold.kpi import (kpi_annulation_retour_par_canal, kpi_ca_pays_mois, kpi_erreurs_web_jour,
                          kpi_incidents_web_heure, kpi_moyenne_mobile_ca, kpi_panier_moyen,
                          kpi_top_produits_par_pays)
from tests.gold_donnees import FIN, clients, commandes, ligne_par_cle, produits
from tests.test_gold_kpi import LIGNES, VERSIONS


@pytest.fixture(scope="module")
def dim_produit(spark):
    return construire_dim_produit(produits(spark, VERSIONS))


def test_quand_toutes_les_commandes_sont_annulees_le_ca_est_vide_mais_le_taux_d_annulation_est_de_100_pct(spark, dim_produit):
    annulees = construire_fait_ventes(commandes(spark, [
        ("a", "2026-01-05 10:00:00", "P1", 1, "10.00", "FR", "web", "CANCELLED"),
        ("b", "2026-01-06 10:00:00", "P2", 2, "20.00", "FR", "web", "CANCELLED"),
    ]), dim_produit)
    assert kpi_ca_pays_mois(annulees).count() == 0
    assert kpi_panier_moyen(annulees, construire_dim_client(clients(spark, [("C1", "FR", "PME")]))).count() == 0               # pas de division par zéro
    assert kpi_top_produits_par_pays(annulees, dim_produit, 3).count() == 0
    assert float(kpi_annulation_retour_par_canal(annulees).collect()[0]["taux_annulation"]) == 1.0
    # la moyenne mobile, elle, reste définie : des jours à 0 EUR
    grille = construire_dim_date(spark, date(2026, 1, 5), date(2026, 1, 6))
    lignes = kpi_moyenne_mobile_ca(annulees, grille, 2).collect()
    assert len(lignes) == 2 and all(r["moyenne_mobile_eur"] == Decimal("0") for r in lignes)


def test_moyenne_mobile_sur_un_seul_jour_egale_le_ca_du_jour(spark, dim_produit):
    fait = construire_fait_ventes(commandes(spark, LIGNES), dim_produit)
    grille = construire_dim_date(spark, date(2026, 1, 5), date(2026, 1, 8))
    for r in kpi_moyenne_mobile_ca(fait, grille, 1).collect():
        assert r["moyenne_mobile_eur"] == r["ca_jour_eur"]
        assert r["jours_dans_fenetre"] == 1 and r["fenetre_complete"] is True


def test_une_fenetre_plus_longue_que_la_periode_n_est_jamais_complete(spark, dim_produit):
    fait = construire_fait_ventes(commandes(spark, LIGNES), dim_produit)
    grille = construire_dim_date(spark, date(2026, 1, 5), date(2026, 1, 8))      # 4 jours
    lignes = kpi_moyenne_mobile_ca(fait, grille, 30).collect()
    assert all(r["fenetre_complete"] is False for r in lignes)
    assert max(r["jours_dans_fenetre"] for r in lignes) == 4


def test_un_top_n_plus_grand_que_le_nombre_de_produits_renvoie_tous_les_produits(spark, dim_produit):
    fait = construire_fait_ventes(commandes(spark, LIGNES), dim_produit)
    france = [r for r in kpi_top_produits_par_pays(fait, dim_produit, 50).collect() if r["pays"] == "FR"]
    assert [r["rang"] for r in france] == [1, 2, 3]              # P1, P3, P2 : pas de ligne inventée pour remplir


def test_un_prix_catalogue_a_zero_ne_provoque_pas_de_division_par_zero(spark):
    dim = construire_dim_produit(produits(spark, [("P0", "2026-01-01", FIN, "0.00", "Famille Z", True)]))
    res = ligne_par_cle(construire_fait_ventes(commandes(spark, [
        ("a", "2026-01-05 10:00:00", "P0", 2, "5.00", "FR", "web", "COMPLETED")]), dim), "order_id")
    assert res["a"]["remise_pct"] is None                        # pourcentage indéfini : null, pas d'erreur
    assert res["a"]["remise_eur"] == Decimal("-10.00")           # facturé 10 EUR pour un catalogue à 0


def test_les_montants_sont_exacts_au_centime(spark, dim_produit):
    # en double, 3 x 0,10 + 0,20 donne 0.5000000000000001 ; en DECIMAL c'est exactement 0,50
    fait = construire_fait_ventes(commandes(spark, [
        ("a", "2026-01-05 10:00:00", "P1", 3, "0.10", "FR", "web", "COMPLETED"),
        ("b", "2026-01-05 11:00:00", "P1", 1, "0.20", "FR", "web", "COMPLETED"),
    ]), dim_produit)
    assert kpi_ca_pays_mois(fait).collect()[0]["ca_eur"] == Decimal("0.50")


def test_une_table_de_faits_sans_aucune_commande_n_a_pas_de_kpi_ni_d_erreur(spark, dim_produit):
    vide = construire_fait_ventes(commandes(spark, []), dim_produit)
    grille = construire_dim_date(spark, date(2026, 1, 5), date(2026, 1, 6))
    assert kpi_moyenne_mobile_ca(vide, grille, 7).count() == 0   # aucun pays : la grille jours x pays est vide


def test_dim_date_traverse_correctement_une_annee_bissextile_et_une_annee_normale(spark):
    bissextile = [r["date_key"] for r in construire_dim_date(spark, date(2028, 2, 28), date(2028, 3, 1)).collect()]
    normale = [r["date_key"] for r in construire_dim_date(spark, date(2026, 2, 28), date(2026, 3, 1)).collect()]
    assert sorted(bissextile) == [20280228, 20280229, 20280301]
    assert sorted(normale) == [20260228, 20260301]


# ---------------------------------------------------------------- logs web : bornes de la détection

def logs(spark, lignes):
    return (spark.createDataFrame(lignes, "horodatage string, statut_http int")
            .withColumn("horodatage", F.col("horodatage").cast("timestamp")))


def heure_de_logs(heure, nb_requetes, nb_erreurs):
    """nb_requetes requêtes dans l'heure donnée, dont nb_erreurs en 500."""
    return [(f"2026-01-07 {heure}:{i % 60:02d}:00", 500 if i < nb_erreurs else 200) for i in range(nb_requetes)]


def test_incident_pile_sur_les_seuils_du_taux_et_du_minimum_de_requetes(spark):
    donnees = (heure_de_logs("08", 20, 2)      # 20 requêtes, 10,0 % : pile sur les deux seuils -> incident
               + heure_de_logs("09", 19, 19)   # 100 % d'erreurs mais 19 requêtes : sous le minimum -> pas d'incident
               + heure_de_logs("10", 20, 1))   # 20 requêtes mais 5 % : sous le taux -> pas d'incident
    res = {r["h"]: r["incident"] for r in kpi_incidents_web_heure(logs(spark, donnees), 0.10, 20)
           .select(F.date_format("heure", "HH").alias("h"), "incident").collect()}
    assert res == {"08": True, "09": False, "10": False}


def test_deux_requetes_de_part_et_d_autre_de_minuit_tombent_dans_deux_jours(spark):
    res = kpi_erreurs_web_jour(logs(spark, [("2026-01-07 23:59:59", 200), ("2026-01-08 00:00:00", 404)])).collect()
    assert [(r["jour"], r["nb_requetes"], r["nb_404"]) for r in res] == [
        (date(2026, 1, 7), 1, 0), (date(2026, 1, 8), 1, 1)]


def test_aucun_log_donne_aucun_resultat_et_pas_d_erreur(spark):
    vides = logs(spark, [])
    assert kpi_erreurs_web_jour(vides).count() == 0
    assert kpi_incidents_web_heure(vides, 0.10, 20).count() == 0
