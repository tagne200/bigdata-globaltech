"""Tests de la table d'audit des exécutions (ticket BG-56)."""
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from src.audit import (SCHEMA_AUDIT, STATUT_ECHEC, STATUT_SUCCES, LONGUEUR_MAX_ERREUR, auditer,
                       construire_ligne, dernieres_executions)
from src.config import charger_config

DEBUT = datetime(2026, 12, 6, 10, 0, 0, tzinfo=timezone.utc)


# ------------------------------------------------------------ fonction pure, sans Spark

def test_la_ligne_suit_l_ordre_du_schema_et_calcule_la_duree():
    ligne = construire_ligne("r1", "gold", "J1", DEBUT, DEBUT + timedelta(seconds=90, milliseconds=500),
                             STATUT_SUCCES, 100, 98, {"ca": Decimal("12.50")}, None, "application_1")
    assert len(ligne) == len(SCHEMA_AUDIT.fields)
    assert ligne[SCHEMA_AUDIT.fieldNames().index("duree_s")] == 90.5
    assert ligne[SCHEMA_AUDIT.fieldNames().index("jour")] == "2026-12-06"
    # un Decimal dans le bilan ne doit pas faire échouer la sérialisation
    assert json.loads(ligne[SCHEMA_AUDIT.fieldNames().index("details")]) == {"ca": "12.50"}


def test_un_message_d_erreur_tres_long_est_tronque():
    ligne = construire_ligne("r1", "gold", None, DEBUT, DEBUT, STATUT_ECHEC, erreur="x" * 5000)
    assert len(ligne[SCHEMA_AUDIT.fieldNames().index("erreur")]) == LONGUEUR_MAX_ERREUR


def test_les_valeurs_incoherentes_sont_refusees():
    with pytest.raises(ValueError):
        construire_ligne("r1", "gold", None, DEBUT, DEBUT, "PEUT-ETRE")
    with pytest.raises(ValueError):
        construire_ligne("r1", "gold", None, DEBUT, DEBUT - timedelta(seconds=1), STATUT_SUCCES)


# ------------------------------------------------------------ avec Spark

@pytest.fixture
def conf():
    return charger_config(env={"APP_CONF": "/introuvable"})


def test_une_execution_reussie_laisse_une_ligne_de_succes(spark, conf, tmp_path):
    chemin = str(tmp_path / "audit")
    with auditer(spark, "gold", conf, livraison="J1", chemin=chemin, run_id="abc") as audit:
        audit.enregistrer(lignes_lues=7, lignes_ecrites=7, details={"ca": Decimal("137.00")})
    lignes = spark.read.parquet(chemin).collect()
    assert len(lignes) == 1
    r = lignes[0]
    assert (r["run_id"], r["job"], r["livraison"], r["statut"]) == ("abc", "gold", "J1", STATUT_SUCCES)
    assert (r["lignes_lues"], r["lignes_ecrites"]) == (7, 7)
    assert r["erreur"] is None and r["duree_s"] >= 0
    assert r["spark_app_id"]                                 # l'identifiant de l'application est bien relevé


def test_une_execution_en_erreur_est_enregistree_puis_l_erreur_est_relancee(spark, conf, tmp_path):
    chemin = str(tmp_path / "audit")
    with pytest.raises(RuntimeError, match="panne simulée"):
        with auditer(spark, "silver-commandes", conf, chemin=chemin, run_id="ko"):
            raise RuntimeError("panne simulée")
    r = spark.read.parquet(chemin).collect()[0]
    assert r["statut"] == STATUT_ECHEC
    assert "RuntimeError: panne simulée" in r["erreur"]
    assert r["lignes_lues"] is None                          # le job n'a pas eu le temps de déposer un bilan


def test_l_audit_est_en_ajout_seul(spark, conf, tmp_path):
    chemin = str(tmp_path / "audit")
    for numero in range(3):
        with auditer(spark, "gold", conf, chemin=chemin, run_id=f"run-{numero}"):
            pass
    historique = dernieres_executions(spark, chemin, 10).collect()
    assert sorted(r["run_id"] for r in historique) == ["run-0", "run-1", "run-2"]   # rien n'a été écrasé


def test_un_audit_qui_ne_peut_pas_s_ecrire_ne_masque_pas_le_resultat_du_job(spark, conf, tmp_path):
    # le chemin d'audit passe SOUS un fichier ordinaire : impossible d'y créer un dossier
    fichier = tmp_path / "fichier.txt"
    fichier.write_text("je ne suis pas un dossier", encoding="utf-8")
    with auditer(spark, "gold", conf, chemin=str(fichier / "audit"), run_id="x") as audit:
        audit.enregistrer(lignes_lues=1)
    # on arrive ici : pas d'exception levée par l'audit
    with pytest.raises(ValueError, match="erreur du job"):
        with auditer(spark, "gold", conf, chemin=str(fichier / "audit"), run_id="y"):
            raise ValueError("erreur du job")                # l'erreur d'origine reste visible
