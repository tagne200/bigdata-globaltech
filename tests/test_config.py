"""Tests de la configuration externalisée et de la journalisation (ticket BG-54).

Aucun test ici ne démarre Spark : ils s'exécutent en une fraction de seconde.
"""
import json
import logging

import pytest

from src.config import (CHEMIN_CONF_DEFAUT, DEFAUTS, charger_config, chemin_hdfs,
                        date_livraison, fusionner, valider)
from src.journal import configurer_journal


def test_sans_fichier_les_valeurs_par_defaut_suffisent(tmp_path):
    # APP_CONF pointe vers un fichier qui n'existe pas : on retombe sur DEFAUTS, sans erreur
    conf = charger_config(env={"APP_CONF": str(tmp_path / "absent.json")})
    assert conf == DEFAUTS


def test_le_fichier_ecrase_les_defauts_sans_perdre_les_autres_cles(tmp_path):
    fichier = tmp_path / "app.json"
    fichier.write_text(json.dumps({"gold": {"top_n": 3}}), encoding="utf-8")
    conf = charger_config(chemin=fichier, env={})
    assert conf["gold"]["top_n"] == 3
    # la fusion est récursive : les autres clés de "gold" sont conservées
    assert conf["gold"]["fenetre_moyenne_mobile_jours"] == 7


def test_une_variable_d_environnement_l_emporte_sur_le_fichier(tmp_path):
    fichier = tmp_path / "app.json"
    fichier.write_text(json.dumps({"gold": {"top_n": 3}}), encoding="utf-8")
    conf = charger_config(chemin=fichier, env={"BG_GOLD__TOP_N": "10"})
    assert conf["gold"]["top_n"] == 10          # lu en JSON : un entier, pas le texte "10"


def test_variable_d_environnement_sur_un_chemin_hdfs():
    conf = charger_config(env={"APP_CONF": "/introuvable", "BG_HDFS__GOLD": "/tmp/gold-test"})
    assert chemin_hdfs(conf, "gold", "fait_ventes") == "/tmp/gold-test/fait_ventes"


def test_les_variables_sans_le_prefixe_sont_ignorees():
    conf = charger_config(env={"APP_CONF": "/introuvable", "PATH": "/usr/bin", "TOP_N": "99"})
    assert conf == DEFAUTS


def test_un_fichier_explicite_introuvable_est_une_erreur(tmp_path):
    with pytest.raises(FileNotFoundError):
        charger_config(chemin=tmp_path / "absent.json", env={})


@pytest.mark.parametrize("cle,valeur", [
    ("BG_GOLD__TOP_N", "0"),                         # il faut au moins 1 produit
    ("BG_GOLD__TOP_N", "abc"),                       # pas un entier
    ("BG_GOLD__FENETRE_MOYENNE_MOBILE_JOURS", "0"),
    ("BG_GOLD__SEUIL_INCIDENT_TAUX_ERREUR", "0"),    # un taux de 0 déclencherait tout le temps
    ("BG_GOLD__SEUIL_INCIDENT_TAUX_ERREUR", "1.5"),  # un taux ne dépasse pas 100 %
    ("BG_JOURNAL__NIVEAU", "BAVARD"),
])
def test_une_valeur_incoherente_est_refusee(cle, valeur):
    with pytest.raises(ValueError):
        charger_config(env={"APP_CONF": "/introuvable", cle: valeur})


def test_fusionner_ne_modifie_pas_ses_arguments():
    base = {"a": {"b": 1}}
    resultat = fusionner(base, {"a": {"c": 2}})
    assert resultat == {"a": {"b": 1, "c": 2}}
    assert base == {"a": {"b": 1}}                   # l'original est intact


def test_chemin_hdfs_et_couche_inconnue():
    conf = charger_config(env={"APP_CONF": "/introuvable"})
    assert chemin_hdfs(conf, "silver", "commandes") == "/data/silver/commandes"
    assert chemin_hdfs(conf, "bronze") == "/data/bronze"
    with pytest.raises(KeyError):
        chemin_hdfs(conf, "platine")


def test_date_livraison_et_livraison_inconnue():
    conf = charger_config(env={"APP_CONF": "/introuvable"})
    assert date_livraison(conf, "J1") == "2026-02-01"
    with pytest.raises(KeyError):
        date_livraison(conf, "J9")


def test_le_fichier_conf_app_json_du_depot_est_valide_et_coherent_avec_les_defauts():
    # Si quelqu'un modifie conf/app.json et casse une règle, ce test le dit avant la PR.
    with open(CHEMIN_CONF_DEFAUT, encoding="utf-8") as f:
        brut = json.load(f)
    valider(fusionner(DEFAUTS, brut))
    assert set(brut["livraisons"]) == {"J1", "J2", "J3"}
    assert set(brut["hdfs"]) == set(DEFAUTS["hdfs"])  # mêmes couches que les valeurs par défaut


def test_le_journal_n_ajoute_pas_deux_fois_ses_handlers(tmp_path):
    nom = "test-journal-doublon"
    fichier = tmp_path / "run.log"
    conf = charger_config(env={"APP_CONF": "/introuvable"})
    configurer_journal(nom, fichier=str(fichier), conf=conf)
    journal = configurer_journal(nom, fichier=str(fichier), conf=conf)   # 2e appel
    assert len(journal.handlers) == 2                # une console + un fichier, pas quatre
    journal.info("bonjour")
    for h in journal.handlers:
        h.flush()
    assert fichier.read_text(encoding="utf-8").count("bonjour") == 1


def test_le_niveau_du_journal_vient_de_la_configuration():
    conf = charger_config(env={"APP_CONF": "/introuvable", "BG_JOURNAL__NIVEAU": "warning"})
    journal = configurer_journal("test-journal-niveau", conf=conf)
    assert journal.level == logging.WARNING
    with pytest.raises(ValueError):
        configurer_journal("test-journal-niveau-2", niveau="BAVARD", conf=conf)
