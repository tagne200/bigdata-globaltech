"""Configuration externalisée du projet (ticket BG-54).

Un seul endroit pour les chemins HDFS, les dates de livraison et les seuils métier :
plus aucune valeur de ce genre n'a besoin d'être écrite en dur dans un job.

Trois niveaux, du moins prioritaire au plus prioritaire :
    1. DEFAUTS      valeurs ci-dessous : le projet fonctionne même sans fichier de configuration.
    2. conf/app.json  fichier versionné (ou celui désigné par la variable APP_CONF).
    3. variables d'environnement BG_*  pour changer une valeur sans modifier Git.
       Exemple : BG_GOLD__TOP_N=10 donne conf["gold"]["top_n"] = 10
       (deux soulignés pour descendre d'un niveau, valeur lue en JSON si possible).

Les secrets (par exemple PSEUDO_SEL, le sel de pseudonymisation) ne sont JAMAIS dans
le fichier de configuration : ils restent dans l'environnement (voir CONTRIBUTING.md).
"""
import copy
import json
import logging
import os
from pathlib import Path

# Racine du dépôt : ce fichier est dans src/, donc un cran au-dessus.
RACINE_DEPOT = Path(__file__).resolve().parent.parent
CHEMIN_CONF_DEFAUT = RACINE_DEPOT / "conf" / "app.json"

PREFIXE_ENV = "BG_"        # seules les variables qui commencent par BG_ sont lues
SEPARATEUR_ENV = "__"      # BG_GOLD__TOP_N -> ["gold", "top_n"]
NIVEAUX_JOURNAL = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")

DEFAUTS = {
    # --- clés du squelette fourni par l'enseignant (lues par src/main.py) ---
    "app_name": "bigdata-student-project",
    "input_dir": "/opt/project/data/echantillon",
    "delivery": "J1",
    "landing_dir_capteurs": "/tmp/landing/capteurs",
    "output_dir": "/opt/project/output",
    "shuffle_partitions": 8,
    # --- livraisons : date logique (partition bronze) et mois de commandes livré ---
    "livraisons": {"J1": "2026-02-01", "J2": "2026-03-01", "J3": "2026-04-01"},
    "mois_livraison": {"J1": "2026-01", "J2": "2026-02", "J3": "2026-03"},
    # --- arborescence HDFS (ADR-002) ---
    "hdfs": {
        "landing_batch": "/data/landing/batch",
        "bronze": "/data/bronze",
        "silver": "/data/silver",
        "rejects": "/data/rejects",
        "gold": "/data/gold",
        "audit": "/data/audit/runs",
    },
    # --- paramètres métier de la couche gold ---
    "gold": {
        "top_n": 5,                              # top N produits par pays
        "fenetre_moyenne_mobile_jours": 7,       # moyenne mobile du CA
        "seuil_incident_taux_erreur": 0.10,      # part de 5xx (par heure) qui déclenche un incident
        "seuil_incident_min_requetes": 20,       # sous ce nombre de requêtes, pas de conclusion
    },
    # --- journalisation (src/journal.py) ---
    "journal": {"niveau": "INFO", "fichier": None},
}


def fusionner(base: dict, ajout: dict) -> dict:
    """Fusion récursive : `ajout` écrase `base`, sans toucher aux clés qu'il ne cite pas."""
    resultat = copy.deepcopy(base)
    for cle, valeur in ajout.items():
        if isinstance(valeur, dict) and isinstance(resultat.get(cle), dict):
            resultat[cle] = fusionner(resultat[cle], valeur)
        else:
            resultat[cle] = copy.deepcopy(valeur)
    return resultat


def _lire_valeur(texte: str):
    """'10' -> 10, '0.2' -> 0.2, 'true' -> True, 'abc' -> 'abc' (lecture JSON, sinon texte)."""
    try:
        return json.loads(texte)
    except ValueError:
        return texte


def _appliquer_environnement(conf: dict, env) -> dict:
    """Applique les variables BG_* de `env` sur la configuration."""
    for nom, texte in env.items():
        if not nom.startswith(PREFIXE_ENV):
            continue
        chemin = [m.lower() for m in nom[len(PREFIXE_ENV):].split(SEPARATEUR_ENV) if m]
        if not chemin:
            continue
        niveau = conf
        for morceau in chemin[:-1]:
            if not isinstance(niveau.get(morceau), dict):
                niveau[morceau] = {}
            niveau = niveau[morceau]
        niveau[chemin[-1]] = _lire_valeur(texte)
    return conf


def valider(conf: dict) -> dict:
    """Refuse une configuration incohérente tout de suite, avec un message clair."""
    if not conf.get("livraisons"):
        raise ValueError("configuration : 'livraisons' est vide")
    manquantes = set(conf["livraisons"]) - set(conf.get("mois_livraison", {}))
    if manquantes:
        raise ValueError(f"configuration : mois_livraison manque pour {sorted(manquantes)}")
    top_n = conf["gold"]["top_n"]
    if not isinstance(top_n, int) or isinstance(top_n, bool) or top_n < 1:
        raise ValueError(f"configuration : gold.top_n doit être un entier >= 1 (reçu {top_n!r})")
    fenetre = conf["gold"]["fenetre_moyenne_mobile_jours"]
    if not isinstance(fenetre, int) or isinstance(fenetre, bool) or fenetre < 1:
        raise ValueError("configuration : gold.fenetre_moyenne_mobile_jours doit être >= 1")
    seuil = conf["gold"]["seuil_incident_taux_erreur"]
    if not isinstance(seuil, (int, float)) or not 0 < seuil <= 1:
        raise ValueError("configuration : gold.seuil_incident_taux_erreur doit être dans ]0 ; 1]")
    if str(conf["journal"]["niveau"]).upper() not in NIVEAUX_JOURNAL:
        raise ValueError(f"configuration : journal.niveau doit être l'un de {NIVEAUX_JOURNAL}")
    return conf


def charger_config(chemin=None, env=None) -> dict:
    """Renvoie la configuration finale (défauts < fichier < variables BG_*), validée.

    chemin : fichier JSON explicite (erreur s'il n'existe pas). Sans lui, on prend la
             variable APP_CONF, puis conf/app.json ; s'il est absent, les défauts suffisent.
    env    : dictionnaire d'environnement (os.environ par défaut ; paramètre utile aux tests).
    """
    env = os.environ if env is None else env
    explicite = chemin is not None
    fichier = Path(chemin) if explicite else Path(env.get("APP_CONF") or CHEMIN_CONF_DEFAUT)

    conf = copy.deepcopy(DEFAUTS)
    if fichier.exists():
        with open(fichier, encoding="utf-8") as f:
            conf = fusionner(conf, json.load(f))
    elif explicite:
        raise FileNotFoundError(f"fichier de configuration introuvable : {fichier}")

    return valider(_appliquer_environnement(conf, env))


def chemin_hdfs(conf: dict, couche: str, *morceaux: str) -> str:
    """chemin_hdfs(conf, 'silver', 'commandes') -> '/data/silver/commandes'."""
    if couche not in conf["hdfs"]:
        raise KeyError(f"couche HDFS inconnue : {couche} (possibles : {sorted(conf['hdfs'])})")
    return "/".join([conf["hdfs"][couche].rstrip("/"), *[m.strip("/") for m in morceaux]])


def date_livraison(conf: dict, livraison: str) -> str:
    """'J1' -> '2026-02-01' (date logique utilisée pour la partition ingest_date)."""
    if livraison not in conf["livraisons"]:
        raise KeyError(f"livraison inconnue : {livraison} (possibles : {sorted(conf['livraisons'])})")
    return conf["livraisons"][livraison]


def journaliser_config(conf: dict, log: logging.Logger) -> None:
    """Écrit dans le journal les paramètres utiles à retrouver un résultat (sans secret)."""
    log.info("configuration : livraisons=%s hdfs=%s gold=%s", conf["livraisons"], conf["hdfs"], conf["gold"])
