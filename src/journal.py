"""Journalisation du projet (ticket BG-54).

Remplace les print() dispersés par des messages datés et classés par gravité.
Les lignes de bilan lisibles par les scripts (BILAN ..., SCHEMA ...) restent des print()
sur la sortie standard : les messages du journal vont, eux, sur la sortie d'erreur,
pour ne jamais se mélanger aux lignes qu'un script de preuve doit relire.

Utilisation :
    from src.journal import configurer_journal
    log = configurer_journal("gold")
    log.info("livraison %s : %d lignes", "J1", 100)
"""
import logging
import sys

from src.config import NIVEAUX_JOURNAL, charger_config

FORMAT = "%(asctime)s %(levelname)s %(name)s : %(message)s"
_MARQUE = "_bigdata_handler"   # repère nos handlers pour ne pas les ajouter deux fois


def configurer_journal(nom: str, niveau=None, fichier=None, conf=None) -> logging.Logger:
    """Renvoie un journal prêt à l'emploi, réglé par la configuration (niveau, fichier)."""
    conf = conf or charger_config()
    niveau = str(niveau or conf["journal"]["niveau"]).upper()
    if niveau not in NIVEAUX_JOURNAL:
        raise ValueError(f"niveau de journal inconnu : {niveau}")
    fichier = fichier or conf["journal"].get("fichier")

    journal = logging.getLogger(nom)
    journal.setLevel(getattr(logging, niveau))
    formateur = logging.Formatter(FORMAT)

    # Appeler la fonction deux fois ne doit pas doubler les lignes : on garde un handler de chaque sorte.
    deja = {type(h) for h in journal.handlers if getattr(h, _MARQUE, False)}
    if logging.StreamHandler not in deja:
        console = logging.StreamHandler(sys.stderr)
        console.setFormatter(formateur)
        setattr(console, _MARQUE, True)
        journal.addHandler(console)
    if fichier and logging.FileHandler not in deja:
        sortie = logging.FileHandler(fichier, encoding="utf-8")
        sortie.setFormatter(formateur)
        setattr(sortie, _MARQUE, True)
        journal.addHandler(sortie)
    return journal
