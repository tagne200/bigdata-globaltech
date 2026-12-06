"""Table d'audit des exécutions (ticket BG-56).

Chaque exécution d'un job laisse UNE ligne dans /data/audit/runs : qui a tourné, quand, combien de
temps, combien de lignes, et si cela s'est bien passé. C'est la mémoire de la plateforme : on peut
répondre à « le job gold d'hier soir a-t-il tourné, et sur combien de commandes ? » sans fouiller les journaux.

Utilisation dans un job :
    with auditer(spark, "gold", conf) as audit:
        bilan = construire_gold(...)
        audit.enregistrer(lignes_lues=bilan["commandes"], lignes_ecrites=bilan["fait_ventes"], details=bilan)

Règles :
    - la table est en AJOUT SEUL (append) : c'est un historique, on n'écrase jamais une ligne passée ;
    - une exécution en erreur est aussi enregistrée (statut ECHEC, avec le message), puis l'erreur est relancée ;
    - si l'écriture de l'audit elle-même échoue, on le signale mais on ne masque JAMAIS l'erreur du job.
"""
import json
import logging
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField, StructType,
                               TimestampType)

from src.config import chemin_hdfs

log = logging.getLogger("audit")

STATUT_SUCCES = "SUCCES"
STATUT_ECHEC = "ECHEC"
LONGUEUR_MAX_ERREUR = 500   # un message d'erreur Spark peut faire des pages : on garde le début

SCHEMA_AUDIT = StructType([
    StructField("run_id", StringType(), False),
    StructField("job", StringType(), False),
    StructField("livraison", StringType(), True),          # J1, J2, J3, ou vide si le job traite tout
    StructField("debut", TimestampType(), False),
    StructField("fin", TimestampType(), False),
    StructField("duree_s", DoubleType(), False),
    StructField("statut", StringType(), False),            # SUCCES ou ECHEC
    StructField("lignes_lues", LongType(), True),
    StructField("lignes_ecrites", LongType(), True),
    StructField("details", StringType(), True),            # bilan complet du job, en JSON
    StructField("erreur", StringType(), True),             # message d'erreur si ECHEC
    StructField("spark_app_id", StringType(), True),       # lien vers l'application dans YARN et l'historique Spark
    StructField("jour", StringType(), False),              # AAAA-MM-JJ (UTC) du début : colonne de partition
])


def maintenant():
    """Instant courant en UTC (une fonction à part pour pouvoir la remplacer dans les tests)."""
    return datetime.now(timezone.utc)


def construire_ligne(run_id, job, livraison, debut, fin, statut, lignes_lues=None,
                     lignes_ecrites=None, details=None, erreur=None, spark_app_id=None):
    """Assemble la ligne d'audit, dans l'ordre exact de SCHEMA_AUDIT (fonction pure, sans Spark)."""
    if statut not in (STATUT_SUCCES, STATUT_ECHEC):
        raise ValueError(f"statut inconnu : {statut}")
    if fin < debut:
        raise ValueError("la fin d'une exécution ne peut pas précéder son début")
    return (
        run_id, job, livraison, debut, fin, round((fin - debut).total_seconds(), 3), statut,
        None if lignes_lues is None else int(lignes_lues),
        None if lignes_ecrites is None else int(lignes_ecrites),
        # default=str : les Decimal et les dates du bilan deviennent du texte au lieu de faire échouer l'audit
        json.dumps(details, ensure_ascii=False, sort_keys=True, default=str) if details is not None else None,
        None if erreur is None else str(erreur)[:LONGUEUR_MAX_ERREUR],
        spark_app_id, debut.date().isoformat(),
    )


class _Execution:
    """Objet remis par `auditer` : le job y dépose son bilan avant la fin du bloc `with`."""

    def __init__(self, run_id):
        self.run_id = run_id
        self.lignes_lues = None
        self.lignes_ecrites = None
        self.details = None

    def enregistrer(self, lignes_lues=None, lignes_ecrites=None, details=None):
        self.lignes_lues, self.lignes_ecrites, self.details = lignes_lues, lignes_ecrites, details


def ecrire_ligne(spark, chemin, ligne):
    """Ajoute une ligne à la table d'audit (append, partitionnée par jour)."""
    (spark.createDataFrame([ligne], SCHEMA_AUDIT)
     .write.mode("append").partitionBy("jour").parquet(chemin))


@contextmanager
def auditer(spark, job, conf, livraison=None, chemin=None, run_id=None):
    """Enregistre l'exécution d'un job dans la table d'audit, qu'elle réussisse ou non."""
    chemin = chemin or chemin_hdfs(conf, "audit")
    execution = _Execution(run_id or uuid.uuid4().hex[:12])
    debut = maintenant()
    erreur = None
    try:
        yield execution
    except BaseException as e:      # y compris KeyboardInterrupt : un arrêt manuel doit laisser une trace
        erreur = e
        raise
    finally:
        try:
            ligne = construire_ligne(
                execution.run_id, job, livraison, debut, max(maintenant(), debut),
                STATUT_ECHEC if erreur is not None else STATUT_SUCCES,
                execution.lignes_lues, execution.lignes_ecrites, execution.details,
                None if erreur is None else f"{type(erreur).__name__}: {erreur}",
                spark.sparkContext.applicationId)
            ecrire_ligne(spark, chemin, ligne)
        except Exception as probleme_audit:   # l'audit ne doit jamais cacher l'erreur d'origine
            log.error("audit : impossible d'enregistrer l'exécution %s : %s", execution.run_id, probleme_audit)


def dernieres_executions(spark, chemin, n=20):
    """Les n exécutions les plus récentes, pour un contrôle rapide en console."""
    return spark.read.parquet(chemin).orderBy(F.desc("debut")).limit(n)
