"""Job gold : construit le modèle en étoile et les indicateurs depuis la silver (tickets BG-36 à BG-40).

Lancement (dans le conteneur spark-client, sur YARN) :
    spark-submit src/gold/job.py
    spark-submit src/gold/job.py --top-n 10

Lit la silver (commandes, produits, clients, logs web) et réécrit la gold EN ENTIER : la gold est une
vue dérivée de la silver, la reconstruire est sans risque et rejouer le job ne duplique rien.

Sorties dans /data/gold (chemins dans conf/app.json) :
    dim_date/  dim_produit/  dim_client/  fait_ventes/ (partitionnée par livraison)
    kpi/<nom_du_kpi>/

Contrôles avant de rendre la main (le job s'arrête en erreur, code 1, si l'un échoue) :
    1. la table de faits a autant de lignes que la silver (une jointure qui duplique ou perd des commandes se voit ici) ;
    2. le CA de la gold est égal au CA recalculé directement depuis la silver ;
    3. ce qui est relu sur HDFS a le nombre de lignes de ce qui a été calculé.
"""
import argparse
import sys
import uuid
from decimal import Decimal

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.audit import auditer
from src.config import charger_config, chemin_hdfs
from src.gold.dimensions import construire_dim_client, construire_dim_date, construire_dim_produit
from src.gold.fait_ventes import construire_fait_ventes
from src.gold.kpi import (kpi_annulation_retour_par_canal, kpi_ca_pays_mois, kpi_erreurs_web_jour,
                          kpi_incidents_web_heure, kpi_moyenne_mobile_ca, kpi_panier_moyen,
                          kpi_remise_par_famille, kpi_top_produits_par_pays)
from src.journal import configurer_journal


def definir_kpi(fait, dim_produit, dim_date, dim_client, logs, conf):
    """Nom du KPI -> DataFrame (calcul différé : rien ne s'exécute avant l'écriture)."""
    g = conf["gold"]
    return {
        "ca_pays_mois": kpi_ca_pays_mois(fait),
        "top_produits_par_pays": kpi_top_produits_par_pays(fait, dim_produit, g["top_n"]),
        "moyenne_mobile_ca": kpi_moyenne_mobile_ca(fait, dim_date, g["fenetre_moyenne_mobile_jours"]),
        "remise_par_famille": kpi_remise_par_famille(fait, dim_produit),
        "annulation_retour_par_canal": kpi_annulation_retour_par_canal(fait),
        "panier_moyen": kpi_panier_moyen(fait, dim_client),
        "erreurs_web_jour": kpi_erreurs_web_jour(logs),
        "incidents_web_heure": kpi_incidents_web_heure(
            logs, g["seuil_incident_taux_erreur"], g["seuil_incident_min_requetes"]),
    }


def construire_gold(spark, silver, gold, conf, run_id):
    """Construit toute la gold et renvoie le bilan (dictionnaire). Lève RuntimeError si un contrôle échoue."""
    log = configurer_journal("gold", conf=conf)

    commandes = spark.read.parquet(f"{silver}/commandes")
    produits = spark.read.parquet(f"{silver}/produits")
    clients = spark.read.parquet(f"{silver}/clients")
    logs = spark.read.parquet(f"{silver}/logs_web")

    lues = commandes.count()
    if lues == 0:
        raise RuntimeError(f"aucune commande dans {silver}/commandes : lancer d'abord les jobs silver")

    # La dimension date couvre la période réellement commandée.
    premier, dernier = commandes.agg(F.min(F.to_date("order_ts")), F.max(F.to_date("order_ts"))).first()
    dim_date = construire_dim_date(spark, premier, dernier)
    dim_produit = construire_dim_produit(produits)
    dim_client = construire_dim_client(clients)

    fait = construire_fait_ventes(commandes, dim_produit)
    # Les deux sorties (écriture + KPI) réutilisent la même table de faits : on la garde en mémoire.
    fait.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        n_fait = fait.count()
        if n_fait != lues:
            raise RuntimeError(
                f"fait_ventes a {n_fait} lignes pour {lues} commandes silver : "
                "versions de produit qui se chevauchent (jointure dupliquée) ou commandes perdues")

        ca_gold = fait.filter(F.col("ca_compte")).agg(F.sum("montant_facture_eur")).first()[0] or Decimal(0)
        ca_silver = (commandes.filter(F.col("status") != "CANCELLED")
                     .agg(F.sum(F.col("quantity") * F.col("unit_price_eur"))).first()[0] or Decimal(0))
        if ca_gold != ca_silver:
            raise RuntimeError(f"CA gold ({ca_gold}) différent du CA silver recalculé ({ca_silver})")
        sans_prix = fait.filter(F.col("prix_catalogue_eur").isNull()).count()

        dim_date.write.mode("overwrite").parquet(f"{gold}/dim_date")
        dim_produit.write.mode("overwrite").parquet(f"{gold}/dim_produit")
        dim_client.write.mode("overwrite").parquet(f"{gold}/dim_client")
        fait.write.mode("overwrite").partitionBy("livraison").parquet(f"{gold}/fait_ventes")

        ecrites = spark.read.parquet(f"{gold}/fait_ventes").count()   # relecture de contrôle sur HDFS
        if ecrites != n_fait:
            raise RuntimeError(f"fait_ventes : {n_fait} lignes calculées mais {ecrites} relues")

        tailles_kpi = {}
        for nom, df in definir_kpi(fait, dim_produit, dim_date, dim_client, logs, conf).items():
            df.write.mode("overwrite").parquet(f"{gold}/kpi/{nom}")
            tailles_kpi[nom] = spark.read.parquet(f"{gold}/kpi/{nom}").count()
            log.info("kpi %s : %d lignes", nom, tailles_kpi[nom])

        # L'heure est mise en texte côté Spark (fuseau de la session) : collect() convertirait sinon le
        # timestamp dans le fuseau du conteneur (UTC) et le journal afficherait 13:00 au lieu de 14:00.
        heures_incident = (spark.read.parquet(f"{gold}/kpi/incidents_web_heure")
                           .filter(F.col("incident")).orderBy("heure")
                           .withColumn("heure", F.date_format("heure", "yyyy-MM-dd HH:mm")).collect())
        for h in heures_incident[:10]:
            log.warning("incident web détecté : %s, %d requêtes, %.1f %% d'erreurs 5xx",
                        h["heure"], h["nb_requetes"], 100 * float(h["taux_5xx"]))
    finally:
        fait.unpersist()

    return {
        "run_id": run_id, "commandes": lues, "fait_ventes": n_fait, "ecrites": ecrites,
        "sans_prix_catalogue": sans_prix, "ca_eur": str(ca_gold), "ca_controle_eur": str(ca_silver),
        "dim_produit": dim_produit.count(), "dim_client": dim_client.count(), "dim_date": dim_date.count(),
        "kpi": tailles_kpi, "incidents_web": len(heures_incident),
    }


def main(argv=None):
    conf = charger_config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--silver", default=chemin_hdfs(conf, "silver"))
    p.add_argument("--gold", default=chemin_hdfs(conf, "gold"))
    p.add_argument("--top-n", type=int, default=None, help="surcharge gold.top_n de la configuration")
    a = p.parse_args(argv)
    if a.top_n is not None:
        conf["gold"]["top_n"] = a.top_n

    log = configurer_journal("gold", conf=conf)
    spark = SparkSession.builder.appName("gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")   # sinon plus de 6 000 lignes de journal Spark
    run_id = uuid.uuid4().hex[:12]
    try:
        # Le bloc auditer écrit une ligne dans /data/audit/runs, que le job réussisse ou échoue (BG-56).
        with auditer(spark, "gold", conf, run_id=run_id) as audit:
            bilan = construire_gold(spark, a.silver, a.gold, conf, run_id)
            audit.enregistrer(lignes_lues=bilan["commandes"], lignes_ecrites=bilan["fait_ventes"], details=bilan)
    except RuntimeError as erreur:
        log.error("ERREUR gold : %s", erreur)
        print(f"ERREUR gold run_id={run_id} : {erreur}", file=sys.stderr)
        return 1
    finally:
        spark.stop()

    # Ligne au format fixe, relue par les scripts de preuve, comme les BILAN du bronze et de la silver.
    kpi = " ".join(f"kpi_{nom}={n}" for nom, n in bilan.pop("kpi").items())
    print("BILAN gold " + " ".join(f"{k}={v}" for k, v in bilan.items()) + " " + kpi, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
