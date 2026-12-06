"""Les trois plans d'exécution commentés de la gold : jointure, fenêtre, agrégat (ticket BG-41).

Lancement (dans le conteneur spark-client, la gold doit déjà être construite par src/gold/job.py) :
    spark-submit src/gold/explain.py > docs/preuves/BG-41-plans.txt

Chaque plan est précédé de ce qu'il faut y chercher : on lit un plan de bas en haut
(les lectures de fichiers en bas, le résultat final en haut).
"""
import argparse

from pyspark.sql import SparkSession

from src.config import charger_config, chemin_hdfs
from src.gold.kpi import kpi_ca_pays_mois, kpi_remise_par_famille, kpi_top_produits_par_pays


def titre(texte):
    """Ligne de séparation lisible dans la sortie."""
    print("\n" + "=" * 100 + f"\n{texte}\n" + "=" * 100, flush=True)


def main(argv=None):
    conf = charger_config()
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--gold", default=chemin_hdfs(conf, "gold"))
    a = p.parse_args(argv)

    spark = SparkSession.builder.appName("gold-explain").getOrCreate()
    try:
        # On relit la gold déjà écrite : les plans montrent donc la lecture Parquet, comme en production.
        fait = spark.read.parquet(f"{a.gold}/fait_ventes")
        dim_produit = spark.read.parquet(f"{a.gold}/dim_produit")

        titre("PLAN 1 : JOINTURE (KPI remise par famille : fait_ventes x dim_produit)")
        print("À repérer : BroadcastHashJoin (la dimension est petite, elle est diffusée aux exécuteurs :\n"
              "aucun mélange des commandes, donc aucun effet du skew sur P00042) et PushedFilters sur ca_compte.\n"
              "Si on voyait SortMergeJoin + deux Exchange hashpartitioning, la diffusion n'aurait pas eu lieu.")
        # mode "formatted" : un schéma numéroté des opérateurs, plus lisible que le plan brut
        kpi_remise_par_famille(fait, dim_produit).explain(mode="formatted")

        titre("PLAN 2 : FENÊTRE (KPI top N produits par pays : row_number sur partition par pays)")
        print("À repérer : un opérateur Window, précédé d'un Sort et d'un Exchange hashpartitioning(pays) :\n"
              "toutes les lignes d'un même pays doivent se retrouver dans la même partition pour être classées.\n"
              "C'est le seul mélange (shuffle) coûteux du KPI ; on l'applique APRÈS l'agrégation par (pays, produit),\n"
              "donc sur quelques milliers de lignes et non sur les millions de commandes.")
        kpi_top_produits_par_pays(fait, dim_produit, conf["gold"]["top_n"]).explain(mode="formatted")

        titre("PLAN 3 : AGRÉGAT (KPI chiffre d'affaires par pays et par mois)")
        print("À repérer : deux HashAggregate séparés par un Exchange hashpartitioning(pays, annee_mois) :\n"
              "le premier (partial_sum) agrège localement dans chaque partition, le second (sum) fusionne les\n"
              "totaux partiels. Seuls les sous-totaux circulent sur le réseau, pas les commandes : c'est ce qui\n"
              "rend l'agrégat peu coûteux. Le filtre ca_compte doit apparaître dans la lecture du fichier (PushedFilters).")
        kpi_ca_pays_mois(fait).explain(mode="formatted")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
