# BG-41 : trois plans d'exécution commentés (gold)

- **Ticket Jira** : BG-41
- **Code** : `src/gold/explain.py`
- **Pourquoi** : le projet exige que chaque choix technique soit justifié par une mesure. Un plan d'exécution (`explain`) montre ce que Spark fait réellement : quelle jointure, combien de mélanges de données (shuffles), quels filtres descendent jusqu'au fichier.

## Reproduire

```powershell
# 1. construire la gold (si ce n'est pas fait)
docker compose exec spark-client spark-submit src/gold/job.py
# 2. produire les trois plans dans un fichier versionné
docker compose exec spark-client spark-submit src/gold/explain.py > docs/preuves/BG-41-plans.txt
```

Un plan se lit **de bas en haut** : les lectures de fichiers en bas, le résultat final en haut.

## Plan 1 : la jointure (KPI remise par famille)

**Requête** : `fait_ventes` joint à `dim_produit` sur `product_sk`, puis agrégat par famille.

**Ce qu'on attend** : un `BroadcastHashJoin`. La dimension compte quelques centaines de versions de produits : Spark la copie sur chaque exécuteur, et les commandes (millions de lignes) ne bougent pas.

**Pourquoi c'est important** : le produit `P00042` pèse 25 % des commandes (ratio 321 par rapport à la médiane, voir `docs/profilage-J1.md`). Une jointure classique redistribuerait les commandes par clé de produit et un seul exécuteur recevrait ce quart des données (skew). Avec la diffusion, aucune commande n'est redistribuée : le déséquilibre n'a pas d'effet. La jointure de prix applicable à la date de commande (`src/gold/prix.py`) repose sur le même principe.

**Signal d'alerte** : un `SortMergeJoin` avec deux `Exchange hashpartitioning` signifierait que la diffusion n'a pas été retenue (dimension devenue trop grosse, ou seuil `spark.sql.autoBroadcastJoinThreshold` dépassé).

## Plan 2 : la fenêtre (KPI top N produits par pays)

**Requête** : `row_number()` sur une fenêtre partitionnée par pays, triée par CA décroissant.

**Ce qu'on attend** : un `Window`, précédé d'un `Sort` et d'un `Exchange hashpartitioning(pays)`. Pour classer les produits d'un pays, toutes ses lignes doivent être dans la même partition : c'est le seul vrai mélange du KPI.

**Pourquoi c'est acceptable** : l'agrégation par (pays, produit) est faite **avant** la fenêtre. Le mélange porte donc sur quelques milliers de lignes (au plus pays x produits), pas sur les millions de commandes.

**Choix de `row_number`** : avec `rank`, deux produits à CA égal prendraient le même rang et le top N pourrait contenir plus de N lignes. Avec `row_number` et le tri secondaire sur `product_id`, on obtient exactement N lignes, toujours les mêmes d'une exécution à l'autre.

## Plan 3 : l'agrégat (KPI chiffre d'affaires par pays et par mois)

**Requête** : `groupBy(pays, mois)` avec `sum(montant_facture_eur)` et `count(*)`, sur les commandes non annulées.

**Ce qu'on attend** : deux `HashAggregate` séparés par un `Exchange hashpartitioning(pays, annee_mois)`. Le premier (`partial_sum`) agrège dans chaque partition, le second (`sum`) additionne les sous-totaux. Seuls ces sous-totaux traversent le réseau.

**Le filtre** : `ca_compte = true` doit figurer dans les `PushedFilters` de la lecture Parquet : les lignes annulées ne sont même pas décodées.

## Plans observés sur le cluster

> **À COMPLÉTER après exécution sur le cluster** : coller ici (ou dans `docs/preuves/BG-41-plans.txt`) la sortie réelle de `explain.py`, puis confirmer ou corriger les trois paragraphes « Ce qu'on attend » ci-dessus d'après ce que Spark affiche. Les attentes décrivent le comportement normal de Spark 3.5 ; elles ne remplacent pas la mesure demandée par l'énoncé.

| Plan | Opérateur attendu | Opérateur observé | Conforme ? |
|---|---|---|---|
| 1 Jointure | `BroadcastHashJoin` | _à remplir_ | _à remplir_ |
| 2 Fenêtre | `Window` après `Exchange hashpartitioning(pays)` | _à remplir_ | _à remplir_ |
| 3 Agrégat | `HashAggregate` partiel puis final | _à remplir_ | _à remplir_ |
