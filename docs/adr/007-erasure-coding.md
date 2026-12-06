# ADR-007 : réplication 3 ou erasure coding sur HDFS

- **Statut** : proposé (à confirmer par les mesures du cluster, `docs/preuves/BG-52-replication-vs-erasure-coding.md`)
- **Date** : 6 décembre 2026
- **Auteur** : TAMO FOTSO Michel Darryl
- **Ticket Jira** : BG-52 · **Script** : `scripts/bench_erasure_coding.sh`

## Contexte

L'énoncé demande de comparer la réplication 3 et l'erasure coding (RS-3-2 ou XOR-2-1), chiffres à
l'appui. Le cluster du projet a **3 DataNodes**, des blocs de 128 Mo et une réplication par défaut de 3
(`docker/hadoop.env`).

- **Réplication 3** : chaque bloc est copié en entier sur 3 DataNodes.
- **Erasure coding** : les données sont découpées en cellules de 1 Mo, réparties sur k blocs de
  données, et m blocs de parité sont calculés. On peut perdre m blocs sur k + m et tout reconstruire.

## Ce que le cluster permet

Une politique k + m a besoin d'au moins k + m DataNodes, pour qu'aucun DataNode ne porte deux blocs du
même groupe (sinon la perte d'un seul DataNode ferait perdre plus que m blocs).

| Politique | Blocs (données + parité) | DataNodes nécessaires | Sur notre cluster (3 DataNodes) |
|---|---|---|---|
| Réplication 3 | 1 + 2 copies | 3 | possible |
| **XOR-2-1-1024k** | 2 + 1 | 3 | **possible : testée** |
| RS-3-2-1024k | 3 + 2 | 5 | **impossible** (vérifié par `hdfs ec -verifyClusterSetup`) |

## Comparaison théorique

| Critère | Réplication 3 | XOR-2-1 | RS-3-2 (pour mémoire) |
|---|---|---|---|
| Espace physique pour 1 Mo de données (gros fichier) | 3 Mo (x3, surcoût 200 %) | 1,5 Mo (x1,5, surcoût 50 %) | 1,67 Mo (x1,67) |
| Pannes de DataNode tolérées | 2 | **1** | 2 |
| Lecture normale | une copie complète, sur le DataNode le plus proche | 2 blocs lus en parallèle et réassemblés | 3 blocs |
| Lecture pendant une panne | une autre copie, sans calcul | reconstruction (calcul XOR) à la volée | reconstruction (Reed-Solomon) |
| Écriture | 3 copies envoyées en chaîne | calcul de la parité par le client, 3 blocs en parallèle | idem |
| Localité des données pour Spark/YARN | oui (bloc entier sur un nœud) | non (bloc éclaté sur 3 nœuds) | non |
| Petits fichiers (< 1 Mo, une cellule) | x3 | **x2** (1 cellule de données + 1 de parité) | x3 (1 + 2 parités) |

Sur les petits fichiers, le gain de l'erasure coding fond : un fichier plus petit qu'une cellule de
1 Mo n'occupe qu'un bloc de données, mais garde sa parité complète. L'échantillon J1 contient surtout ce
genre de fichiers (de 0,05 à 9,4 Mo), d'où la mesure séparée sur les fichiers réels du projet.

## Mesures

Le script `scripts/bench_erasure_coding.sh` écrit le même fichier aléatoire de 128 Mo dans deux dossiers
qui ne diffèrent que par leur politique, puis mesure l'espace physique (`hdfs dfs -du`), le temps
d'écriture et de lecture (médiane de 3 essais) et l'intégrité (md5). Il fait la même chose sur les
fichiers de l'échantillon J1 et relève le placement des blocs (`hdfs fsck`). La tolérance aux pannes est
vérifiée en lisant les deux fichiers avec 1, puis 2 DataNodes arrêtés (`docker compose stop`).

**Résultats : `docs/preuves/BG-52-replication-vs-erasure-coding.md`.** Attendus : x3 contre x1,5 sur le
gros fichier (50 % d'espace gagné), x2 pour XOR-2-1 sur les fichiers de moins de 1 Mo ; avec 1 DataNode
arrêté, les deux fichiers restent lisibles et intacts ; avec 2, seul le fichier répliqué l'est encore.

## Décision

**La réplication 3 reste la politique par défaut du projet.** L'erasure coding XOR-2-1 n'est appliqué
qu'en option, sur des données froides et volumineuses.

| Zone HDFS | Politique | Raison |
|---|---|---|
| `/data/silver`, `/data/gold`, `/data/audit`, `/checkpoints` | Réplication 3 | Données lues souvent par Spark (la localité compte), petits fichiers, et avec 3 DataNodes seulement, ne tolérer qu'une panne serait trop risqué : c'est exactement la panne simulée en BG-57. |
| `/data/landing/capteurs` | Réplication 3 | Des milliers de très petits fichiers : x2 au mieux en erasure coding, pour une tolérance divisée par deux. |
| `/data/landing/batch` une fois ingéré, `/data/bronze` des anciennes livraisons | **XOR-2-1 possible** | Gros fichiers lus rarement (archive), et reconstituables depuis la livraison d'origine. Sur une livraison complète (environ 350 Mo de CSV de commandes), on passe d'environ 1 050 Mo à 525 Mo physiques. |

Pour l'appliquer à un dossier : `hdfs ec -setPolicy -path <dossier> -policy XOR-2-1-1024k`. La politique
ne vaut que pour les **nouveaux** fichiers : les fichiers existants doivent être recopiés (`hdfs dfs -cp`),
un simple déplacement ne les convertit pas.

## Conséquences

- Rien ne change dans les jobs du projet : la politique de stockage est transparente pour Spark.
- Sur un vrai cluster, avec 5 DataNodes ou plus, RS-3-2 tolère 2 pannes pour x1,67 : il deviendrait le
  bon choix pour les archives, avec la même tolérance que la réplication 3 et 44 % d'espace en moins.
- Le dossier de test `/bench/ec` peut être supprimé après la mesure (`hdfs dfs -rm -r -skipTrash /bench/ec`).
