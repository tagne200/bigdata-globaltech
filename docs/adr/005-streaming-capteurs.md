# ADR-005 : flux des capteurs (lecture, watermark, déduplication, fenêtres)

- **Statut** : proposé (BG-42 à BG-45).
- **Date** : 25 novembre 2026
- **Auteur** : TAMO FOTSO Michel Darryl
- **Code** : `src/streaming/capteurs.py` · **Tests** : `tests/test_capteurs_streaming.py`

## Contexte

`tools/stream_replay.py` dépose un fichier JSON Lines toutes les 5 s dans `/data/landing/capteurs`.
Échantillon J1 : 120 fichiers, 10 783 lignes, 180 capteurs (60 machines × 3 métriques), environ
6 mesures par capteur et par minute. Le profilage (`docs/profilage-J1.md`) annonce du JSON invalide,
des valeurs nulles ou en texte, des doublons d'`event_id` et des retards allant jusqu'à 5 min.
L'énoncé demande : fenêtres, watermark, déduplication, reprise après arrêt, écriture idempotente.

Toutes les mesures ci-dessous : Spark 3.5.3, échantillon J1.

## Décision 1 : lecture (BG-42)

| Choix | Justification mesurée |
|---|---|
| Schéma explicite, `_corrupt_record` en mode PERMISSIVE | Obligatoire en streaming. Les **27** lignes JSON invalides sont gardées et comptées, comme dans le profilage. |
| `value` lue en **texte**, puis `cast("double")` | Avec `value` déclarée en `double`, les **22** valeurs envoyées en texte (`"58.14"`) font rejeter la ligne entière : **49** lignes corrompues au lieu de 27. En texte puis `cast`, ces 22 mesures sont gardées. Le profilage supposait l'inverse : c'est la mesure qui tranche. |
| `event_time` en texte, puis `to_timestamp` | Le fuseau de la source (`+01:00`) est respecté, et une date illisible devient un motif de rejet au lieu d'une erreur. |
| `pathGlobFilter="*.jsonl"` | `hdfs dfs -put` écrit d'abord `<nom>._COPYING_`. Le filtre empêche de lire un fichier à moitié copié (testé). |
| `maxFilesPerTrigger=12` | 12 fichiers = 1 min de flux par micro-lot, soit environ 1 080 lignes : une charge régulière sur 2 NodeManagers de 2 Go. |
| Motifs en liste (`motifs`) | Même convention que le silver : un événement invalide est compté une fois, avec tous ses motifs. |

Résultat : 10 783 lues = 10 697 valides + 86 invalides (27 `JSON_INVALIDE`, 52 `VALEUR_MANQUANTE`,
7 `VALEUR_HORS_PLAGE`).

**Valeur sentinelle -999 (ajout BG-44)** : 7 mesures valent -999, le code d'un capteur en défaut
(2 températures, 3 vibrations, 2 pressions). Le profilage ne l'avait pas relevé. Gardées, elles
faussaient la moyenne de 7 fenêtres sur 1 800 (pression moyenne de -246 bar sur une minute, par
exemple). Elles sont rejetées avec le motif `VALEUR_HORS_PLAGE`, selon une plage physique par
métrique : température de -40 à 200 °C, vibration de 0 à 100 mm/s, pression de 0 à 50 bar. Hors
ces 7 valeurs, J1 va de 48,9 à 105,9 °C, de 0 à 15 mm/s et de 0 à 10 bar : les plages ne retirent
aucune mesure réelle. Après correction : 0 fenêtre avec une valeur négative.

## Décision 2 : watermark de 6 minutes (BG-43)

Retard mesuré (heure du fichier − heure de l'événement) : **maximum 300 s**, 99ᵉ centile 175 s,
263 événements à plus de 60 s. Le watermark doit être **strictement supérieur** au retard maximal.

| Watermark | Événements écartés comme « trop tard » | Mesures dans la fenêtre 08:00 |
|---|---|---|
| 2 minutes | **73** (perdus) | 1 065 |
| **6 minutes (retenu)** | **0** | **1 082** = valeur exacte (calcul batch de référence) |

Le coût d'un watermark plus long : l'état gardé en mémoire (6 min de clés d'`event_id` et de fenêtres
ouvertes, soit environ 6 × 1 080 événements) et le délai avant qu'une fenêtre soit publiée (environ
7 min après sa fin). Sur ce volume, c'est négligeable face au risque de perdre des mesures.

## Décision 3 : déduplication avec `dropDuplicatesWithinWatermark`

Mesuré : **201** `event_id` en double parmi les événements valides, tous avec la même heure et la même
valeur (des renvois). 10 697 valides donnent **10 496** événements uniques.

`dropDuplicatesWithinWatermark(["event_id"])` (nouveauté de Spark 3.5) oublie une clé une fois le
watermark passé : l'état reste borné. Avec `dropDuplicates` classique, il faudrait ajouter l'heure à
la clé pour borner l'état, et un renvoi avec une autre heure ne serait plus reconnu.

## Décision 4 : fenêtres fixes d'une minute, mode append

Agrégats par capteur et par fenêtre fixe (tumbling) d'1 min : nombre de mesures, moyenne, min, max.
Avec environ 6 mesures par capteur et par minute, la moyenne repose sur assez de points, et la
fenêtre reste assez courte pour une supervision. Mode **append** : une fenêtre n'est écrite qu'**une
fois**, quand le watermark a dépassé sa fin. Son résultat est alors définitif, ce qui prépare
l'écriture idempotente de BG-45.

Contrôle : pour chaque fenêtre publiée, le flux donne exactement le même nombre de mesures que le
calcul batch de référence (08:00 = 1 082, 08:01 = 1 075, 08:02 = 1 041).

## Décision 5 : alertes par mesure, après déduplication (BG-44)

Seuils de l'énoncé, dépassement **strict** : température > 85 °C, vibration > 12 mm/s,
pression > 8 bar. Une alerte contient la mesure, son seuil et l'écart (`depassement`).

| Choix | Justification |
|---|---|
| Alerte **par mesure**, pas par fenêtre | Elle part dans le micro-lot où la mesure arrive (environ 10 s). Une alerte sur la moyenne d'une fenêtre attendrait la fermeture de la fenêtre (environ 7 min avec le watermark), et la moyenne d'une minute peut masquer un pic isolé. |
| Branchée **après** la déduplication | Un `event_id` renvoyé ne déclenche pas une seconde alerte (testé). |
| Après le filtre des valeurs hors plage | La sentinelle -999 ne produit ni alerte ni fausse moyenne. |

Mesuré sur J1 : **60 alertes = 20 par métrique**, exactement le chiffre annoncé par le profilage,
réparties sur les micro-lots 2 à 8, au fil de l'arrivée des fichiers.

## Décision 6 : écriture idempotente et reprise après arrêt (BG-45)

Trois tables, écrites par trois requêtes de la même application Spark, chacune avec son checkpoint :

| Table HDFS | Contenu | Partition | Checkpoint |
|---|---|---|---|
| `/data/gold/capteurs_fenetres` | agrégats par capteur et par minute | `date_fenetre` | `/checkpoints/capteurs/ecriture/fenetres` |
| `/data/gold/alertes_capteurs` | une ligne par dépassement de seuil | `date_alerte` | `.../ecriture/alertes` |
| `/data/rejects/capteurs` | événements invalides, motifs et ligne d'origine | aucune (petit volume) | `.../ecriture/rejets` |

Mécanisme retenu : le **sink fichier Parquet** de Spark avec checkpoint, plutôt qu'un
`foreachBatch` écrit à la main.

- Le **checkpoint** (`offsets/`, `commits/`, `state/`) mémorise les fichiers déjà lus, le watermark
  et l'état de la déduplication et des fenêtres. Après un arrêt, le flux reprend au lot suivant.
- Le sink tient un **journal des lots écrits** (`<table>/_spark_metadata`). Un lot rejoué après une
  panne (écrit, mais pas encore validé dans le checkpoint) est reconnu à son numéro et **ignoré**.
  Les lecteurs Spark ne voient que les fichiers inscrits dans ce journal : un fichier laissé par un
  lot en échec est invisible. C'est la garantie « exactly-once » de Spark pour les sinks fichier.
- Un `foreachBatch` n'offre que du « au moins une fois » : il aurait fallu rendre chaque écriture
  idempotente à la main (écraser une partition par numéro de lot, par exemple). C'est plus de code
  et plus de risques, pour la même garantie.

**Preuve** (`scripts/preuve_reprise_streaming.sh`, résultat dans `docs/preuves/`) : 1) 60 fichiers ;
2) arrêt, puis reprise avec les 60 suivants ; 3) **panne simulée** : la validation du dernier lot de
chaque requête est effacée du checkpoint. Mesuré sur l'échantillon (en local) :

| Passage | Fenêtres | Alertes | Rejets | Doublons |
|---|---|---|---|---|
| 1. 60 premiers fichiers | 0 | 21 | 37 | 0 |
| 2. reprise (+60 fichiers) | 540 | 60 | 86 | 0 |
| 3. après le lot rejoué | 540 | 60 | 86 | 0 |

Au passage 3, Spark ré-exécute bien les lots dont la validation a disparu, mais avec
`lignes_lues=0` : le sink a reconnu ces lots et n'a même pas relu les données.

Coût : un dossier `_spark_metadata` par table, et de petits fichiers (un par micro-lot et par
partition). À l'échelle d'un flux continu, il faudrait compacter ces fichiers (par exemple chaque
nuit). Ce n'est pas nécessaire sur le volume du projet.

## Points d'attention mesurés

1. **Deux opérateurs à état enchaînés** (déduplication puis fenêtres) : Spark 3.5 filtre les
   événements tardifs avec le watermark du **lot précédent**. La tolérance réelle est donc un peu
   plus large que 6 min, jamais plus courte (scénario reproduit dans les tests).
2. **Fin d'un rejeu** : avec `--disponible` (trigger `availableNow`), les dernières fenêtres
   (environ les 7 dernières minutes de données) restent en attente, car aucun événement plus récent
   ne fait avancer le watermark. C'est le comportement normal en mode append. Elles sont publiées dès
   que le flux reprend, grâce au checkpoint.
3. **Ressources** : un flux continu occupe des conteneurs YARN tant qu'il tourne. Il faut l'arrêter
   après chaque démonstration (option `--duree` ou `--disponible`).

## Conséquences

- Le flux alimente directement la couche gold (fenêtres et alertes) et la table des rejets.
- `spark-submit src/streaming/capteurs.py --etape verifier` donne à tout moment les comptages et
  le nombre de doublons des trois tables (0 attendu).
- Arrêter un flux continu (`Ctrl+C` ou `--duree`) est sans risque : la reprise repart du checkpoint.
  Repartir de zéro impose d'effacer **ensemble** le checkpoint et les tables, sinon le sink croirait
  les lots déjà écrits (c'est ce que fait le script de preuve).
