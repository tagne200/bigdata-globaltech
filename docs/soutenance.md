# Soutenance : plan, démonstration et questions (BG-64)

- **Format** : 15 minutes de démonstration, suivies de questions individuelles (énoncé, section 7).
- **Règle** : chaque membre doit pouvoir expliquer **tout** le projet, pas seulement ses lots. Le tableau de la section 4 sert à préparer les questions croisées.

## 1. Déroulé de 15 minutes

| Min | Contenu | Support |
|---|---|---|
| 0 - 1 | Le problème : fichiers Excel dispersés, aucune donnée fiable. Notre réponse : 4 couches sur HDFS + un flux. | `docs/architecture.md`, schéma |
| 1 - 3 | La plateforme : `docker compose up`, NameNode, 3 DataNodes, YARN, historique Spark. Relance en moins de 10 minutes. | http://localhost:9870, 8088, 18080 |
| 3 - 6 | Bronze et silver : une livraison arrive, rien n'est perdu (56 lignes mal formées gardées), les rejets ont un motif, `propres + rejets + doublons = lues`. Rejeu de J1 : pas de doublon. | lignes `BILAN`, `docs/preuves/BG-25-rejeu-J1.md` |
| 6 - 9 | Gold : modèle en étoile, prix applicable à la date de commande, 7 indicateurs, incident web de 14 h que la moyenne du jour cache. | `docs/modele-etoile.md`, `kpi/incidents_web_heure` |
| 9 - 11 | Streaming : fenêtres, watermark 6 min (73 événements perdus à 2 min, 0 à 6 min), déduplication. | `docs/adr/005-streaming-capteurs.md` |
| 11 - 13 | Mesures : MapReduce contre Spark (81 s contre 41 s), skew P00042 (ratio 321), plans `explain`. | `docs/BG-48-...`, `docs/gold-explain.md` |
| 13 - 14 | Panne d'un DataNode : `fsck`, re-réplication (à préparer, voir section 3). | fiche d'incident |
| 14 - 15 | Industrialisation et bilan : CI verte, audit des exécutions, ce qu'on ferait ensuite. | onglet Actions de GitHub, `/data/audit/runs` |

## 2. Démonstration : préparation la veille

1. `docker compose up -d`, puis `scripts/smoke_test.sh` : tout doit être vert.
2. Données du kit copiées dans `data/` (jamais dans Git), livraison J1 déposée, silver et gold construites **au moins une fois** : le jour J, on relance seulement ce qui est court.
3. `PSEUDO_SEL` défini dans le terminal de démonstration (jamais affiché à l'écran).
4. Onglets ouverts à l'avance : HDFS (navigateur de fichiers sur `/data`), YARN, historique Spark, dernier run vert de la CI.
5. Ressources : un flux continu occupe des conteneurs YARN. Lancer le streaming avec `--disponible` ou `--duree 120` et ne laisser aucun job tourner avant la démonstration (un job « ACCEPTED » bloque les suivants).
6. Plan B si le cluster ne démarre pas : captures et lignes `BILAN` des dernières exécutions dans `docs/preuves/`.

## 3. Démonstration de la panne d'un DataNode

Fiche d'incident : `docs/incidents/BG-57-panne-datanode.md`. La détection prend plus de 10 minutes : en démonstration, on lance `scripts/panne_datanode.sh avant`, on arrête `datanode2`, on montre que la lecture fonctionne toujours (md5 identique), puis on présente les mesures déjà obtenues pour la suite.

À retenir pour les questions : le nœud est affiché mort 642 s après son dernier signal, et ses blocs ne sont retirés qu'à 909 s. Ensuite, 100 % des blocs n'ont plus que 2 copies, sans re-réplication possible, car il ne reste que 2 DataNodes pour une réplication de 3. Aucune donnée n'est perdue. Au redémarrage, tout revient à 3 copies en 153 s.

## 4. Qui peut répondre à quoi (questions croisées)

À partir de l'historique Git, chacun a écrit une partie. Chacun doit savoir défendre aussi les autres parties.

| Sujet | Écrit par | Questions probables, à savoir traiter par tous |
|---|---|---|
| Cluster, arborescence HDFS, bronze, streaming | Michel Darryl | Pourquoi une zone d'atterrissage dans HDFS plutôt qu'un montage de `data/` ? Pourquoi `overwrite` dynamique et pas `append` ? Que se passe-t-il si le watermark est trop court ? |
| Silver, MapReduce contre Spark, profilage | Suzanne | Pourquoi tout lire en texte en bronze ? Comment classe-t-on une ligne qui cumule trois défauts ? Pourquoi le CA MapReduce diffère-t-il du CA gold ? |
| Gold, configuration, audit, CI, documentation | Nathan | Pourquoi diffuser `dim_produit` (broadcast) ? Que fait la table d'audit si le job plante ? Pourquoi `row_number` et pas `rank` pour le top N ? Pourquoi un taux d'erreurs à l'heure et pas au jour ? |

Questions de fond à préparer pour toute l'équipe :

1. Qu'est-ce qu'un shuffle et où y en a-t-il dans notre chaîne ? (voir `docs/gold-explain.md`)
2. Comment gère-t-on le skew sur le produit P00042 ? (jointure diffusée ; BG-50 pour les deux méthodes demandées)
3. Que perd-on si un DataNode tombe avec une réplication de 3 ? Et avec de l'erasure coding ?
4. Comment prouve-t-on qu'une livraison rejouée ne crée pas de doublon ?
5. Où est le sel de pseudonymisation et pourquoi n'est-il pas dans Git ?
6. Si on devait traiter 100 fois plus de commandes, qu'est-ce qui casserait en premier ?
7. Pourquoi la gold est-elle reconstruite en entier au lieu d'être mise à jour par incréments ? (volume actuel, simplicité, absence de trace d'état à maintenir ; limite à reconnaître)

## 5. Ce qu'il ne faut pas dire

- Ne pas annoncer une mesure qu'on n'a pas faite (voir les « à mesurer » du rapport).
- Ne pas présenter les chiffres du MapReduce et du Spark de BG-47 comme ceux de la gold : le premier lit le CSV brut sans déduplication, la seconde part de la silver dédupliquée.
- Si on utilise un outil d'IA pour du code, chacun doit pouvoir l'expliquer ligne par ligne : relire et rejouer avant la soutenance.
