# Preuve de la reprise et de l'écriture idempotente du flux capteurs (BG-45)

- **Date** : 2026-12-06 11:18 (heure de Paris)
- **Commande** : `bash scripts/preuve_reprise_streaming.sh data/echantillon/J1/capteurs` (120 fichiers, 3 passages de `src/streaming/capteurs.py` sur YARN)
- **Panne simulée** : validation effacée pour fenetres=lot 11 alertes=lot 11 rejets=lot 9
- **Verdict** : **ÉCRITURE IDEMPOTENTE PROUVÉE : reprise sans perte ni doublon, lot rejoué sans effet**

| Passage | Durée | Fenêtres | Alertes | Rejets | Doublons (fenêtres / alertes / rejets) |
|---|---|---|---|---|---|
| 1. 60 premiers fichiers | 128 s | 0 | 21 | 37 | 0 / 0 / 0 |
| 2. reprise après arrêt (+60 fichiers) | 137 s | 540 | 60 | 86 | 0 / 0 / 0 |
| 3. après la panne simulée (lot rejoué) | 29 s | 540 | 60 | 86 | 0 / 0 / 0 |

Clés d'unicité vérifiées : une fenêtre par (capteur, début de fenêtre), une alerte par
`event_id`, un rejet par (fichier source, ligne d'origine).

Lecture : au passage 2, seuls les nouveaux fichiers sont lus (le checkpoint mémorise les
fichiers déjà traités). Au passage 3, Spark rejoue le lot dont la validation a disparu ; le
journal du sink (`_spark_metadata`) indique que ce lot est déjà écrit : rien n'est ajouté.
Les fenêtres des dernières minutes restent en attente tant qu'aucun événement plus récent
ne fait avancer le watermark (mode append, voir docs/adr/005-streaming-capteurs.md).

Journal d'écriture du passage 2 (reprise : seuls les lots des nouveaux fichiers) :

```
ECRITURE capteurs requete=fenetres lots_executes=6,7,8,9,10,11 lignes_lues=5449
ECRITURE capteurs requete=alertes lots_executes=6,7,8,9,10,11 lignes_lues=5449
ECRITURE capteurs requete=rejets lots_executes=5,6,7,8,9 lignes_lues=5449
WATERMARK capteurs retard_tolere=6 minutes evenements_ecartes_en_retard=0
```

Journal d'écriture du passage 3 (panne simulée) : Spark ré-exécute bien le lot dont la
validation a été effacée (`lots_executes`), mais `lignes_lues=0` : le sink a reconnu le
numéro du lot dans son journal et n'a même pas relu les données.

```
ECRITURE capteurs requete=fenetres lots_executes=11 lignes_lues=0
ECRITURE capteurs requete=alertes lots_executes=11 lignes_lues=0
ECRITURE capteurs requete=rejets lots_executes=9 lignes_lues=0
```
