# Fiche d'incident : panne d'un DataNode (BG-57)

| | |
|---|---|
| **Date** | 6 décembre 2026, 16:03 à 16:23 (heure de Paris) |
| **Composant** | HDFS, DataNode `datanode2` (1 des 3 DataNodes) |
| **Type** | Panne simulée : arrêt du conteneur (`docker compose stop datanode2`) |
| **Gravité** | Moyenne : aucune perte ni indisponibilité de donnée, mais plus aucune marge pendant la panne |
| **Durée** | 18 min de panne (16:03 à 16:21), retour complet à 3 copies à 16:23 |
| **Mesures brutes** | [`docs/preuves/BG-57-panne-datanode.md`](../preuves/BG-57-panne-datanode.md) |
| **Script** | [`scripts/panne_datanode.sh`](../../scripts/panne_datanode.sh) (temps `avant`, `pendant`, `apres`) |

## 1. Symptôme

Après l'arrêt de `datanode2` :

- la première lecture d'un fichier de 300 Mo prend **17,1 s** au lieu de 3,5 s ;
- l'écriture d'un fichier de 64 Mo réussit, mais le fichier n'a que **2 copies** au lieu de 3 ;
- pendant plus de 10 minutes, le NameNode continue d'afficher **3 DataNodes vivants** ;
- une fois le nœud retiré, `hdfs fsck /` affiche **12 606 blocs sous-répliqués sur 12 606** (100 %), réplication moyenne 2,0.

Aucune erreur n'est remontée aux clients : toutes les lectures ont abouti, avec un md5 identique à l'original.

## 2. Hypothèses

1. Un DataNode est arrêté ou injoignable : le client perd du temps à le contacter avant de passer à une autre copie.
2. Le réseau Docker est saturé ou un disque est lent : toutes les opérations seraient ralenties, pas seulement la première.
3. Des blocs sont perdus ou corrompus : `fsck` afficherait des blocs manquants ou corrompus.

## 3. Preuves

| Moment | Constat | Source |
|---|---|---|
| 16:03:02 | Dernier signal (heartbeat) reçu de `datanode2` | `hdfs dfsadmin -report -dead`, « Last contact » |
| 16:03:10 | Première lecture en 17,1 s ; les suivantes reviennent à 2 à 3 s | script, temps `pendant` |
| 16:03:30 | Fichier écrit pendant la panne : 2 copies, et toujours 2 copies 15 s plus tard | `hdfs fsck -files -blocks -locations` |
| 16:13:44 | `datanode2` affiché mort, **642 s** après son dernier signal | `hdfs dfsadmin -report` |
| 16:18:11 | Blocs de `datanode2` retirés par le NameNode, **909 s** après son dernier signal : 2 copies par bloc | `hdfs fsck` |
| 16:18 | 12 606 blocs sous-répliqués, 0 manquant, 0 corrompu, statut HEALTHY | `hdfs fsck /` |
| 16:21:01 | `datanode2` redémarré, vu vivant en 2 s | script, temps `apres` |
| 16:23:32 | Plus aucun bloc sous-répliqué, 153 s après le redémarrage ; 3 copies partout | `hdfs fsck /` |

L'hypothèse 1 est confirmée : seule la première opération est lente, et un seul DataNode est concerné. L'hypothèse 3 est écartée : 0 bloc manquant, 0 corrompu, et les md5 sont identiques à chaque étape. L'hypothèse 2 est écartée : après la première opération, les temps reviennent à la normale.

## 4. Cause

Le conteneur `datanode2` a été arrêté volontairement pour le test. Ce qu'il faut comprendre, c'est la façon dont HDFS réagit, en trois temps :

1. **De 0 à environ 640 s, le NameNode ne sait rien.** Un DataNode envoie un signal toutes les 3 s. Il est déclaré mort après 2 x 300 s (revérification) + 10 x 3 s (signaux) = **630 s** de silence (mesuré : 642 s). Pendant ce temps, le NameNode continue de proposer `datanode2` aux clients. À la lecture, le client essaie d'abord la copie de `datanode2`, attend l'échec, puis lit une autre copie (17,1 s). À l'écriture, il exclut `datanode2` du circuit d'écriture et termine avec les 2 nœuds restants.
2. **De 640 à 910 s, le nœud est affiché mort mais ses blocs comptent encore.** Le rapport affiche le nœud mort dès que le délai est dépassé. Mais le NameNode ne retire ses blocs qu'au passage suivant de sa vérification, qui a lieu toutes les 300 s (mesuré : **909 s** après le dernier signal). Le premier essai du test (voir l'annexe) a montré ce décalage : mesurées à ce moment-là, les copies apparaissaient encore au nombre de 3.
3. **Après 910 s, plus aucune marge.** Chaque bloc n'a plus que 2 copies. HDFS voudrait en recréer une 3ᵉ, mais c'est impossible : avec 3 DataNodes et une réplication de 3, chaque bloc est déjà sur les 2 nœuds restants. Les blocs restent donc sous-répliqués jusqu'au retour du nœud. Une seconde panne laisserait une seule copie par bloc.

## 5. Correction

```powershell
docker compose start datanode2
docker compose exec namenode hdfs dfsadmin -report     # 3 DataNodes vivants
docker compose exec namenode hdfs fsck /               # Under-replicated blocks: 0, Status: HEALTHY
```

Au redémarrage, le DataNode envoie au NameNode la liste des blocs encore présents sur son disque. Les blocs retrouvent leurs 3 copies sans être recopiés depuis les autres nœuds.

## 6. Validation

- `datanode2` est revu vivant **2 s** après son redémarrage.
- Il n'y a plus aucun bloc sous-répliqué après **153 s**, et la réplication moyenne revient à 3,0. Au premier essai, ce retour avait pris 4 s ; nos mesures n'expliquent pas l'écart.
- Le fichier de test et le fichier écrit pendant la panne sont relus avec un md5 identique à l'original. Ils ont tous les deux 3 copies.
- Bilan : **aucune perte de donnée, aucune lecture en échec**.

## 7. Prévention

| Constat | Action proposée | Statut |
|---|---|---|
| Le NameNode met jusqu'à 15 min à réagir, et rien ne prévient l'équipe | Vérifier `hdfs dfsadmin -report` (nœuds morts) et `hdfs fsck /` (blocs sous-répliqués) au démarrage et avant chaque job ; la procédure est décrite dans le runbook (BG-60) | à faire, BG-60 |
| Pendant les 10 premières minutes, lectures et écritures perdent du temps sur le nœud arrêté | Faire éviter aux clients les nœuds silencieux depuis plus de 30 s : `dfs.namenode.avoid.read.stale.datanode=true` et `dfs.namenode.avoid.write.stale.datanode=true` (délai réglé par `dfs.namenode.stale.datanode.interval`) | proposé, à mesurer avant de l'adopter |
| Avec 3 DataNodes et une réplication de 3, HDFS ne peut pas recréer la 3ᵉ copie | Garder la réplication de 3 : les lectures supportent alors la perte de 2 nœuds. Un 4ᵉ DataNode permettrait la re-réplication, mais au prix de plus de mémoire sur des PC déjà chargés. Choix retenu : traiter une panne comme urgente et redémarrer le nœud (runbook) | décision d'équipe |
| Réduire le délai de détection (`dfs.namenode.heartbeat.recheck-interval`) | Non retenu : une simple pause de la JVM pourrait faire déclarer à tort un nœud mort, puis déclencher des recopies inutiles | non retenu |

## 8. Reproduire

```powershell
docker compose exec spark-client bash scripts/panne_datanode.sh avant
docker compose stop datanode2
docker compose exec spark-client bash scripts/panne_datanode.sh pendant     # 11 à 16 min
docker compose start datanode2
docker compose exec spark-client bash scripts/panne_datanode.sh apres
docker compose exec spark-client bash scripts/panne_datanode.sh nettoyer   # supprime /tmp/bg57
```

## Annexe : premier essai (15:07 à 15:30) et journal du NameNode

Lors du premier essai, le script prenait ses mesures dès que le rapport affichait le nœud mort (15:19:12). Il trouvait encore 3 copies par bloc et un seul bloc sous-répliqué. Le journal du NameNode montre que les blocs n'ont été retirés que 4 minutes plus tard. Le script a été corrigé : il attend maintenant ce retrait. Extraits (heures UTC, soit Paris - 1 h) :

```
14:08:50 BLOCK* allocate blk_1073771448_30634, replicas=172.18.0.3:9866, 172.18.0.2:9866, 172.18.0.7:9866 for /tmp/bg57/ecrit_pendant_panne.bin._COPYING_
14:09:05 WARN Failed to place enough replicas, still in need of 2 to reach 3
14:09:05 BLOCK* allocate blk_1073771449_30635, replicas=172.18.0.7:9866 for /tmp/bg57/ecrit_pendant_panne.bin._COPYING_
14:09:11 BLOCK* addStoredBlock: 172.18.0.3:9866 is added to blk_1073771449_30635 (size=67108864)
14:23:03 BLOCK* removeDeadDatanode: lost heartbeat from 172.18.0.2:9866, removeBlocksFromBlockMap true
14:28:58 BLOCK* registerDatanode: from DatanodeRegistration(172.18.0.2:9866, ...)
```

Ce premier essai montre aussi le pire cas d'une écriture pendant la fenêtre de non-détection. Le NameNode a proposé `172.18.0.2` (`datanode2`, arrêté), et le client a attendu 14 s avant d'abandonner. Le bloc n'a ensuite été placé que sur **un seul** DataNode. Le NameNode lui a ajouté une 2ᵉ copie 6 s plus tard. Au second essai, la même écriture a obtenu directement 2 copies, en 5,4 s.
