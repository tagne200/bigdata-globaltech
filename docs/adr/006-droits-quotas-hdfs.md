# ADR-006 : droits d'accès et quotas HDFS

- **Statut** : proposé (à valider par l'équipe lors de la revue de la PR)
- **Date** : 6 décembre 2026
- **Auteur** : TAMO FOTSO Michel Darryl
- **Ticket Jira** : BG-26
- **Script** : `scripts/hdfs_droits_quotas.sh` (lancé automatiquement par le service `hdfs-init`)
- **Preuve** : `docs/preuves/BG-26-droits-quotas.md`

## Contexte

Le critère de fin de BG-26 : des groupes `data_eng` et `analyst`, un quota d'espace sur bronze et un quota de noms sur landing. L'arborescence (ADR-002) a été pensée pour ça : une racine par couche, donc une seule règle par couche.

Le cluster utilise l'authentification HDFS « simple » : le NameNode croit le nom d'utilisateur que le client lui donne, et il détermine lui-même les groupes de cet utilisateur. Les droits sont vérifiés au NameNode (`dfs.permissions.enabled=true`, déjà actif).

## Décision

### 1. Groupes déclarés au NameNode, dans `docker-compose.yml`

```
hadoop.user.group.static.mapping.overrides = dr.who=;hadoop=data_eng;ingenieur=data_eng;analyste=analyst
dfs.namenode.acls.enabled = true
```

| Groupe | Membres | Rôle |
|---|---|---|
| `data_eng` | `hadoop` (compte de service des jobs), `ingenieur` | lit et écrit toutes les couches |
| `analyst` | `analyste` | lit la gold, rien d'autre |

| Option | Pour | Contre |
|---|---|---|
| Comptes et groupes Linux dans le conteneur du NameNode | Mécanisme par défaut de Hadoop | Perdus à chaque recréation du conteneur ; il faudrait modifier l'image (`Dockerfile`) et la reconstruire |
| Ligne dans `docker/hadoop.env` | Configuration au même endroit que le reste | Ce fichier n'est pas versionné (transmis par mail) : les 3 PC pourraient diverger |
| Annuaire LDAP, Apache Ranger | Ce que l'on ferait en entreprise | Hors de proportion pour un cluster de 3 PC, et un service de plus à faire tourner |
| **Correspondance statique dans `docker-compose.yml` (retenue)** | Versionnée, identique sur les 3 PC, appliquée à chaque démarrage, aucune image à reconstruire | La liste des membres est figée dans le fichier : acceptable pour une équipe de 3 |

### 2. Droits par couche (droits POSIX et ACL)

| Dossier | Propriétaire | Droits | data_eng | analyst | autres |
|---|---|---|---|---|---|
| `/data` | `hadoop:data_eng` | `750` + ACL `analyst:--x` | lister, parcourir | traverser sans lister | rien |
| `/data/landing`, `bronze`, `silver`, `rejects`, `audit` | `hadoop:data_eng` | `770` + ACL | lire, écrire | rien | rien |
| `/data/gold` | `hadoop:data_eng` | `770` + ACL `analyst:r-x` | lire, écrire | **lire** | rien |
| `/checkpoints` | `hadoop:data_eng` | `700` | rien | rien | rien |

Deux groupes doivent avoir des droits différents sur la gold : un seul groupe propriétaire POSIX ne suffit pas, d'où les ACL. Chaque couche porte aussi une **ACL par défaut** (`default:group:...`) : tout dossier ou fichier que les jobs écriront plus tard en hérite. La preuve le vérifie sur un fichier écrit après la pose des droits (`group:analyst:r-x #effective:r--`).

Les silver et rejects contiennent des données de clients, même pseudonymisées (ADR-004). C'est pourquoi `analyst` n'y a pas accès : il ne voit que les indicateurs agrégés de la gold.

### 3. Quotas, avec leurs calculs

Un quota d'espace HDFS compte les octets **répliqués** (x3). Un quota de noms compte les fichiers **et** les dossiers.

| Dossier | Quota | Calcul |
|---|---|---|
| `/data/bronze` | **4 Go d'espace** | Échantillon J1 mesuré : 4,4 Mo en bronze. Livraison complète environ 40 fois plus grosse (100 000 commandes dans l'échantillon contre environ 4 millions, ADR-002), soit environ 176 Mo. Pour J1, J2 et J3 : 528 Mo, x3 répliques = **1,6 Go physiques**. Avec une marge x2 pour les rejeux et la croissance, cela donne 3,2 Go, arrondi à 4 Go. |
| `/data/landing/capteurs` | **50 000 noms** | Un fichier toutes les 5 s, soit 17 280 par jour (l'échantillon de 10 min en compte 120). 50 000 noms, c'est environ 2,9 jours de flux. À environ 300 octets de mémoire du NameNode par fichier (ADR-002), cela représente 15 Mo, soit 3 % de ses 512 Mo. Le quota coupe le dépôt bien avant de mettre le NameNode en difficulté. |
| `/data/landing/batch` | **1 000 noms** | L'échantillon J1 occupe 12 noms (6 dossiers, 6 fichiers). 1 000 noms laissent une large marge pour 3 livraisons, tout en bloquant une copie massive par erreur. |

**Piège mesuré.** Avant d'écrire, HDFS réserve un bloc entier par copie : 128 Mo x 3 = 384 Mo. Un fichier de 6 octets est donc refusé sous un quota de 256 Mo (voir la preuve). Avec 4 Go sur bronze, environ 10 blocs peuvent être en cours d'écriture en même temps, ce qui laisse de la marge face aux 4 cœurs YARN du cluster.

## Conséquences

- Après `docker compose up -d`, `hdfs-init` pose les droits et les quotas chez chacun. Le script est idempotent. S'il échoue, `hdfs-init` affiche un avertissement mais laisse le cluster démarrer.
- Les jobs tournent toujours sous `hadoop`, le compte qui fait tourner le NameNode et donc le super-utilisateur HDFS : le pipeline n'est pas touché. Les droits s'appliquent aux autres comptes.
- Si un dépôt de capteurs atteint son quota, il échoue avec `NSQuotaExceededException`. Il faut alors purger le landing (les fichiers lus sont déjà dans la gold). La procédure va dans le runbook (BG-60).

## Limites

1. **L'authentification « simple » ne prouve pas l'identité** : un client peut se déclarer `hadoop` avec `HADOOP_USER_NAME`. C'est d'ailleurs ce que fait la preuve pour tester chaque utilisateur. En production, il faudrait Kerberos. Ici, les droits protègent contre les erreurs, pas contre quelqu'un de malveillant.
2. Le compte des jobs est super-utilisateur : un job buggé pourrait écrire n'importe où. Un compte de service dédié, membre de `data_eng` seulement, serait plus sûr. Il faudrait alors lui donner les dossiers YARN et Spark (`/user/<compte>`, `/spark-logs`) et revérifier chaque job : ce n'est pas fait.
3. Le quota de bronze est dimensionné pour trois livraisons réelles (estimation, facteur 40). Le projet ne dispose finalement que de l'échantillon J1 (4,4 Mo en bronze) : le quota est donc très large pour l'usage réel, et il est conservé tel quel, puisqu'il montre que le cluster tiendrait des livraisons complètes. Si des livraisons réelles étaient fournies, il faudrait le recalculer à partir des volumes mesurés (`hdfs dfs -count -q -h /data/bronze`).
